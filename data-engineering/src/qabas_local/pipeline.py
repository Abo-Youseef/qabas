"""Single-process orchestration shared by the CLI and Airflow."""

import json
import os
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
import psutil
from . import db, demo, extract, lake, publish


def now():
    return datetime.now(timezone.utc)


def save(path, value):
    tmp = path.with_suffix(".writing")
    with tmp.open("w") as f:
        json.dump(value, f, indent=2, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def size(path):
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


class Meter:
    """Sample the Python process and its JVM. Never read process arguments."""

    def __init__(self):
        self.peak = 0
        self.proc = psutil.Process()
        self.cpu = {}
        self.stop = threading.Event()
        self.sample()
        self.initial = sum(self.cpu.values())
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()

    def sample(self):
        rss = 0
        for p in [self.proc, *self.proc.children(recursive=True)]:
            try:
                rss += p.memory_info().rss
                times = p.cpu_times()
                self.cpu[p.pid] = times.user + times.system
            except psutil.Error:
                pass
        self.peak = max(self.peak, rss)

    def loop(self):
        while not self.stop.wait(0.2):
            self.sample()

    def finish(self):
        self.stop.set()
        self.thread.join()
        self.sample()
        return dict(
            peak_rss_mib=round(self.peak / 1048576, 1),
            cpu_seconds=round(sum(self.cpu.values()) - self.initial, 2),
        )


@contextmanager
def measured(root, conn, run, batch, source, stage):
    start = now()
    t = time.monotonic()
    meter = Meter()
    record = dict(
        run_id=run,
        batch_id=batch,
        source=source,
        stage=stage,
        started_at=start.isoformat(),
        rows_read=0,
        added=0,
        updated=0,
        soft_deleted=0,
        rejected=0,
        state="failed",
    )
    try:
        conn.execute(
            "INSERT INTO run_log(run_id,source,batch_id,stage,started_at,state) VALUES(%s,%s,%s,%s,%s,'running')",
            (run, source, batch, stage, start),
        )
        yield record
        record["state"] = "ok"
    finally:
        record.update(
            elapsed_seconds=round(time.monotonic() - t, 3),
            **meter.finish(),
            lake_mib=round(size(root) / 1048576, 2),
        )
        with (root / "metrics.jsonl").open("a") as f:
            print(json.dumps(record), file=f)
        print(json.dumps(record), flush=True)
        conn.execute(
            """UPDATE run_log SET finished_at=clock_timestamp(),rows_read=%(rows_read)s,
            added=%(added)s,updated=%(updated)s,soft_deleted=%(soft_deleted)s,rejected=%(rejected)s,state=%(state)s
            WHERE run_id=%(run_id)s AND stage=%(stage)s""",
            record,
        )


def totals(rec, stats):
    for k in ("added", "updated", "soft_deleted", "removed"):
        rec[k] = sum(row.get(k, 0) for row in stats.values())
    rec["tables"] = stats


def run(source="demo", *, seed=None, simulate=False, fail=False, spark=None):
    if source not in ("demo", "qabas") or (source != "demo" and (seed or simulate)):
        raise PermissionError("Demo-only operation")
    root = db.ROOT / source
    root.mkdir(exist_ok=True, parents=True)
    pending = root / "pending.json"
    run_id = str(uuid.uuid4())
    with db.local("load") as conn:
        locked = conn.execute(
            "SELECT pg_try_advisory_lock(9942,%s)", (1 if source == "demo" else 2,)
        ).fetchone()[0]
        if not locked:
            raise RuntimeError("Pipeline already running")
        key_id = db.token(source, "control", "v1")
        control = root / "identity.json"
        identity = dict(
            key_id=key_id,
            database="qa_demo" if source == "demo" else os.environ["QABAS_DB"],
            zone="UTC" if source == "demo" else os.environ["QABAS_ZONE"],
        )
        if control.exists() and json.loads(control.read_text()) != identity:
            raise PermissionError("Changed source identity or HMAC key")
        current = conn.execute(
            "SELECT batch_id::text FROM current_batch WHERE source=%s", (source,)
        ).fetchone()
        if current and not control.exists():
            raise RuntimeError("Restore matching lake volume")
        if pending.exists():
            state = json.loads(pending.read_text())
            if (
                state["source"] != source
                or str(uuid.UUID(state["batch_id"])) != state["batch_id"]
            ):
                raise ValueError("Unexpected pending manifest")
            if current and current[0] == state["batch_id"]:
                pending.replace(root / "last.json")
                if not simulate:
                    return state
                state = dict(source=source, batch_id=str(uuid.uuid4()))
            elif simulate:
                raise RuntimeError("Finish pending batch first")
        else:
            batch = str(uuid.uuid4())
            state = dict(source=source, batch_id=batch)
        batch = state["batch_id"]

        def stage(name):
            return measured(root, conn, run_id, batch, source, name)

        if not pending.exists():
            if seed:
                with stage("seed") as rec:
                    with db.local("seed") as c:
                        fresh = not c.execute(
                            "SELECT EXISTS(SELECT FROM complaints)"
                        ).fetchone()[0]
                    counts = demo.seed(seed)
                    rec["added"] = sum(counts[:6]) if fresh else 0
                    rec.update(counts=counts, rows_read=sum(counts[:6]))
            if simulate:
                with stage("simulate") as rec:
                    if demo.simulate():
                        rec.update(added=6, updated=3, soft_deleted=1)
                return
            with stage("bronze") as rec:
                m = extract.extract(root, source, batch)
                rec.update(
                    rows_read=sum(m["counts"].values()),
                    added=sum(m["counts"].values()),
                    counts=m["counts"],
                )
                state.update(
                    as_of=demo.AS_OF if source == "demo" else m["extracted_at"],
                    counts=m["counts"],
                )
                save(control, identity)
                save(pending, state)
        if "silver" not in state:
            with stage("silver") as rec:
                rec["rows_read"] = sum(state["counts"].values())
                session = spark or lake.spark_session()
                try:
                    state["silver"], stats, rec["rejected"] = lake.silver(
                        root, source, batch, session
                    )
                finally:
                    if spark is None:
                        session.stop()
                totals(rec, stats)
                save(pending, state)
        if "gold" not in state:
            with stage("gold") as rec:
                previous = conn.execute(
                    """SELECT versions FROM releases JOIN current_batch USING(source,batch_id)
                       WHERE source=%s""",
                    (source,),
                ).fetchone()
                # Reuse only a previously committed release on an identical Silver snapshot.
                # Bump model_version when the transformation contract changes.
                if (
                    previous
                    and previous[0].get("model_version") == lake.MODEL_VERSION
                    and previous[0]["silver"] == state["silver"]
                    and all(
                        lake.DeltaTable(str(root / "gold" / table)).version() == pin
                        for table, pin in previous[0]["gold"].items()
                    )
                ):
                    state["gold"] = previous[0]["gold"]
                    rec["reused_gold"] = True
                    stats = {
                        name: dict(added=0, updated=0, removed=0, soft_deleted=0)
                        for name in lake.GOLD
                    }
                else:
                    state["gold"], stats = lake.gold(root, source, state["silver"])
                state["model_version"] = lake.MODEL_VERSION
                rec["rows_read"] = (
                    0
                    if rec.get("reused_gold")
                    else sum(
                        lake.DeltaTable(str(root / "silver" / name), version=v).to_pyarrow_table(columns=["source"]).num_rows
                        for name, v in state["silver"].items()
                    )
                )
                totals(rec, stats)
                state["soft_deleted"] = rec["soft_deleted"]
                save(pending, state)
        with stage("publish") as rec:
            stats = publish.publish(conn, root, state, fail)
            totals(rec, stats)
            rec["rows_read"] = sum(r["rows"] for r in stats.values())
            rec["soft_deleted"] = state.get("soft_deleted", 0)
            rec["reporting_mib"] = round(
                conn.execute("SELECT pg_database_size(current_database())").fetchone()[
                    0
                ]
                / 1048576,
                2,
            )
        pending.replace(root / "last.json")
        return state
