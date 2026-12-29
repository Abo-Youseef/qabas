"""Spark local transformations, Arrow interchange and versioned Delta Lake tables."""

from datetime import timedelta
from zoneinfo import ZoneInfo
import hashlib
import json
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from pyspark.sql import SparkSession, functions as F
from .db import STATUSES, token
from .extract import QUERIES, check, S, T, INT

AMMAN = ZoneInfo("Asia/Amman")
D = pa.date32()
MODEL_VERSION = 1
KEY = dict(
    courses="course_id",
    categories="category_id",
    complaints="complaint_id",
    events="event_id",
    dim_course="course_id",
    dim_category="category_id",
    dim_date="day",
    dim_urgency="urgency",
    dim_status="status",
    dim_student="student_key",
    fact_complaint="complaint_id",
    fact_complaint_event="event_id",
    bridge_complaint_category="complaint_id category_id",
)
GOLD = list(KEY)[4:]


def spark_session():
    return (
        SparkSession.builder.master("local[2]")
        .appName("QABAS-local")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.warehouse.dir", "/tmp/qa-warehouse")
        .getOrCreate()
    )


def columns(table):
    return ["source", *KEY[table].split()]


def chunks(data):
    for chunk in data.to_batches(max_chunksize=4096):
        yield from chunk.to_pylist()


def keys(data, table):
    return zip(*(data[k].to_pylist() for k in columns(table)))


def fingerprint(data):
    return pa.array(
        [
            hashlib.sha256(
                json.dumps(
                    r, sort_keys=True, default=str, separators=(",", ":")
                ).encode()
            ).hexdigest()
            for r in chunks(data)
        ],
        type=S,
    )


def version(root, name, number):
    return DeltaTable(str(root / name), version=number).to_pyarrow_table()


def merge(root, name, data, source):
    """Only bridge memberships can disappear, derived from complete retained complaints."""
    table = name.split("/")[-1]
    path = str(root / name)
    if "source" not in data.column_names:
        data = data.add_column(0, "source", pa.array([source] * len(data), type=S))
    if "fp" not in data.column_names:
        data = data.append_column("fp", fingerprint(data))
    unique = dict(zip(keys(data, table), data["fp"].to_pylist()))
    if len(unique) != len(data):
        raise ValueError("Non-unique key")
    stats = dict(added=len(data), updated=0, soft_deleted=0, removed=0)
    if not DeltaTable.is_deltatable(path):
        write_deltalake(path, data)
    else:
        dt = DeltaTable(path)
        old = dt.to_pyarrow_table(
            columns=columns(table)
            + ["fp"]
            + (
                ["deleted_at"]
                if table.endswith("complaint") or table == "complaints"
                else []
            )
        )
        previous = dict(zip(keys(old, table), old["fp"].to_pylist()))
        added = unique.keys() - previous.keys()
        updated = {
            k for k in unique.keys() & previous.keys() if previous[k] != unique[k]
        }
        bridge = table == "bridge_complaint_category"
        removed = previous.keys() - unique.keys() if bridge else set()
        soft = 0
        if "deleted_at" in old.column_names:
            prior = dict(zip(keys(old, table), old["deleted_at"].to_pylist()))
            soft = sum(
                1
                for k, v in zip(keys(data, table), data["deleted_at"].to_pylist())
                if v and not prior.get(k)
            )
        stats.update(
            added=len(added),
            updated=len(updated),
            removed=len(removed),
            soft_deleted=soft,
        )
        if added or updated or removed:
            join = " AND ".join(f"t.{k}=s.{k}" for k in columns(table))
            if not bridge:
                data = data.filter(
                    pa.array([k in added or k in updated for k in keys(data, table)])
                )
            writer = (
                dt.merge(data, join, source_alias="s", target_alias="t")
                .when_matched_update_all(predicate="s.fp <> t.fp")
                .when_not_matched_insert_all()
            )
            if bridge:
                writer = writer.when_not_matched_by_source_delete()
            writer.execute()
    return DeltaTable(path).version(), stats


def silver(root, source, batch, spark):
    folder = root / "bronze" / batch
    manifest = check(folder)
    if manifest["batch_id"] != batch or manifest["source"] != source:
        raise ValueError("Mismatched snapshot identity")
    frames = {}
    for name in QUERIES:
        frames[name] = (
            spark.read.parquet(str(folder / f"{name}.parquet"))
            .drop("source", "extracted_at", "batch_id")
            .dropDuplicates([KEY[name]])
        )
    versions, stats, rejected = {}, {}, []

    def store(name, data):
        versions[name], stats[name] = merge(root, "silver/" + name, data, source)

    for name in ("courses", "categories"):
        dim = frames[name]
        key = KEY[name]
        for r in dim.where(F.col(key) <= 0).select(key).collect():
            rejected.append(
                dict(
                    entity=name,
                    key=token(source, name, r[0]),
                    reason="invalid dimension key",
                )
            )
        store(
            name, dim.where(F.col(key) > 0).toArrow().cast(pa.schema(QUERIES[name][1]))
        )
    courses = version(root, "silver/courses", versions["courses"])[
        "course_id"
    ].to_pylist()
    categories = version(root, "silver/categories", versions["categories"])[
        "category_id"
    ].to_pylist()
    complaints = (
        frames["complaints"]
        .withColumn("course_id", F.coalesce("course_id", F.lit(0)))
        .withColumn(
            "links",
            F.when(
                F.size("links") > 0, F.array_sort(F.array_distinct("links"))
            ).otherwise(F.array(F.coalesce("legacy_id", F.lit(0)))),
        )
        .withColumn(
            "reason",
            F.when(
                (F.col("complaint_id") <= 0) | F.col("student_key").isNull(),
                "missing student or key",
            )
            .when(~F.col("course_id").isin([0] + courses), "missing course")
            .when(
                F.col("created_at").isNull()
                | (F.col("deleted_at") < F.col("created_at")),
                "invalid time",
            )
            .when(F.col("status").isNull(), "unknown status")
            .when(~F.col("urgency").between(1, 5), "urgency outside 1-5")
            .when(
                F.exists("links", lambda x: ~x.isin([0] + categories)),
                "missing category",
            ),
        )
    )

    # Only keys and reason codes are kept in quarantine.
    def split(name, df):
        schema = pa.schema(QUERIES[name][1])
        df = df.cache()
        try:
            for r in (
                df.where("reason is not null").select(KEY[name], "reason").collect()
            ):
                rejected.append(
                    dict(entity=name, key=token(source, name, r[0]), reason=r[1])
                )
            safe = df.where("reason is null").select(*schema.names)
            store(name, safe.toArrow().cast(schema))
        finally:
            df.unpersist()

    split("complaints", complaints)
    parents = complaints.where("reason is null").select("complaint_id", "created_at")
    events = (
        frames["events"]
        .join(parents, "complaint_id", "left")
        .withColumn(
            "reason",
            F.when(F.col("created_at").isNull(), "missing valid complaint")
            .when(
                (F.col("event_id") <= 0)
                | F.col("occurred_at").isNull()
                | (F.col("occurred_at") < F.col("created_at")),
                "invalid event key or time",
            )
            .when(
                (F.col("action") == "status_changed")
                & (
                    F.col("from_status").isNull()
                    | F.col("to_status").isNull()
                    | (F.col("from_status") == F.col("to_status"))
                ),
                "invalid transition",
            ),
        )
    )
    split("events", events)
    (root / "quarantine").mkdir(exist_ok=True)
    (root / "quarantine" / f"{batch}.json").write_text(json.dumps(rejected))
    return versions, stats, len(rejected)


def local_day(ts):
    return ts.astimezone(AMMAN).date() if ts else None


def gold(root, source, pins):
    versions, stats = {}, {}

    def read(name):
        return version(root, "silver/" + name, pins[name]).drop(["source", "fp"])

    def store(name, data):
        versions[name], stats[name] = merge(root, "gold/" + name, data, source)

    def build(name, rows, fields):
        store(name, pa.Table.from_pylist(rows, schema=pa.schema(fields)))

    courses = read("courses")
    build(
        "dim_course",
        [
            *chunks(courses),
            dict(course_id=0, code="Unassigned", instructors=0, enrolled=0),
        ],
        QUERIES["courses"][1],
    )
    build(
        "dim_category",
        [*chunks(read("categories")), dict(category_id=0)],
        dict(category_id=INT),
    )
    build(
        "dim_status",
        [
            dict(status=s, bucket=s if s in ("closed", "resolved") else "open")
            for s in STATUSES
        ],
        dict(status=S, bucket=S),
    )
    build("dim_urgency", [dict(urgency=i) for i in range(6)], dict(urgency=INT))
    events = version(root, "silver/events", pins["events"])
    import pyarrow.compute as pc

    solutions = events.filter(
        pc.and_(
            pc.equal(events["action"], "status_changed"),
            pc.equal(events["to_status"], "resolved"),
        )
    )
    earliest = solutions.group_by("complaint_id").aggregate([("occurred_at", "min")])
    first = dict(
        zip(
            earliest["complaint_id"].to_pylist(),
            earliest["occurred_at_min"].to_pylist(),
        )
    )
    complaints = read("complaints")
    students = sorted(set(complaints["student_key"].to_pylist()))
    build("dim_student", [dict(student_key=k) for k in students], dict(student_key=S))
    facts, bridge, days = [], [], set()
    for row in chunks(complaints):
        key = row["complaint_id"]
        cats = row.pop("links")
        row.pop("legacy_id")
        row["category_set"] = ",".join(map(str, cats))
        row["urgency"] = row["urgency"] or 0
        row["first_resolved_at"] = first.get(key)
        for field, ts in (
            ("created_day", "created_at"),
            ("due_day", "due_at"),
            ("resolved_day", "first_resolved_at"),
        ):
            row[field] = local_day(row[ts])
            if row[field]:
                days.add(row[field])
        facts.append(row)
        bridge.extend(dict(complaint_id=key, category_id=cat) for cat in cats)
    calendar = []
    if days:
        d = min(days)
        last = max(days)
        while d <= last:
            calendar.append(dict(day=d, month_start=d.replace(day=1)))
            d += timedelta(days=1)
    build("dim_date", calendar, dict(day=D, month_start=D))
    schema = {
        k: v
        for k, v in QUERIES["complaints"][1].items()
        if k not in ("links", "legacy_id")
    }
    build(
        "fact_complaint",
        facts,
        dict(
            **schema,
            first_resolved_at=T,
            created_day=D,
            due_day=D,
            resolved_day=D,
            category_set=S,
        ),
    )
    del facts
    build("bridge_complaint_category", bridge, dict(complaint_id=INT, category_id=INT))
    store("fact_complaint_event", events)
    return versions, stats
