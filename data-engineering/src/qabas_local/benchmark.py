"""Reproducible full comparison on a fresh, isolated local demonstration."""

from contextlib import redirect_stdout
from . import db, pipeline, report


def verify(condition, message):
    if not condition:
        raise RuntimeError(message)


def measure(size="large"):
    n = 100000 if size == "large" else 1000
    root = db.ROOT / "demo"
    with db.local("seed") as c:
        verify(
            c.execute("SELECT count(*) FROM complaints").fetchone()[0] == 0,
            "Use a fresh project",
        )

    def snapshot(label):
        with (root / (label + ".txt")).open("w") as f, redirect_stdout(f):
            report.report()
        with db.local("load") as c:
            stats = c.execute("""SELECT r.stats FROM releases r JOIN current_batch b USING(source,batch_id)
                                WHERE source='demo'""").fetchone()[0]
            counts = c.execute("""SELECT count(*),count(DISTINCT complaint_id),count(*) FILTER(WHERE deleted_at IS NULL),
               (SELECT count(*) FROM fact_complaint_event) FROM fact_complaint WHERE source='demo'""").fetchone()
            evidence = c.execute("""SELECT complaint_id,created_at,urgency,status,deleted_at,
                  extract(epoch FROM first_resolved_at-created_at)/3600 FROM fact_complaint
                  WHERE complaint_id<=4 ORDER BY complaint_id""").fetchall()
            print(
                label,
                counts,
                stats["fact_complaint"],
                stats["fact_complaint_event"],
                flush=True,
            )
            return counts, evidence, stats

    initial = pipeline.run(seed=size)
    a, before, _ = snapshot("before")
    verify(a == (n, n, n, n * 3) and before[0][-1] == 12, "Initial validation failed")
    repeat = pipeline.run()
    b, same, stats = snapshot("repeat")
    verify(
        a == b
        and same == before
        and repeat["gold"] == initial["gold"]
        and repeat["silver"] == initial["silver"]
        and not any(t["added"] or t["updated"] or t["removed"] for t in stats.values()),
        "Unexpected replay changes",
    )
    pipeline.run(simulate=True)
    modified = pipeline.run()
    c, after, stats = snapshot("after")
    verify(
        c == (n + 1, n + 1, n, n * 3 + 5)
        and before[1][1] == after[1][1]
        and before[1][2] != after[1][2]
        and after[0][-1] == 6
        and after[2][4]
        and after[3][3] == "closed",
        "Mutation validation failed",
    )
    verify(
        stats["fact_complaint"]["added"] == 1
        and stats["fact_complaint"]["updated"] == 4,
        "Wrong change set",
    )
    replay = pipeline.run()
    d, final, stats = snapshot("final")
    verify(
        d == c
        and after == final
        and modified["gold"] == replay["gold"]
        and modified["silver"] == replay["silver"]
        and all(
            t["added"] == t["updated"] == t["removed"] == 0 for t in stats.values()
        ),
        "Final replay mismatch",
    )
    print("Benchmark checks passed", flush=True)
