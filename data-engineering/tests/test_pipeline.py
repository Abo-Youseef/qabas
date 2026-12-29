"""End-to-end acceptance on the check profile only. No production/test cleanup SQL."""

from datetime import date
import json
import os
import pyarrow.parquet as pq
import pytest
from qabas_local import db, demo, lake, pipeline, extract


def test_source_boundary():
    with pytest.raises(PermissionError):
        pipeline.run("qabas", seed="small")
    with pytest.raises(PermissionError):
        pipeline.run("qabas", simulate=True)
    with pytest.raises(ValueError):
        db.source_connection("unknown")
    assert db.token("demo", "student", 1) == db.token("demo", "student", 1)
    assert db.token("demo", "student", 1) != db.token("qabas", "student", 1)


def test_missing_snapshot(tmp_path):
    (tmp_path / "manifest.json").write_text('{"counts":{},"checksums":{}}')
    with pytest.raises((KeyError, FileNotFoundError, ValueError)):
        extract.check(tmp_path)


def one(c, query):
    return c.execute(query).fetchone()[0]


def verify_privacy(root, c, audit, log):
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        if path.suffix == ".parquet":
            t = pq.read_table(path)
            assert not set(t.column_names) & {
                "old_value",
                "new_value",
                "text",
                "email",
                "original_text",
                "satisfaction_comment",
                "summary",
                "user_id",
                "student_id",
                "password",
                "token",
                "name",
            }
            assert demo.CANARY not in str(t.to_pylist())
        else:
            assert demo.CANARY.encode() not in path.read_bytes()
    for name in [*lake.GOLD, "releases", "run_log", "v_active", "v_service"]:
        assert demo.CANARY not in str(
            (audit if name in ("releases", "run_log") else c)
            .execute(f"SELECT * FROM {name}")
            .fetchall()
        )
    assert demo.CANARY not in log


@pytest.mark.skipif(
    os.getenv("QA_TEST") != "1", reason="Requires the isolated ephemeral check database"
)
def test_acceptance(capsys):
    assert os.getenv("DB_HOST") in ("checkdb", "127.0.0.1")
    if os.environ["DB_HOST"] == "127.0.0.1":
        assert os.environ["DB_PORT"] == "55433"
    root = db.ROOT / "demo"
    with db.local("seed") as c:
        assert one(c, "SELECT count(*) FROM complaints") == 0
    with db.local("read") as c, c.transaction():
        c.execute("SET TRANSACTION READ ONLY")
        db.verify(c, "demo", "qa_demo")
        with pytest.raises(PermissionError):
            db.verify(c, "qabas", "qa_demo")
        assert not one(c, "SELECT has_column_privilege('complaints','text','SELECT')")
    with db.local("bi") as c:
        assert not one(c, "SELECT has_table_privilege('fact_complaint','UPDATE')")
    with db.local("load") as c:
        c.execute("SELECT pg_advisory_lock(9942,1)")
        with pytest.raises(RuntimeError, match="already running"):
            pipeline.run()
    spark = lake.spark_session()

    def run(**kw):
        return pipeline.run(spark=spark, **kw)

    try:
        a = run(seed="small")
        with db.local("bi") as c, db.local("load") as audit:
            assert (
                one(c, "SELECT count(DISTINCT complaint_id) FROM fact_complaint")
                == 1000
            )
            assert one(c, "SELECT count(*) FROM fact_complaint_event") == 3000
            assert one(c, "SELECT count(*) FROM dim_student") == 200
            assert (
                one(
                    c,
                    "SELECT count(*) FROM bridge_complaint_category WHERE complaint_id=1",
                )
                == 2
            )
            assert (
                one(c, "SELECT count(*) FROM fact_complaint_event WHERE complaint_id=1")
                == 3
            )
            assert one(c, "SELECT sum(complaints) FROM v_monthly") == 1000
            assert one(
                c, "SELECT created_day FROM fact_complaint WHERE complaint_id=1"
            ) == date(2025, 1, 2)
            assert (
                one(
                    c,
                    "SELECT count(*) FROM fact_complaint WHERE complaint_id=3 AND urgency=0",
                )
                == 1
            )
            assert (
                one(c, "SELECT due_at FROM fact_complaint WHERE complaint_id=5") is None
            )
            assert (
                one(
                    c,
                    "SELECT first_resolved_at FROM fact_complaint WHERE complaint_id=6",
                )
                is None
            )
            assert (
                one(
                    c,
                    "SELECT per_100_current_enrollments FROM v_enrollment WHERE course_id=0",
                )
                is None
            )
            assert c.execute(
                "SELECT eligible,excluded,open_count,resolved,closed FROM v_service"
            ).fetchone() == (273, 727, 559, 303, 138)
            old = c.execute(
                "SELECT created_at,urgency FROM fact_complaint WHERE complaint_id=2"
            ).fetchone()
            baseline = c.execute(
                "SELECT complaint_id,fp FROM fact_complaint ORDER BY 1"
            ).fetchall()
            b = run()
            assert a["silver"] == b["silver"] and a["gold"] == b["gold"]
            assert (
                c.execute(
                    "SELECT complaint_id,fp FROM fact_complaint ORDER BY 1"
                ).fetchall()
                == baseline
            )
            assert (
                one(
                    audit,
                    "SELECT sum(added+updated) FROM run_log WHERE batch_id=(SELECT batch_id FROM current_batch) AND stage IN ('silver','gold','publish')",
                )
                == 0
            )
            # Emulate a crash after commit but before the local acknowledgment.
            (root / "last.json").replace(root / "pending.json")
            run(simulate=True)
            with pytest.raises(RuntimeError, match="Injected"):
                run(fail=True)
            pending = json.loads((root / "pending.json").read_text())
            assert one(c, "SELECT batch_id::text FROM current_batch") == b["batch_id"]
            assert (
                c.execute(
                    "SELECT complaint_id,fp FROM fact_complaint ORDER BY 1"
                ).fetchall()
                == baseline
            )
            assert one(c, "SELECT count(*) FROM fact_complaint_event") == 3000
            retry = run()
            assert retry == pending and not (root / "pending.json").exists()
            assert one(c, "SELECT count(*) FROM fact_complaint") == 1001
            assert one(c, "SELECT count(*) FROM v_active") == 1000
            assert (
                one(c, "SELECT status FROM fact_complaint WHERE complaint_id=4")
                == "closed"
            )
            assert (
                one(c, "SELECT deleted_at FROM fact_complaint WHERE complaint_id=3")
                is not None
            )
            assert (
                one(
                    c,
                    "SELECT extract(epoch FROM first_resolved_at-created_at)/3600 FROM fact_complaint WHERE complaint_id=1",
                )
                == 6
            )
            assert c.execute(
                "SELECT created_at,urgency FROM fact_complaint WHERE complaint_id=2"
            ).fetchone() == (old[0], 5)
            assert old[1] == 3
            assert (
                one(
                    c,
                    "SELECT count(*) FROM fact_complaint_event WHERE event_id=10000004",
                )
                == 1
            )
            assert run()["gold"] == retry["gold"]
            with db.local("seed") as writer, writer.transaction():
                writer.execute("UPDATE complaints SET urgency_score=9 WHERE id=2")
                writer.execute(
                    "UPDATE complaint_categories SET category_id=6 WHERE complaint_id=1 AND category_id=(SELECT max(category_id) FROM complaint_categories WHERE complaint_id=1)"
                )
                writer.execute("UPDATE complaints SET category_id=4 WHERE id=1")
                writer.execute(
                    "INSERT INTO complaints(id,user_id,course_id,status,created_at,urgency_score) VALUES(1002,1,1,'pending','2025-03-15',9)"
                )
                writer.execute(
                    "INSERT INTO complaint_history VALUES(10000006,1,'note_added',NULL,'resolved','2025-03-15')"
                )
            bad = run()
            assert (
                one(c, "SELECT urgency FROM fact_complaint WHERE complaint_id=2") == 5
            )
            assert (
                one(c, "SELECT count(*) FROM fact_complaint WHERE complaint_id=1002")
                == 0
            )
            assert one(c, "SELECT count(*) FROM v_active") == 1000
            assert (
                one(
                    c,
                    "SELECT to_status FROM fact_complaint_event WHERE event_id=10000006",
                )
                is None
            )
            assert (
                one(
                    c,
                    "SELECT count(*) FROM bridge_complaint_category WHERE complaint_id=1",
                )
                == 2
            )
            assert (
                one(
                    c,
                    "SELECT count(*) FROM bridge_complaint_category WHERE complaint_id=1 AND category_id=6",
                )
                == 1
            )
            rejected = json.loads(
                (root / "quarantine" / (bad["batch_id"] + ".json")).read_text()
            )
            assert sum(r["reason"] == "urgency outside 1-5" for r in rejected) == 2
            assert all(len(r["key"]) == 64 for r in rejected)
            verify_privacy(root, c, audit, str(capsys.readouterr()))
    finally:
        spark.stop()
