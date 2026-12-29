"""Allow-list projection. No unrestricted audit strings reach the client."""

from datetime import datetime, timezone
import json
import hashlib
from time import monotonic
import pyarrow as pa
import pyarrow.parquet as pq
from .db import source_connection, verify, token, STATUSES

ACTIONS = (
    "created",
    "text_edited",
    "deleted",
    "rated",
    "classified",
    "classification_error",
    "recovered_from_stuck",
    "bulk_closed",
    "bulk_deleted",
    "assigned",
    "note_added",
    "status_changed",
    "category_changed",
    "keyword_added",
    "keyword_removed",
    "reopened",
    "classification_triggered",
)
TRANSITIONS = (
    "status_changed",
    "recovered_from_stuck",
    "bulk_closed",
    "reopened",
    "classification_triggered",
)
INT, S, B, T = pa.int32(), pa.string(), pa.bool_(), pa.timestamp("us", tz="UTC")


def literals(items):
    return "(" + ",".join("'" + x + "'" for x in items) + ")"


def transition(field):
    return f"""CASE WHEN action_type IN {literals(TRANSITIONS)}
               AND {field} IN {literals(STATUSES)} THEN {field} END"""


QUERIES = {
    "courses": (
        """SELECT c.id,c.code,c.department,c.semester,c.academic_year,
 coalesce(a.n,0), coalesce(s.n,0)
 FROM public.courses c
 LEFT JOIN (SELECT course_id,count(DISTINCT student_id)::int n FROM public.course_students GROUP BY 1) s ON s.course_id=c.id
 LEFT JOIN (SELECT course_id,count(DISTINCT admin_id)::int n FROM public.course_admins GROUP BY 1) a ON a.course_id=c.id""",
        dict(
            course_id=INT,
            code=S,
            department=S,
            semester=S,
            academic_year=S,
            instructors=INT,
            enrolled=INT,
        ),
    ),
    "categories": ("SELECT id FROM public.categories", dict(category_id=INT)),
    "complaints": (
        f"""SELECT c.id,u.id,c.course_id,c.created_at::timestamptz,
 c.deleted_at::timestamptz,c.due_date::timestamptz,
 CASE WHEN c.status::text IN {literals(STATUSES)} THEN c.status::text END,
 c.urgency_score,c.is_escalated,c.category_id,coalesce(b.ids,ARRAY[]::integer[])
 FROM public.complaints c LEFT JOIN public.users u ON u.id=c.user_id
 LEFT JOIN (SELECT complaint_id,array_agg(DISTINCT category_id ORDER BY category_id) ids
 FROM public.complaint_categories GROUP BY 1) b ON b.complaint_id=c.id""",
        dict(
            complaint_id=INT,
            student_key=S,
            course_id=INT,
            created_at=T,
            deleted_at=T,
            due_at=T,
            status=S,
            urgency=INT,
            escalated=B,
            legacy_id=INT,
            links=pa.list_(INT),
        ),
    ),
    "events": (
        f"""SELECT id,complaint_id,
 CASE WHEN action_type IN {literals(ACTIONS)} THEN action_type ELSE 'other' END,
 timestamp::timestamptz,{transition("old_value")},{transition("new_value")}
 FROM public.complaint_history""",
        dict(
            event_id=INT,
            complaint_id=INT,
            action=S,
            occurred_at=T,
            from_status=S,
            to_status=S,
        ),
    ),
}


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def extract(root, source, batch):
    started = monotonic()
    folder = root / "bronze" / batch
    tmp = root / "incomplete" / batch
    tmp.mkdir(parents=True)
    when = datetime.now(timezone.utc)
    conn, zone, db = source_connection(source)
    meta = dict(
        source=source,
        batch_id=batch,
        extracted_at=when.isoformat(),
        source_zone=zone,
        counts={},
        checksums={},
    )
    io_seconds = 0.0
    with conn, conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        conn.execute("SET LOCAL search_path TO pg_catalog")
        verify(conn, source, db)
        conn.execute("SELECT set_config('TimeZone',%s,true)", (zone,))
        for name, (query, fields) in QUERIES.items():
            schema = pa.schema(dict(**fields, source=S, batch_id=S, extracted_at=T))
            path = tmp / f"{name}.parquet"
            count = 0
            with (
                conn.cursor(name=f"qa_{name}") as cur,
                pq.ParquetWriter(path, schema, compression="zstd") as out,
            ):
                cur.execute(query)
                while data := cur.fetchmany(8192):
                    columns = [list(col) for col in zip(*data)]
                    if name == "complaints":
                        columns[1] = [
                            token(source, "student", v) if v else None
                            for v in columns[1]
                        ]
                    columns += [[x] * len(data) for x in (source, batch, when)]
                    io_start = monotonic()
                    out.write_table(pa.Table.from_arrays(columns, schema=schema))
                    io_seconds += monotonic() - io_start
                    count += len(data)
            meta["counts"][name] = count
            meta["checksums"][name] = digest(path)
    meta["arrow_write_seconds"] = round(io_seconds, 4)
    meta["snapshot_seconds"] = round(monotonic() - started, 4)
    (tmp / "manifest.json").write_text(json.dumps(meta), encoding="utf8")
    folder.parent.mkdir(exist_ok=True)
    tmp.rename(folder)
    return meta


def check(folder):
    meta = json.loads((folder / "manifest.json").read_text())
    for name in QUERIES:
        path = folder / f"{name}.parquet"
        if (
            digest(path) != meta["checksums"][name]
            or pq.read_metadata(path).num_rows != meta["counts"][name]
        ):
            raise ValueError("Incomplete snapshot")
    return meta
