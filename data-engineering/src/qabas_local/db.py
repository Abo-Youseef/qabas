"""The optional source cannot be passed to the writer or the publisher."""

import os
import hmac
import hashlib
from pathlib import Path
from zoneinfo import ZoneInfo
import psycopg

ROOT = Path(os.getenv("LAKE", "lake"))
STATUSES = (
    "pending",
    "classifying",
    "classified",
    "error",
    "in_progress",
    "resolved",
    "closed",
)
TABLES = (
    "users",
    "courses",
    "categories",
    "course_students",
    "course_admins",
    "complaints",
    "complaint_categories",
    "complaint_history",
)


def token(source, purpose, value):
    key = bytes.fromhex(os.environ["HMAC_KEY"])
    if len(key) < 32:
        raise ValueError("Local key missing or too short")
    return hmac.new(
        key, f"{source}|{purpose}|{value}".encode(), hashlib.sha256
    ).hexdigest()


def local(role):
    db, name, secret = {
        "seed": ("qa_demo", "qa_seed", "SEED_PASSWORD"),
        "read": ("qa_demo", "qa_read", "READER_PASSWORD"),
        "load": ("qa_reporting", "qa_load", "LOADER_PASSWORD"),
        "bi": ("qa_reporting", "qa_bi", "BI_PASSWORD"),
    }[role]
    conn = psycopg.connect(
        host=os.getenv("DB_HOST", "db"),
        port=int(os.getenv("DB_PORT", 5432)),
        dbname=db,
        user=name,
        password=os.environ[secret],
        connect_timeout=8,
        autocommit=True,
        options="-c timezone=UTC",
    )
    if conn.execute("SELECT current_database(),current_user").fetchone() != (db, name):
        conn.close()
        raise PermissionError("Unexpected local database")
    return conn


def source_connection(source):
    if source == "demo":
        return local("read"), "UTC", "qa_demo"
    if source != "qabas":
        raise ValueError("Unknown source")
    zone = os.environ["QABAS_ZONE"]
    ZoneInfo(zone)  # Explicit confirmation of how naive UTC/local values were stored.
    name = os.environ["QABAS_DB"]
    if not name or name in (
        "qa_demo",
        "qa_reporting",
        "postgres",
        "template0",
        "template1",
    ):
        raise PermissionError("Invalid source database")
    return (
        psycopg.connect(
            host=os.getenv("QABAS_HOST", "host.docker.internal"),
            port=int(os.getenv("QABAS_PORT", "5432")),
            dbname=name,
            user="qabas_analytics_ro",
            password=os.environ["QABAS_PASSWORD"],
            connect_timeout=8,
            autocommit=True,
        ),
        zone,
        name,
    )


def verify(conn, source, db):
    expected = "qa_read" if source == "demo" else "qabas_analytics_ro"
    identity = conn.execute("""
        SELECT current_database(),current_user,session_user,current_setting('transaction_read_only'),
          current_setting('default_transaction_read_only'),
          NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls
               OR d.datdba=r.oid OR has_database_privilege(d.oid,'CREATE')
               OR has_schema_privilege('public','CREATE')
               OR EXISTS(SELECT FROM pg_auth_members WHERE member=r.oid))
        FROM pg_roles r, pg_database d WHERE r.rolname=current_user AND d.datname=current_database()
    """).fetchone()
    if identity != (db, expected, expected, "on", "on", True):
        raise PermissionError("Use a dedicated read-only login")
    unsafe = conn.execute("""
        SELECT EXISTS(SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
          WHERE n.nspname NOT IN ('pg_catalog','information_schema') AND c.relkind IN ('r','p','v','f','m')
          AND (c.relowner=current_user::regrole OR has_table_privilege(c.oid,'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES')
              OR has_any_column_privilege(c.oid,'INSERT,UPDATE,REFERENCES')))
    """).fetchone()[0]
    if unsafe:
        raise PermissionError("Writable source role")
    objects = conn.execute(
        """
        SELECT count(*) FROM pg_class WHERE relnamespace='public'::regnamespace
        AND relname=ANY(%s) AND relkind IN ('r','p') AND NOT relrowsecurity
        AND has_any_column_privilege(oid,'SELECT')
    """,
        (list(TABLES),),
    ).fetchone()[0]
    if objects != len(TABLES):
        raise PermissionError("Incomplete source access")
