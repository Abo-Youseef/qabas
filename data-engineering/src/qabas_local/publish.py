"""One transaction for all reporting tables. Delta commits are separate."""

from psycopg.types.json import Jsonb
from .lake import GOLD, columns, keys, chunks, version


def sync(conn, root, source, table, pin):
    data = version(root, "gold/" + table, pin)
    pk = columns(table)
    key = ",".join(pk)
    fields = ",".join(data.column_names)
    expected = dict(zip(keys(data, table), data["fp"].to_pylist()))
    if len(data) != len(expected) or any(k[0] != source for k in expected):
        raise ValueError("Bad Delta key")

    def index():
        with conn.cursor(name="pk_check") as cur:
            cur.execute(f"SELECT {key},fp FROM {table} WHERE source=%s", (source,))
            return {row[:-1]: row[-1] for row in cur}

    old = index()
    added = expected.keys() - old.keys()
    changed = {k for k in old.keys() & expected.keys() if old[k] != expected[k]}
    removed = old.keys() - expected.keys()
    if removed and table != "bridge_complaint_category":
        raise ValueError("Unexpected loss of keys")
    stage = "stage_" + table
    conn.execute(
        f"CREATE TEMP TABLE {stage} (LIKE {table} INCLUDING INDEXES INCLUDING CONSTRAINTS) ON COMMIT DROP"
    )
    if added or changed:
        with conn.cursor().copy(f"COPY {stage} ({fields}) FROM STDIN") as out:
            delta = (
                data
                if len(added) == len(data)
                else data.filter(
                    [k in added or k in changed for k in keys(data, table)]
                )
            )
            for r in chunks(delta):
                k = tuple(r[x] for x in pk)
                if k in added or k in changed:
                    out.write_row(tuple(r.values()))
    if conn.execute(f"SELECT count(*) FROM {stage}").fetchone()[0] != len(added) + len(
        changed
    ):
        raise ValueError("Staging count mismatch")
    if removed:
        conn.execute(
            "CREATE TEMP TABLE unlinked(source text, complaint_id int,category_id int, PRIMARY KEY(source,complaint_id,category_id)) ON COMMIT DROP"
        )
        with conn.cursor().copy("COPY unlinked FROM STDIN") as out:
            for k in removed:
                out.write_row(k)
        conn.execute(
            f"DELETE FROM {table} WHERE ({key}) IN (SELECT {key} FROM unlinked)"
        )
    if added or changed:
        updates = ",".join(
            f"{n}=excluded.{n}" for n in data.column_names if n not in pk
        )
        conn.execute(f"""INSERT INTO {table} ({fields}) SELECT {fields} FROM {stage}
                       ON CONFLICT ({key}) DO UPDATE SET {updates}""")
    del old
    if expected != index():
        raise ValueError("Published keys or fingerprints mismatch")
    return dict(
        rows=len(data), added=len(added), updated=len(changed), removed=len(removed)
    )


def publish(conn, root, state, fail=False):
    source, batch = state["source"], state["batch_id"]
    with conn.transaction():
        stats = {}
        for table in GOLD:
            stats[table] = sync(conn, root, source, table, state["gold"][table])
            if fail and table == "fact_complaint":
                raise RuntimeError("Injected publication failure")
        conn.execute(
            """INSERT INTO releases(source,batch_id,as_of,versions,stats) VALUES (%s,%s,%s,%s,%s)""",
            (
                source,
                batch,
                state["as_of"],
                Jsonb(
                    dict(
                        silver=state["silver"],
                        gold=state["gold"],
                        model_version=state.get("model_version", 0),
                    )
                ),
                Jsonb(stats),
            ),
        )
        conn.execute(
            """INSERT INTO current_batch VALUES (%s,%s)
                        ON CONFLICT(source) DO UPDATE SET batch_id=excluded.batch_id""",
            (source, batch),
        )
    return stats
