from pathlib import Path
from . import db

SQL = Path(__file__).resolve().parents[2] / "sql" / "report.sql"


def report():
    with db.local("bi") as c:
        for stmt in SQL.read_text().split(";"):
            if not stmt.strip():
                continue
            result = c.execute(stmt)
            if result.description:
                print(" | ".join(f.name for f in result.description))
                for row in result:
                    print(" | ".join("NULL" if v is None else str(v) for v in row))
                print()
