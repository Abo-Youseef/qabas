"""No import-time connections. Keep the source lock through the entire release."""

from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator


def refresh():
    from qabas_local.pipeline import run

    try:
        run("demo")
    except Exception as error:
        raise RuntimeError(
            f"Refresh failed ({type(error).__name__}). Check run_log."
        ) from None


def verify():
    from qabas_local.db import local

    with local("bi") as conn:
        if not conn.execute(
            "SELECT EXISTS (SELECT FROM current_batch WHERE source='demo')"
        ).fetchone()[0]:
            raise RuntimeError("No demo release")


with DAG(
    "qabas_local",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
) as dag:
    pipeline = PythonOperator(
        task_id="extract_silver_gold_publish", python_callable=refresh
    )
    audit = PythonOperator(task_id="check_release", python_callable=verify)
    pipeline >> audit
