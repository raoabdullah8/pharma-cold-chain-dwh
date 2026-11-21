"""DAG 1 - Data oversampling layer.

Generates one quarter of synthetic records for all 7 source files and publishes them to the
landing zone. Publishing the manifest is what wakes up the file-watcher / sensor in
`sdi_dwh_pipeline`, so the two DAGs are decoupled exactly like a real upstream system.

Trigger with conf {"refresh": "R1"} or {"refresh": "R2"} (defaults to R1).
"""
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

sys.path.insert(0, "/opt/project")
from src.pipeline import config, tasks  # noqa: E402

DEFAULT_ARGS = {"owner": "sdi-team", "retries": 1, "retry_delay": timedelta(minutes=1)}


def _refresh_key(context):
    return (context["dag_run"].conf or {}).get("refresh", "R1")


def generate(**context):
    out = tasks.generate_refresh(_refresh_key(context))
    return {"batch_id": out["batch_id"], "files": out["files"],
            "rows": {k: v["rows_written"] for k, v in out["stats"]["files"].items()}}


def check_volumes(**context):
    """Quality gate: every file except master must contain new rows."""
    rows = context["ti"].xcom_pull(task_ids="generate_refresh")["rows"]
    empty = [k for k, n in rows.items() if n == 0]
    if empty:
        raise ValueError(f"generator produced no rows for {empty}")
    return True


def publish(**context):
    g = context["ti"].xcom_pull(task_ids="generate_refresh")
    return tasks.publish_files(g["batch_id"], g["files"])


with DAG(
    dag_id="pharma_oversampling",
    description="Synthesize the next quarter of source data for all 7 files and drop it in the landing zone",
    start_date=datetime(2026, 11, 1),
    schedule=None,                      # triggered per refresh (twice for Milestone 1)
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["oversampling", "milestone1"],
) as dag:
    t_generate = PythonOperator(task_id="generate_refresh", python_callable=generate)
    t_check = ShortCircuitOperator(task_id="check_volumes", python_callable=check_volumes)
    t_publish = PythonOperator(task_id="publish_to_landing_zone", python_callable=publish)

    t_generate >> t_check >> t_publish
