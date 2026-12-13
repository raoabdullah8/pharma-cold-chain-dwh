"""DAG 4 - EET high-frequency telemetry micro-batch (Milestone 4: End-to-End Traceability).

Runs every 2 minutes (project plan: micro-batch / high-frequency execution every 1-5 minutes).
Each run picks up the IoT sensor readings that reached staging since the previous run (watermark on
_ingested_at), and:

    process_new_telemetry   dynamic range validation of every reading against the allowed range of the
                            goods it monitors -> fact_telemetry_reading (monthly partitions)
                            -> hourly thermal exposure incl. Mean Kinetic Temperature
                            -> excursion events (gaps-and-islands) -> ops.eet_alert
                            -> refresh of the exposure view the live heatmaps read
    report_open_alerts      logs the number of open excursion alerts (visible in the task log / XCom)

The same SQL is also run, for a whole refresh, by the eet_mart task group of sdi_dwh_pipeline, so the
two paths never disagree (every step is idempotent).
"""
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/project")
from src.pipeline import tasks  # noqa: E402

DEFAULT_ARGS = {"owner": "eet-team", "retries": 1, "retry_delay": timedelta(seconds=30),
                "execution_timeout": timedelta(minutes=10)}


def process(**context):
    from src.pipeline.db import Database
    exists = Database().scalar("SELECT to_regclass('dwh.fact_telemetry_reading') IS NOT NULL")
    if str(exists).lower() not in ("t", "true"):
        raise AirflowSkipException("EET schema not initialised yet")
    out = tasks.eet_stream_microbatch()
    if not out["batches"]:
        raise AirflowSkipException("no new telemetry since the last micro-batch")
    return out


def report(**context):
    out = context["ti"].xcom_pull(task_ids="process_new_telemetry") or {}
    n = out.get("open_alerts", 0)
    print(f"open cold-chain excursion alerts: {n}")
    return n


with DAG(
    dag_id="eet_telemetry_microbatch",
    description="EET mart: high-frequency micro-batch processing of IoT telemetry and excursion alerting",
    start_date=datetime(2026, 12, 1),
    schedule=timedelta(minutes=2),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["eet", "iot", "streaming", "milestone4"],
) as dag:
    t_proc = PythonOperator(task_id="process_new_telemetry", python_callable=process)
    t_rep = PythonOperator(task_id="report_open_alerts", python_callable=report)
    t_proc >> t_rep
