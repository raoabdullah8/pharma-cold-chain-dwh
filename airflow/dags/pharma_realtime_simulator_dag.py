"""DAG 5 - 24/7 real-time operations simulator (Milestone 5 - Enterprise Fact Constellation).

Replays one refresh (R1 = 2026-Q1, R2 = 2026-Q2) as a continuous, multi-threaded stream: one producer
thread per source (master, manufacturing releases, shipments, warehouse snapshots, sales, hospital
demand, IoT telemetry) emits its records in event-time order into the landing zone's _incoming area on
an accelerated clock; a coordinator publishes the files and the manifest when every stream is complete.
The file-watcher then starts the master workflow (sdi_dwh_pipeline) exactly as for a normal refresh.

Trigger with conf, e.g.  {"refresh": "R1", "duration_s": 60}
(from PowerShell:  docker compose exec airflow airflow dags trigger pharma_realtime_simulator --conf '{\"refresh\": \"R1\"}')
"""
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/project")

DEFAULT_ARGS = {"owner": "dwh-team", "retries": 1, "retry_delay": timedelta(minutes=1),
                "execution_timeout": timedelta(minutes=30)}


def simulate(**context):
    from src.generator.realtime_simulator import simulate as _sim
    conf = context["dag_run"].conf or {}
    return _sim(conf.get("refresh", "R1"), float(conf.get("duration_s", 60)), int(conf.get("chunks", 30)))


with DAG(
    dag_id="pharma_realtime_simulator",
    description="24/7 real-time simulation: 7 producer threads stream a refresh into the landing zone",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["simulator", "realtime", "milestone5"],
) as dag:
    PythonOperator(task_id="stream_refresh_multithreaded", python_callable=simulate)
