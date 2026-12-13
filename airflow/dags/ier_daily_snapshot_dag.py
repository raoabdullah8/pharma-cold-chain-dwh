"""DAG 3 - IER daily snapshot (Milestone 3: Inventory, Expiry & Replenishment).

The event-driven `sdi_dwh_pipeline` loads new inventory snapshots whenever the file-watcher sees a
batch. This DAG runs every day on its own schedule and re-derives the time-dependent inventory
metrics, so dashboards stay correct even on days when no file arrives:

    ier_daily_snapshot  (refresh stock-position / expiry-risk / FEFO / replenishment MVs:
                         Stockout Risk %, Days of Cover, Days Remaining Shelf Life buckets, FEFO %)
        -> ier_quality_checks
        -> benchmark_ier_widgets  (times the IER widget queries, logged to ops.query_log)

Snapshot facts themselves are partitioned by SnapshotDate (one partition per month, created on load).
"""
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/project")
from src.pipeline import tasks  # noqa: E402

DEFAULT_ARGS = {"owner": "ier-team", "retries": 2, "retry_delay": timedelta(minutes=2),
                "execution_timeout": timedelta(minutes=20)}


def _ids(context):
    batch_id = f"IER_DAILY_{context['ds_nodash']}"
    return batch_id, f"{batch_id}__{context['run_id']}"


def start(**context):
    # The daily refresh does not load a new data batch, so it is NOT written to ops.pipeline_run
    # (that table drives the "latest batch / last refresh" tiles). Its steps are still logged in
    # ops.transform_log and ops.query_log under batch_id IER_DAILY_<date>.
    return dict(zip(("batch_id", "run_id"), _ids(context)))


def snapshot(**context):
    return tasks.ier_daily_snapshot(*_ids(context))


def checks(**context):
    return tasks.ier_quality_checks(*_ids(context))


def bench(**context):
    from airflow.exceptions import AirflowSkipException
    from src.pipeline.db import Database
    from src.query.benchmark import run_benchmark
    if not int(Database().scalar("SELECT COUNT(*) FROM dwh.fact_inventory_snapshot") or 0):
        raise AirflowSkipException("IER mart is empty (no batch loaded yet) - nothing to benchmark")
    batch_id, run_id = _ids(context)
    return {f"{w}|{v}": ms for (w, v), ms in run_benchmark(batch_id, run_id, prefix="I").items()}


def finish(**context):
    return "ok"


with DAG(
    dag_id="ier_daily_snapshot",
    description="IER mart: daily refresh of stock position, expiry risk and FEFO metrics",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ier", "dwh", "milestone3"],
) as dag:
    t_start = PythonOperator(task_id="start_run", python_callable=start)
    t_snap = PythonOperator(task_id="ier_daily_snapshot", python_callable=snapshot)
    t_chk = PythonOperator(task_id="ier_quality_checks", python_callable=checks, retries=0)
    t_bench = PythonOperator(task_id="benchmark_ier_widgets", python_callable=bench)
    t_end = PythonOperator(task_id="end_run", python_callable=finish, trigger_rule="none_failed")
    t_start >> t_snap >> t_chk >> t_bench >> t_end
