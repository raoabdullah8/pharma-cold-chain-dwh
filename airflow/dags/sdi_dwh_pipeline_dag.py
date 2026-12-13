"""DAG 2 - ENTERPRISE MASTER WORKFLOW (Milestone 5): one orchestrated run loads all marts of the
fact constellation for every batch the file-watcher lands.

    ingestion -> SDI transform -> [SDI views, ier_mart] ; ier_mart -> eet_mart ; all -> ai_mart -> sla_monitoring
    Cross-mart dependency sensors: ier_mart waits for the SDI conformed dimensions of the batch, eet_mart for
    the IER mart, ai_mart for SDI + IER + EET (data-level checks on ops.transform_log / ops.etl_watermark).
    Retry policy: 2 retries with exponential back-off (1 min -> max 10 min); quality checks never retry.
    SLA policy: per-component targets checked by `sla_monitoring` (ops.sla_status) + Airflow task SLA on end_run.

Original Milestone-1 description (still valid for the SDI part):

    wait_for_landing_files (sensor on the file-watcher's manifest)
        -> start_run
        -> ingest_master                                   (dimension source first, FK checks need it)
        -> [ingest_manufacturing, ingest_delivery, ingest_warehouse, ingest_sales,
            ingest_hospital_demand]  (batch)  +  stream_iot_telemetry (micro-batches)
        -> archive_landing_files
        -> transform.load_dimensions (SCD1/SCD2/junk) -> transform.load_facts
        -> optimize.refresh_materialized_views
        -> ier_mart: load_ier_dimensions -> load_ier_facts -> ier_daily_snapshot -> ier_quality_checks
        -> eet_mart: load_eet_dimensions -> load_eet_facts -> refresh_eet_views -> eet_quality_checks
        -> [query.benchmark_widgets, storage.capture_metrics]
        -> end_run

Runs every 10 minutes (the sensor makes empty runs cheap) or on demand when the watchdog
daemon triggers it through the REST API. All metrics go to the `ops` schema for Grafana.
"""
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup

sys.path.insert(0, "/opt/project")
from src.ingestion.file_watcher import pending_manifests  # noqa: E402
from src.pipeline import tasks  # noqa: E402
from src.pipeline.schemas import SOURCES  # noqa: E402

DEFAULT_ARGS = {
    "owner": "dwh-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=30),
}


def _sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Airflow-native SLA miss: record it next to the component SLAs."""
    from src.pipeline.db import Database, q
    db = Database()
    for s in slas:
        db.execute(f"""INSERT INTO ops.sla_status (run_id, batch_id, component, duration_s, sla_s, status)
                       VALUES ({q(str(s.execution_date))}, 'airflow', {q('airflow_sla:' + s.task_id)}, NULL, NULL, 'BREACHED')
                       ON CONFLICT DO NOTHING;""")


# ----------------------------------------------------------------- callables
def find_manifest(**context):
    conf = context["dag_run"].conf or {}
    if conf.get("manifest"):
        if not Path(conf["manifest"]).exists() or \
                tasks.batch_already_loaded(tasks.manifest_files(conf["manifest"])[0]):
            # Already processed by an earlier run (the scheduled sensor and the watcher can both
            # spot the same manifest). Skip instead of failing, so the run is not marked red.
            raise AirflowSkipException(f"manifest already processed: {conf['manifest']}")
        context["ti"].xcom_push(key="manifest", value=conf["manifest"])
        return True
    for m in pending_manifests():
        batch_id, _ = tasks.manifest_files(m)
        if tasks.batch_already_loaded(batch_id):
            # leftover manifest of a batch that is already in the warehouse (e.g. a delayed file
            # move on a Docker/Windows bind mount): archive it again and keep waiting
            try:
                tasks.archive_manifest(m)
            except Exception as exc:  # noqa: BLE001
                print(f"could not archive leftover manifest {m}: {exc}")
            continue
        context["ti"].xcom_push(key="manifest", value=str(m))
        return True
    return False


def _manifest(context):
    return context["ti"].xcom_pull(task_ids="wait_for_landing_files", key="manifest")


def start(**context):
    batch_id, _ = tasks.manifest_files(_manifest(context))
    run_id = f"{batch_id}__{context['run_id']}"
    tasks.start_run(batch_id, run_id, triggered_by="airflow")
    return {"batch_id": batch_id, "run_id": run_id}


def _ids(context):
    return context["ti"].xcom_pull(task_ids="start_run")


def ingest(source_key, **context):
    return tasks.ingest_source(_manifest(context), source_key, _ids(context)["run_id"])


def archive(**context):
    return tasks.archive_manifest(_manifest(context))


def dims(**context):
    i = _ids(context)
    return tasks.transform_dimensions(i["batch_id"], i["run_id"])


def facts(**context):
    i = _ids(context)
    return tasks.transform_facts(i["batch_id"], i["run_id"])


def optimize(**context):
    i = _ids(context)
    return tasks.optimize(i["batch_id"], i["run_id"])


def ier_dims(**context):
    i = _ids(context)
    return tasks.ier_dimensions(i["batch_id"], i["run_id"])


def ier_facts(**context):
    i = _ids(context)
    return tasks.ier_facts(i["batch_id"], i["run_id"])


def ier_snapshot(**context):
    i = _ids(context)
    return tasks.ier_daily_snapshot(i["batch_id"], i["run_id"])


def ier_checks(**context):
    i = _ids(context)
    return tasks.ier_quality_checks(i["batch_id"], i["run_id"])


def eet_dims(**context):
    i = _ids(context)
    return tasks.eet_dimensions(i["batch_id"], i["run_id"])


def eet_facts(**context):
    i = _ids(context)
    return tasks.eet_facts(i["batch_id"], i["run_id"])


def eet_views(**context):
    i = _ids(context)
    return tasks.eet_refresh_views(i["batch_id"], i["run_id"])


def eet_checks(**context):
    i = _ids(context)
    return tasks.eet_quality_checks(i["batch_id"], i["run_id"])


def mart_sensor(marts):
    def _poke(**context):
        return tasks.marts_ready(_ids(context)["batch_id"], marts)
    return _poke


def ai_facts(**context):
    i = _ids(context)
    return tasks.ai_facts(i["batch_id"], i["run_id"])


def ai_views(**context):
    i = _ids(context)
    return tasks.ai_refresh_views(i["batch_id"], i["run_id"])


def ai_checks(**context):
    i = _ids(context)
    return tasks.ai_quality_checks(i["batch_id"], i["run_id"])


def sla(**context):
    i = _ids(context)
    return tasks.sla_check(i["batch_id"], i["run_id"])


def bench(**context):
    i = _ids(context)
    return tasks.benchmark_queries(i["batch_id"], i["run_id"])


def storage(**context):
    i = _ids(context)
    return tasks.capture_storage(i["batch_id"], i["run_id"])


def finish(**context):
    tasks.end_run(_ids(context)["run_id"], "SUCCESS")


# ----------------------------------------------------------------- DAG
with DAG(
    dag_id="sdi_dwh_pipeline",
    description="ENTERPRISE MASTER: SDI + IER + EET marts + AI constellation: file-watcher ingestion, staging, star schema, query layer",
    start_date=datetime(2026, 11, 1),
    schedule=timedelta(minutes=10),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["sdi", "ier", "eet", "ai", "dwh", "master", "milestone1", "milestone3", "milestone4", "milestone5"],
    sla_miss_callback=_sla_miss,
) as dag:
    wait = PythonSensor(task_id="wait_for_landing_files", python_callable=find_manifest,
                        poke_interval=30, timeout=9 * 60, mode="reschedule", soft_fail=True)
    t_start = PythonOperator(task_id="start_run", python_callable=start)

    with TaskGroup("ingestion") as g_ingest:
        master = PythonOperator(task_id="ingest_master", python_callable=ingest,
                                op_kwargs={"source_key": "01_master_data"})
        for key, meta in SOURCES.items():
            if key == "01_master_data":
                continue
            name = "stream_iot_telemetry" if meta["mode"] == "stream" else f"ingest_{meta['domain']}"
            master >> PythonOperator(task_id=name, python_callable=ingest, op_kwargs={"source_key": key})

    t_archive = PythonOperator(task_id="archive_landing_files", python_callable=archive)

    with TaskGroup("transform") as g_transform:
        t_dims = PythonOperator(task_id="load_dimensions", python_callable=dims)
        t_facts = PythonOperator(task_id="load_facts", python_callable=facts)
        t_dims >> t_facts

    t_opt = PythonOperator(task_id="refresh_materialized_views", python_callable=optimize)

    # Milestone 3: Inventory, Expiry & Replenishment mart (conformed dims come from the SDI transform)
    with TaskGroup("ier_mart") as g_ier:
        i_wait = PythonSensor(task_id="wait_for_sdi_conformed_dims", python_callable=mart_sensor(["sdi_dims"]),
                              poke_interval=10, timeout=900, mode="poke")
        i_dims = PythonOperator(task_id="load_ier_dimensions", python_callable=ier_dims)
        i_facts = PythonOperator(task_id="load_ier_facts", python_callable=ier_facts)
        i_snap = PythonOperator(task_id="ier_daily_snapshot", python_callable=ier_snapshot)
        i_chk = PythonOperator(task_id="ier_quality_checks", python_callable=ier_checks, retries=0)
        i_wait >> i_dims >> i_facts >> i_snap >> i_chk

    # Milestone 4: End-to-End Traceability mart (needs IER's batch / plant / carrier dims and facts)
    with TaskGroup("eet_mart") as g_eet:
        e_wait = PythonSensor(task_id="wait_for_ier_mart", python_callable=mart_sensor(["ier_mart"]),
                              poke_interval=10, timeout=900, mode="poke")
        e_dims = PythonOperator(task_id="load_eet_dimensions", python_callable=eet_dims)
        e_facts = PythonOperator(task_id="load_eet_facts", python_callable=eet_facts)
        e_views = PythonOperator(task_id="refresh_eet_views", python_callable=eet_views)
        e_chk = PythonOperator(task_id="eet_quality_checks", python_callable=eet_checks, retries=0)
        e_wait >> e_dims >> e_facts >> e_views >> e_chk

    # Milestone 5: AI layer - Enterprise Fact Constellation (drill-across of all marts)
    with TaskGroup("ai_mart") as g_ai:
        a_wait = PythonSensor(task_id="wait_for_all_marts", python_callable=mart_sensor(["sdi_mart", "ier_mart", "eet_mart"]),
                              poke_interval=10, timeout=900, mode="poke")
        a_fact = PythonOperator(task_id="load_inventory_360", python_callable=ai_facts)
        a_views = PythonOperator(task_id="refresh_ai_views", python_callable=ai_views)
        a_chk = PythonOperator(task_id="ai_quality_checks", python_callable=ai_checks, retries=0)
        a_wait >> a_fact >> a_views >> a_chk

    t_sla = PythonOperator(task_id="sla_monitoring", python_callable=sla, retries=0)
    t_bench = PythonOperator(task_id="benchmark_dashboard_queries", python_callable=bench)
    t_store = PythonOperator(task_id="capture_storage_metrics", python_callable=storage)
    t_end = PythonOperator(task_id="end_run", python_callable=finish, sla=timedelta(minutes=45))

    wait >> t_start >> g_ingest >> t_archive >> g_transform >> [t_opt, g_ier]
    g_ier >> g_eet
    [t_opt, g_eet] >> g_ai
    g_ai >> [t_bench, t_store]
    [t_bench, t_store] >> t_sla >> t_end
