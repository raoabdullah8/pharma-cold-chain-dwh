"""Task callables shared by the Airflow DAGs and the local runner.

Each function is one unit of work with clear inputs/outputs, so the DAG files stay thin and
the same code is exercised in Airflow and outside it.
"""
import uuid
from pathlib import Path

from src.pipeline import config
from src.pipeline.db import Database, q
from src.pipeline.schemas import SOURCES

BASE_BATCH = "R0_BASE"


def new_run_id(batch_id):
    return f"{batch_id}__{uuid.uuid4().hex[:8]}"


def start_run(batch_id, run_id, triggered_by="airflow", db=None):
    db = db or Database()
    db.execute(f"INSERT INTO ops.pipeline_run (run_id, batch_id, triggered_by) VALUES ({q(run_id)}, {q(batch_id)}, {q(triggered_by)}) ON CONFLICT DO NOTHING;")


def batch_already_loaded(batch_id, db=None):
    """True if a pipeline run for this batch already finished successfully."""
    db = db or Database()
    n = db.scalar(f"SELECT COUNT(*) FROM ops.pipeline_run WHERE batch_id = {q(batch_id)} AND status = 'SUCCESS';")
    return int(n or 0) > 0


def end_run(run_id, status="SUCCESS", db=None):
    db = db or Database()
    db.execute(f"UPDATE ops.pipeline_run SET ended_at = now(), status = {q(status)} WHERE run_id = {q(run_id)};")


# ---------------------------------------------------------------- oversampling layer
def generate_refresh(refresh_key):
    from src.generator.oversample import Oversampler
    stats = Oversampler(refresh_key).run()
    label = config.REFRESHES[refresh_key]["label"]
    files = [str(config.OVERSAMPLED_DIR / label / v["file"]) for v in stats["files"].values()]
    return {"batch_id": label, "files": files, "stats": stats}


def publish_files(batch_id, files):
    from src.ingestion.file_watcher import publish
    return str(publish(batch_id, files))


def publish_base_history():
    files = [config.RAW_DIR / f"{k}.csv" for k in SOURCES]
    return publish_files(BASE_BATCH, files)


# ---------------------------------------------------------------- ingestion layer
def ingest_manifest(manifest, run_id=None, db=None):
    from src.ingestion.file_watcher import process_manifest
    return process_manifest(Path(manifest), run_id=run_id, db=db)


# ---------------------------------------------------------------- transformation + query layers
def init_database():
    from src.transform.transform import init_database as _init
    _init()


def transform_dimensions(batch_id, run_id=None):
    from src.transform.transform import load_dimensions
    return load_dimensions(batch_id, run_id)


def transform_facts(batch_id, run_id=None):
    from src.transform.transform import load_facts
    return load_facts(batch_id, run_id)


def optimize(batch_id, run_id=None):
    from src.transform.transform import refresh_aggregates
    return refresh_aggregates(batch_id, run_id)


# ---------------------------------------------------------------- IER mart (Milestone 3)
def ier_dimensions(batch_id, run_id=None):
    from src.transform.transform import load_ier_dimensions
    return load_ier_dimensions(batch_id, run_id)


def ier_facts(batch_id, run_id=None):
    from src.transform.transform import load_ier_facts
    return load_ier_facts(batch_id, run_id)


def ier_daily_snapshot(batch_id, run_id=None):
    """Refresh the IER snapshot layer (stock position, expiry risk, FEFO, replenishment MVs)."""
    from src.transform.transform import refresh_ier_aggregates
    return refresh_ier_aggregates(batch_id, run_id)


def ier_quality_checks(batch_id, run_id=None, db=None):
    """Post-load checks on the IER mart; a failed check raises so Airflow marks the task red."""
    db = db or Database()
    checks = {
        "snapshot rows with unknown medicine": "SELECT COUNT(*) FROM dwh.fact_inventory_snapshot WHERE medicine_sk = -1",
        "snapshot rows with unknown warehouse": "SELECT COUNT(*) FROM dwh.fact_inventory_snapshot WHERE warehouse_sk = -1",
        "negative closing stock": "SELECT COUNT(*) FROM dwh.fact_inventory_snapshot WHERE closing_qty < 0",
        "received > shipped on replenishment": "SELECT COUNT(*) FROM dwh.fact_replenishment WHERE received_qty > shipped_qty",
        "snapshot rows outside a partition month": "SELECT COUNT(*) FROM ONLY dwh.fact_inventory_snapshot",
    }
    out = {name: int(db.scalar(sql) or 0) for name, sql in checks.items()}
    bad = {k: v for k, v in out.items() if v}
    if bad:
        raise ValueError(f"IER data-quality checks failed: {bad}")
    return out


# ---------------------------------------------------------------- EET mart (Milestone 4)
def eet_dimensions(batch_id, run_id=None):
    from src.transform.transform import load_eet_dimensions
    return load_eet_dimensions(batch_id, run_id)


def eet_facts(batch_id, run_id=None):
    from src.transform.transform import load_eet_facts
    return load_eet_facts(batch_id, run_id)


def eet_refresh_views(batch_id, run_id=None):
    from src.transform.transform import refresh_eet_aggregates
    return refresh_eet_aggregates(batch_id, run_id)


def eet_stream_microbatch():
    from src.transform.transform import eet_stream_microbatch as _mb
    return _mb()


def eet_quality_checks(batch_id, run_id=None, db=None):
    """Post-load checks on the EET mart; a failed check raises so Airflow marks the task red."""
    db = db or Database()
    checks = {
        "readings with unknown device": "SELECT COUNT(*) FROM dwh.fact_telemetry_reading WHERE device_sk = -1",
        "readings outside a partition month": "SELECT COUNT(*) FROM ONLY dwh.fact_telemetry_reading",
        "readings without an allowed range": "SELECT COUNT(*) FROM dwh.fact_telemetry_reading WHERE min_temp_c IS NULL OR max_temp_c IS NULL",
        "hourly rows not matching readings": """SELECT ABS((SELECT COUNT(*) FROM dwh.fact_telemetry_reading)
                                                 - (SELECT COALESCE(SUM(readings), 0) FROM dwh.fact_thermal_exposure_hourly))""",
        "excursion events without an alert": """SELECT COUNT(*) FROM dwh.fact_excursion_event e
                                                 WHERE NOT EXISTS (SELECT 1 FROM ops.eet_alert a WHERE a.excursion_id = e.excursion_id)""",
        "shipments with unknown carrier": "SELECT COUNT(*) FROM dwh.fact_shipment_traceability WHERE carrier_sk = -1",
    }
    out = {name: int(db.scalar(sql) or 0) for name, sql in checks.items()}
    bad = {k: v for k, v in out.items() if v}
    if bad:
        raise ValueError(f"EET data-quality checks failed: {bad}")
    return out


# ---------------------------------------------------------------- AI layer / enterprise orchestration (Milestone 5)
def ai_facts(batch_id, run_id=None):
    from src.transform.transform import load_ai_facts
    return load_ai_facts(batch_id, run_id)


def ai_refresh_views(batch_id, run_id=None):
    from src.transform.transform import refresh_ai_aggregates
    return refresh_ai_aggregates(batch_id, run_id)


def ai_quality_checks(batch_id, run_id=None, db=None):
    db = db or Database()
    checks = {
        "360 rows with unknown warehouse": "SELECT COUNT(*) FROM dwh.fact_inventory_360_daily WHERE warehouse_sk = -1",
        "360 demand differs from fact_sales": """SELECT ABS((SELECT COALESCE(SUM(demand_packs), 0) FROM dwh.fact_inventory_360_daily)
                                                  - (SELECT COALESCE(SUM(s.quantity_sold_packs), 0) FROM dwh.fact_sales s JOIN dwh.dim_medicine m ON m.medicine_sk = s.medicine_sk WHERE s.warehouse_sk <> -1))""",
        "360 supply differs from fact_replenishment": """SELECT ABS((SELECT COALESCE(SUM(inbound_packs), 0) FROM dwh.fact_inventory_360_daily)
                                                  - (SELECT COALESCE(SUM(r.received_qty), 0) FROM dwh.fact_replenishment r JOIN dwh.dim_medicine m ON m.medicine_sk = r.medicine_sk))""",
        "positions without an action": "SELECT COUNT(*) FROM dwh.mv_ai_position_latest WHERE recommended_action IS NULL",
        "negative action quantities": "SELECT COUNT(*) FROM dwh.mv_ai_position_latest WHERE action_qty < 0",
    }
    out = {name: int(db.scalar(sql) or 0) for name, sql in checks.items()}
    bad = {k: v for k, v in out.items() if v}
    if bad:
        raise ValueError(f"AI data-quality checks failed: {bad}")
    return out


# cross-mart dependency checks used by the sensors of the master workflow
MART_READY_SQL = {
    "sdi_dims": "SELECT COUNT(*) FROM ops.transform_log WHERE batch_id = {b} AND step = 'dim_medicine_scd2' AND status = 'SUCCESS'",
    "sdi_mart": "SELECT COUNT(*) FROM ops.etl_watermark WHERE target_table = 'dwh.sdi_mart' AND last_batch_id = {b}",
    "ier_mart": "SELECT COUNT(*) FROM ops.etl_watermark WHERE target_table = 'dwh.ier_mart' AND last_batch_id = {b}",
    "eet_mart": "SELECT COUNT(*) FROM ops.etl_watermark WHERE target_table = 'dwh.eet_mart' AND last_batch_id = {b}",
}


def marts_ready(batch_id, marts, db=None):
    """True when every mart in `marts` has finished loading `batch_id` (data-level dependency check)."""
    db = db or Database()
    return all(int(db.scalar(MART_READY_SQL[m].format(b=q(batch_id))) or 0) > 0 for m in marts)


# SLA targets (seconds) per pipeline component; override with env SLA_<COMPONENT>
def sla_targets():
    import os
    base = {"ingestion": 900, "sdi_mart": 600, "ier_mart": 300, "eet_mart": 420, "ai_mart": 180, "end_to_end": 1800}
    return {k: float(os.getenv(f"SLA_{k.upper()}", v)) for k, v in base.items()}


def sla_check(batch_id, run_id, db=None):
    """Measure each component of this run against its SLA and record it in ops.sla_status.
    A breach is logged (and shown on the observability dashboard) but does not fail the data load."""
    from src.transform import transform as T
    db = db or Database()
    names = {
        "sdi_mart": [n for n, _ in T.load_steps(T.DIM_FILE)] + [n for n, _ in T.load_steps(T.FACT_FILE)]
                    + [f"refresh_{m.split('.')[1]}" for m in T.MATERIALIZED_VIEWS],
        "ier_mart": [n for n, _ in T.load_steps(T.IER_DIM_FILE)] + [n for n, _ in T.load_steps(T.IER_FACT_FILE)]
                    + [f"refresh_{m.split('.')[1]}" for m in T.IER_MATERIALIZED_VIEWS],
        "eet_mart": [n for n, _ in T.load_steps(T.EET_DIM_FILE)] + [n for n, _ in T.load_steps(T.EET_FACT_FILE)]
                    + [f"refresh_{m.split('.')[1]}" for m in T.EET_MATERIALIZED_VIEWS],
        "ai_mart": [n for n, _ in T.load_steps(T.AI_FACT_FILE)] + [f"refresh_{m.split('.')[1]}" for m in T.AI_MATERIALIZED_VIEWS],
    }
    dur = {}
    for comp, steps in names.items():
        lst = ",".join(q(s) for s in steps)
        dur[comp] = float(db.scalar(f"SELECT COALESCE(SUM(duration_s), 0) FROM ops.transform_log "
                                    f"WHERE run_id = {q(run_id)} AND step IN ({lst})") or 0)
    dur["ingestion"] = float(db.scalar(f"SELECT COALESCE(SUM(duration_s), 0) FROM ops.batch_load_log WHERE batch_id = {q(batch_id)}") or 0)
    dur["end_to_end"] = float(db.scalar(f"SELECT EXTRACT(EPOCH FROM now() - started_at) FROM ops.pipeline_run WHERE run_id = {q(run_id)}") or 0)
    sla = sla_targets()
    out = {}
    for comp, d in dur.items():
        status = "MET" if d <= sla[comp] else "BREACHED"
        db.execute(f"""INSERT INTO ops.sla_status (run_id, batch_id, component, duration_s, sla_s, status)
                       VALUES ({q(run_id)}, {q(batch_id)}, {q(comp)}, {round(d, 2)}, {sla[comp]}, {q(status)})
                       ON CONFLICT (run_id, component) DO UPDATE SET duration_s = EXCLUDED.duration_s,
                       sla_s = EXCLUDED.sla_s, status = EXCLUDED.status, checked_at = now();""")
        out[comp] = f"{round(d, 1)}s / {sla[comp]:.0f}s {status}"
    return out


def benchmark_queries(batch_id, run_id=None):
    from src.query.benchmark import dashboard_refresh, run_benchmark
    summary = run_benchmark(batch_id, run_id)
    dashboard_refresh(batch_id, run_id)
    return {f"{w}|{v}": ms for (w, v), ms in summary.items()}


def capture_storage(batch_id, run_id=None):
    from src.pipeline.storage_metrics import capture
    return capture(batch_id, run_id)


# ---------------------------------------------------------------- per-source helpers for Airflow
def manifest_files(manifest):
    from src.ingestion.file_watcher import read_manifest
    batch_id, files = read_manifest(Path(manifest))
    return batch_id, [str(f) for f in files]


def ingest_source(manifest, source_key, run_id=None):
    """Ingest the one file of `source_key` listed in the manifest (batch or stream path)."""
    from src.ingestion.batch_loader import load_file
    from src.ingestion.file_watcher import wait_until_stable
    from src.ingestion.stream_simulator import stream_file
    from src.pipeline.schemas import source_for_file

    batch_id, files = manifest_files(manifest)
    for f in files:
        if source_for_file(Path(f).name) == source_key:
            wait_until_stable(Path(f))
            if SOURCES[source_key]["mode"] == "stream" and batch_id != BASE_BATCH:
                return stream_file(f, batch_id, run_id)
            m = load_file(f, batch_id, run_id)
            return {k: (str(v) if hasattr(v, "isoformat") else v) for k, v in m.items()}
    return {"skipped": source_key}


def archive_manifest(manifest):
    import shutil
    batch_id, files = manifest_files(manifest)
    dest = config.ARCHIVE_DIR / batch_id
    dest.mkdir(parents=True, exist_ok=True)
    for f in files + [manifest]:
        if Path(f).exists():
            shutil.move(f, dest / Path(f).name)
    return str(dest)
