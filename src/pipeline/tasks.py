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
