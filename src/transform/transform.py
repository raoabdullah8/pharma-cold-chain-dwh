"""Transformation & dimensional-modelling layer: staging batch -> SDI star schema.

SQL lives in sql/dwh/*.sql and is split into named steps with `-- @step <name>` markers so
each step can be logged (ops.transform_log) and, in Airflow, run as its own task.
"""
import re
import time
from datetime import datetime, timezone

from src.pipeline.config import SQL_DIR
from src.pipeline.db import Database, q

DIM_FILE = SQL_DIR / "dwh" / "02_load_dimensions.sql"
FACT_FILE = SQL_DIR / "dwh" / "03_load_facts.sql"
AGG_FILE = SQL_DIR / "dwh" / "04_aggregates.sql"
DDL_FILES = [SQL_DIR / "staging" / "00_ops_schema.sql", SQL_DIR / "staging" / "01_staging_tables.sql",
             SQL_DIR / "dwh" / "01_dwh_schema.sql"]
MATERIALIZED_VIEWS = ["dwh.mv_sales_monthly", "dwh.mv_hospital_demand_monthly", "dwh.mv_hospital_category_monthly",
                      "dwh.mv_hospital_sales_vs_demand"]


def load_steps(path):
    """Return an ordered list of (step_name, sql) from a file with `-- @step` markers."""
    text = path.read_text()
    parts = re.split(r"^-- @step (\w+)\s*$", text, flags=re.M)
    return [(parts[i], parts[i + 1].strip()) for i in range(1, len(parts), 2)]


def init_database(db=None):
    db = db or Database()
    for f in DDL_FILES:
        db.execute_file(f)
    for _, sql in load_steps(AGG_FILE):
        db.execute(sql)
    # dim_date is static: load once
    for name, sql in load_steps(DIM_FILE):
        if name == "dim_date":
            db.execute(sql)
    init_ier(db)
    init_eet(db)
    init_ai(db)


def _log(db, run_id, batch_id, step, started, dur, rows, status, err=None):
    db.execute(f"""INSERT INTO ops.transform_log (run_id, batch_id, step, started_at, duration_s, rows_affected,
        status, error_message) VALUES ({q(run_id)}, {q(batch_id)}, {q(step)}, {q(started.isoformat())},
        {round(dur, 3)}, {rows if rows is not None else 'NULL'}, {q(status)}, {q(err)});""")


def run_steps(path, batch_id, run_id=None, db=None, only=None, counts=None):
    db = db or Database()
    results = {}
    for name, sql in load_steps(path):
        if only and name not in only:
            continue
        started = datetime.now(timezone.utc)
        t0 = time.perf_counter()
        before = int(db.scalar(counts[name])) if counts and name in counts else None
        try:
            db.execute(sql.replace(":batch_id", batch_id))
        except Exception as exc:
            _log(db, run_id, batch_id, name, started, time.perf_counter() - t0, None, "FAILED", str(exc)[:1000])
            raise
        after = int(db.scalar(counts[name])) if counts and name in counts else None
        rows = (after - before) if before is not None else None
        _log(db, run_id, batch_id, name, started, time.perf_counter() - t0, rows, "SUCCESS")
        results[name] = rows
    return results


DIM_COUNTS = {
    "dim_medicine_scd2": "SELECT COUNT(*) FROM dwh.dim_medicine",
    "dim_pharmacy_scd1": "SELECT COUNT(*) FROM dwh.dim_pharmacy",
    "dim_hospital_scd1": "SELECT COUNT(*) FROM dwh.dim_hospital",
    "dim_warehouse_scd1": "SELECT COUNT(*) FROM dwh.dim_warehouse",
    "dim_channel": "SELECT COUNT(*) FROM dwh.dim_channel",
    "dim_sales_profile_junk": "SELECT COUNT(*) FROM dwh.dim_sales_profile",
    "dim_demand_status_junk": "SELECT COUNT(*) FROM dwh.dim_demand_status",
}
FACT_COUNTS = {
    "fact_sales": "SELECT COUNT(*) FROM dwh.fact_sales",
    "fact_hospital_demand": "SELECT COUNT(*) FROM dwh.fact_hospital_demand",
}


def load_dimensions(batch_id, run_id=None, db=None):
    return run_steps(DIM_FILE, batch_id, run_id, db, only=[k for k in DIM_COUNTS], counts=DIM_COUNTS)


def load_facts(batch_id, run_id=None, db=None):
    return run_steps(FACT_FILE, batch_id, run_id, db, counts=FACT_COUNTS)


def refresh_aggregates(batch_id, run_id=None, db=None):
    """Refresh materialized views (CONCURRENTLY once populated) and update planner statistics."""
    db = db or Database()
    out = {}
    for mv in MATERIALIZED_VIEWS:
        started = datetime.now(timezone.utc)
        t0 = time.perf_counter()
        populated = db.scalar(f"SELECT ispopulated FROM pg_matviews WHERE schemaname||'.'||matviewname = {q(mv)}")
        mode = "CONCURRENTLY " if str(populated).lower() in ("t", "true") else ""
        db.execute(f"REFRESH MATERIALIZED VIEW {mode}{mv};")
        rows = int(db.scalar(f"SELECT COUNT(*) FROM {mv}"))
        _log(db, run_id, batch_id, f"refresh_{mv.split('.')[1]}", started, time.perf_counter() - t0, rows, "SUCCESS")
        out[mv] = rows
    db.execute("ANALYZE dwh.fact_sales; ANALYZE dwh.fact_hospital_demand; ANALYZE dwh.dim_medicine;")
    db.execute(f"""INSERT INTO ops.etl_watermark (target_table, last_batch_id, updated_at)
                   VALUES ('dwh.sdi_mart', {q(batch_id)}, now())
                   ON CONFLICT (target_table) DO UPDATE SET last_batch_id = EXCLUDED.last_batch_id, updated_at = now();""")
    return out


# ================================================================== IER mart (Milestone 3)
IER_DIR = SQL_DIR / "ier"
IER_DDL = IER_DIR / "01_ier_schema.sql"
IER_DIM_FILE = IER_DIR / "02_ier_load_dimensions.sql"
IER_FACT_FILE = IER_DIR / "03_ier_load_facts.sql"
IER_AGG_FILE = IER_DIR / "04_ier_aggregates.sql"
IER_MATERIALIZED_VIEWS = ["dwh.mv_ier_stock_position_daily", "dwh.mv_ier_expiry_risk",
                          "dwh.mv_ier_fefo_daily", "dwh.mv_ier_replenishment_monthly"]

IER_DIM_COUNTS = {
    "dim_plant_scd1": "SELECT COUNT(*) FROM dwh.dim_plant",
    "dim_carrier_scd1": "SELECT COUNT(*) FROM dwh.dim_carrier",
    "dim_batch_scd1": "SELECT COUNT(*) FROM dwh.dim_batch",
    "dim_inventory_profile_junk": "SELECT COUNT(*) FROM dwh.dim_inventory_profile",
}
IER_FACT_COUNTS = {
    "fact_inventory_snapshot": "SELECT COUNT(*) FROM dwh.fact_inventory_snapshot",
    "fact_batch_production": "SELECT COUNT(*) FROM dwh.fact_batch_production",
    "fact_replenishment": "SELECT COUNT(*) FROM dwh.fact_replenishment",
}


def init_ier(db=None):
    """Create the IER star schema and its (empty) materialized views. Safe to run repeatedly."""
    db = db or Database()
    db.execute_file(IER_DDL)
    for _, sql in load_steps(IER_AGG_FILE):
        db.execute(sql)


def load_ier_dimensions(batch_id, run_id=None, db=None):
    return run_steps(IER_DIM_FILE, batch_id, run_id, db, counts=IER_DIM_COUNTS)


def load_ier_facts(batch_id, run_id=None, db=None):
    return run_steps(IER_FACT_FILE, batch_id, run_id, db, counts=IER_FACT_COUNTS)


def refresh_ier_aggregates(batch_id, run_id=None, db=None):
    """Daily snapshot layer: refresh the IER materialized views and planner statistics."""
    db = db or Database()
    out = {}
    for mv in IER_MATERIALIZED_VIEWS:
        started = datetime.now(timezone.utc)
        t0 = time.perf_counter()
        populated = db.scalar(f"SELECT ispopulated FROM pg_matviews WHERE schemaname||'.'||matviewname = {q(mv)}")
        mode = "CONCURRENTLY " if str(populated).lower() in ("t", "true") else ""
        db.execute(f"REFRESH MATERIALIZED VIEW {mode}{mv};")
        rows = int(db.scalar(f"SELECT COUNT(*) FROM {mv}"))
        _log(db, run_id, batch_id, f"refresh_{mv.split('.')[1]}", started, time.perf_counter() - t0, rows, "SUCCESS")
        out[mv] = rows
    db.execute("ANALYZE dwh.fact_inventory_snapshot; ANALYZE dwh.fact_replenishment; ANALYZE dwh.fact_batch_production;")
    db.execute(f"""INSERT INTO ops.etl_watermark (target_table, last_batch_id, updated_at)
                   VALUES ('dwh.ier_mart', {q(batch_id)}, now())
                   ON CONFLICT (target_table) DO UPDATE SET last_batch_id = EXCLUDED.last_batch_id, updated_at = now();""")
    return out


# ================================================================== EET mart (Milestone 4)
EET_DIR = SQL_DIR / "eet"
EET_DDL = EET_DIR / "01_eet_schema.sql"
EET_DIM_FILE = EET_DIR / "02_eet_load_dimensions.sql"
EET_FACT_FILE = EET_DIR / "03_eet_load_facts.sql"
EET_AGG_FILE = EET_DIR / "04_eet_aggregates.sql"
EET_MATERIALIZED_VIEWS = ["dwh.mv_eet_zone_exposure_daily", "dwh.mv_eet_carrier_monthly",
                          "dwh.mv_eet_batch_traceability"]

EET_DIM_COUNTS = {
    "dim_shipment_scd1": "SELECT COUNT(*) FROM dwh.dim_shipment",
    "dim_device_scd1": "SELECT COUNT(*) FROM dwh.dim_device",
}
EET_FACT_COUNTS = {
    "fact_telemetry_reading": "SELECT COUNT(*) FROM dwh.fact_telemetry_reading",
    "fact_thermal_exposure_hourly": "SELECT COUNT(*) FROM dwh.fact_thermal_exposure_hourly",
    "fact_excursion_event": "SELECT COUNT(*) FROM dwh.fact_excursion_event",
    "fact_shipment_traceability": "SELECT COUNT(*) FROM dwh.fact_shipment_traceability",
    "raise_excursion_alerts": "SELECT COUNT(*) FROM ops.eet_alert",
}
EET_STREAM_STEPS = ["ensure_telemetry_partitions", "fact_telemetry_reading", "fact_thermal_exposure_hourly",
                    "fact_excursion_event", "raise_excursion_alerts"]


def init_eet(db=None):
    """Create the EET star schema and its (empty) materialized views. Safe to run repeatedly."""
    db = db or Database()
    db.execute_file(EET_DDL)
    for _, sql in load_steps(EET_AGG_FILE):
        db.execute(sql)


def load_eet_dimensions(batch_id, run_id=None, db=None):
    return run_steps(EET_DIM_FILE, batch_id, run_id, db, counts=EET_DIM_COUNTS)


def load_eet_facts(batch_id, run_id=None, db=None):
    return run_steps(EET_FACT_FILE, batch_id, run_id, db, counts=EET_FACT_COUNTS)


def refresh_eet_aggregates(batch_id, run_id=None, db=None):
    db = db or Database()
    out = {}
    for mv in EET_MATERIALIZED_VIEWS:
        started = datetime.now(timezone.utc)
        t0 = time.perf_counter()
        populated = db.scalar(f"SELECT ispopulated FROM pg_matviews WHERE schemaname||'.'||matviewname = {q(mv)}")
        mode = "CONCURRENTLY " if str(populated).lower() in ("t", "true") else ""
        db.execute(f"REFRESH MATERIALIZED VIEW {mode}{mv};")
        rows = int(db.scalar(f"SELECT COUNT(*) FROM {mv}"))
        _log(db, run_id, batch_id, f"refresh_{mv.split('.')[1]}", started, time.perf_counter() - t0, rows, "SUCCESS")
        out[mv] = rows
    db.execute("ANALYZE dwh.fact_telemetry_reading; ANALYZE dwh.fact_thermal_exposure_hourly; "
               "ANALYZE dwh.fact_shipment_traceability;")
    db.execute(f"""INSERT INTO ops.etl_watermark (target_table, last_batch_id, updated_at)
                   VALUES ('dwh.eet_mart', {q(batch_id)}, now())
                   ON CONFLICT (target_table) DO UPDATE SET last_batch_id = EXCLUDED.last_batch_id, updated_at = now();""")
    return out


def eet_stream_microbatch(db=None):
    """High-frequency path (Airflow every 2 minutes): pick up telemetry that landed in staging since the
    last micro-batch, validate it against each logger's allowed range, roll it into the hourly exposure
    table, detect excursion events, raise alerts and refresh the exposure view."""
    db = db or Database()
    wm = db.scalar("SELECT updated_at FROM ops.etl_watermark WHERE target_table = 'dwh.eet_stream'")
    cond = f"_ingested_at > {q(str(wm))}::timestamptz" if wm and str(wm) not in ("", "None") else "TRUE"
    batches = [r[0] for r in db.query(f"SELECT DISTINCT _batch_id FROM staging.stg_iot_streaming_data WHERE {cond}")]
    newest = db.scalar(f"SELECT MAX(_ingested_at) FROM staging.stg_iot_streaming_data WHERE {cond}")
    out = {"batches": batches, "steps": {}}
    for b in batches:
        run_id = f"EET_STREAM__{b}"
        run_steps(EET_DIM_FILE, b, run_id, db, only=["dim_shipment_scd1", "dim_device_scd1"], counts=EET_DIM_COUNTS)
        out["steps"][b] = run_steps(EET_FACT_FILE, b, run_id, db, only=EET_STREAM_STEPS, counts=EET_FACT_COUNTS)
    if batches:
        populated = db.scalar("SELECT ispopulated FROM pg_matviews WHERE matviewname = 'mv_eet_zone_exposure_daily'")
        mode = "CONCURRENTLY " if str(populated).lower() in ("t", "true") else ""
        db.execute(f"REFRESH MATERIALIZED VIEW {mode}dwh.mv_eet_zone_exposure_daily;")
        db.execute(f"""INSERT INTO ops.etl_watermark (target_table, last_batch_id, updated_at)
                       VALUES ('dwh.eet_stream', {q(batches[-1])}, {q(str(newest))}::timestamptz)
                       ON CONFLICT (target_table) DO UPDATE SET last_batch_id = EXCLUDED.last_batch_id,
                       updated_at = EXCLUDED.updated_at;""")
    out["open_alerts"] = int(db.scalar("SELECT COUNT(*) FROM ops.eet_alert WHERE status = 'Open'") or 0)
    return out


# ================================================================== AI layer - Enterprise Fact Constellation (Milestone 5)
AI_DIR = SQL_DIR / "ai"
AI_DDL = AI_DIR / "01_ai_schema.sql"
AI_FACT_FILE = AI_DIR / "02_ai_load_facts.sql"
AI_AGG_FILE = AI_DIR / "03_ai_aggregates.sql"
AI_MATERIALIZED_VIEWS = ["dwh.mv_ai_position_latest", "dwh.mv_ai_weekly_flow", "dwh.mv_ai_monthly_balance"]
AI_FACT_COUNTS = {"fact_inventory_360_daily": "SELECT COUNT(*) FROM dwh.fact_inventory_360_daily"}


def init_ai(db=None):
    db = db or Database()
    db.execute_file(AI_DDL)
    for _, sql in load_steps(AI_AGG_FILE):
        db.execute(sql)


def load_ai_facts(batch_id, run_id=None, db=None):
    return run_steps(AI_FACT_FILE, batch_id, run_id, db, counts=AI_FACT_COUNTS)


def refresh_ai_aggregates(batch_id, run_id=None, db=None):
    db = db or Database()
    out = {}
    for mv in AI_MATERIALIZED_VIEWS:
        started = datetime.now(timezone.utc)
        t0 = time.perf_counter()
        populated = db.scalar(f"SELECT ispopulated FROM pg_matviews WHERE schemaname||'.'||matviewname = {q(mv)}")
        mode = "CONCURRENTLY " if str(populated).lower() in ("t", "true") else ""
        db.execute(f"REFRESH MATERIALIZED VIEW {mode}{mv};")
        rows = int(db.scalar(f"SELECT COUNT(*) FROM {mv}"))
        _log(db, run_id, batch_id, f"refresh_{mv.split('.')[1]}", started, time.perf_counter() - t0, rows, "SUCCESS")
        out[mv] = rows
    db.execute("ANALYZE dwh.fact_inventory_360_daily;")
    db.execute(f"""INSERT INTO ops.etl_watermark (target_table, last_batch_id, updated_at)
                   VALUES ('dwh.ai_mart', {q(batch_id)}, now())
                   ON CONFLICT (target_table) DO UPDATE SET last_batch_id = EXCLUDED.last_batch_id, updated_at = now();""")
    return out
