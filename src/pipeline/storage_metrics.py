"""Storage & staging metrics, captured after every run for the storage dashboard.

    row_count        SELECT COUNT(*) per staging and DWH table
    size_mb          pg_total_relation_size (table + indexes + TOAST)
    footprint        pg_database_size and an os.path.getsize walk of the Postgres data directory
    date coverage    MIN/MAX of each table's business date and number of distinct year-months
"""
import os
from pathlib import Path

from src.pipeline import config
from src.pipeline.db import Database, q

# table -> (layer, source domain, business date expression)
TABLES = {
    "staging.stg_master_data": ("staging", "master", "effective_from_date"),
    "staging.stg_manufacturing_data": ("staging", "manufacturing", "order_date"),
    "staging.stg_manufacturer_delivery_data": ("staging", "delivery", "dispatch_date"),
    "staging.stg_warehouse_data": ("staging", "warehouse", "snapshot_date"),
    "staging.stg_pharmacy_sales_data": ("staging", "sales", "sales_date"),
    "staging.stg_hospital_demand_data": ("staging", "hospital_demand", "demand_month"),
    "staging.stg_iot_streaming_data": ("staging", "iot", "CAST(event_timestamp_utc AS DATE)"),
    "staging.rejected_records": ("staging", "rejected", "CAST(rejected_at AS DATE)"),
    "dwh.fact_sales": ("dwh", "sales", "TO_DATE(CAST(sale_date_key AS TEXT), 'YYYYMMDD')"),
    "dwh.fact_hospital_demand": ("dwh", "hospital_demand", "TO_DATE(CAST(month_date_key AS TEXT), 'YYYYMMDD')"),
    "dwh.dim_medicine": ("dwh", "master", None),
    "dwh.dim_pharmacy": ("dwh", "sales", None),
    "dwh.dim_hospital": ("dwh", "hospital_demand", None),
    "dwh.dim_warehouse": ("dwh", "warehouse", None),
    "dwh.dim_date": ("dwh", "calendar", None),
    "dwh.dim_channel": ("dwh", "sales", None),
    "dwh.dim_sales_profile": ("dwh", "sales", None),
    "dwh.dim_demand_status": ("dwh", "hospital_demand", None),
    "dwh.mv_sales_monthly": ("dwh", "aggregate", None),
    "dwh.mv_hospital_demand_monthly": ("dwh", "aggregate", None),
    "dwh.mv_hospital_category_monthly": ("dwh", "aggregate", None),
    "dwh.mv_hospital_sales_vs_demand": ("dwh", "aggregate", None),
}


def dir_size_mb(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return round(total / 1e6, 3)


def capture(batch_id, run_id=None, db=None):
    db = db or Database()
    for table, (layer, domain, date_expr) in TABLES.items():
        size_sql = (f"pg_total_relation_size('{table}')" if not table.startswith("dwh.fact_sales")
                    else "(SELECT SUM(pg_total_relation_size(inhrelid)) FROM pg_inherits WHERE inhparent = 'dwh.fact_sales'::regclass)")
        if date_expr:
            sql = f"""SELECT COUNT(*), ROUND({size_sql} / 1e6, 3), MIN({date_expr}), MAX({date_expr}),
                      COUNT(DISTINCT TO_CHAR({date_expr}, 'YYYY-MM')) FROM {table}"""
        else:
            sql = f"SELECT COUNT(*), ROUND({size_sql} / 1e6, 3), NULL, NULL, NULL FROM {table}"
        cnt, mb, dmin, dmax, months = db.query(sql)[0]
        exp = None
        if dmin and dmax and dmin != "":
            exp = f"(EXTRACT(YEAR FROM AGE(DATE '{dmax}', DATE '{dmin}')) * 12 + EXTRACT(MONTH FROM AGE(DATE '{dmax}', DATE '{dmin}')) + 1)"
        db.execute(f"""INSERT INTO ops.storage_snapshot (run_id, batch_id, layer, table_name, source_domain, row_count,
            size_mb, min_date, max_date, distinct_months, expected_months) VALUES ({q(run_id)}, {q(batch_id)},
            {q(layer)}, {q(table)}, {q(domain)}, {cnt}, {mb or 0}, {q(dmin or None)}, {q(dmax or None)},
            {months or 'NULL'}, {exp or 'NULL'});""")
    db_mb = float(db.scalar("SELECT ROUND(pg_database_size(current_database()) / 1e6, 3)"))
    data_dir = config.PGDATA or ""
    dd_mb = dir_size_mb(data_dir) if data_dir and Path(data_dir).exists() else None
    if not dd_mb:
        # data directory not readable from this container (e.g. Docker): ask Postgres itself
        # = every database's files + WAL segments (same thing an os.path.getsize walk would count)
        dd_mb = float(db.scalar("""SELECT ROUND(((SELECT SUM(pg_database_size(datname)) FROM pg_database)
                                   + COALESCE((SELECT SUM(size) FROM pg_ls_waldir()), 0)) / 1e6, 3)"""))
    land_mb = dir_size_mb(config.LANDING_DIR)
    db.execute(f"""INSERT INTO ops.database_footprint (run_id, batch_id, database_mb, data_dir_mb, landing_mb)
        VALUES ({q(run_id)}, {q(batch_id)}, {db_mb}, {dd_mb if dd_mb is not None else 'NULL'}, {land_mb});""")
    return {"database_mb": db_mb, "data_dir_mb": dd_mb}
