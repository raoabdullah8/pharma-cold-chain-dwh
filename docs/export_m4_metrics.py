"""Prints the Milestone 4 (EET) report numbers from the live database (run inside the airflow container):
    docker compose exec airflow python /opt/project/docs/export_m4_metrics.py | Out-File -Encoding utf8 docs\\m4_metrics.txt
"""
import json
import sys

sys.path.insert(0, "/opt/project")
from src.pipeline.db import Database  # noqa: E402

db = Database()


def Q(s):
    return db.query(s)


def V(s):
    r = Q(s)
    return float(r[0][0]) if r and r[0][0] is not None else None


cuts = {"R0_BASE": "2025-12-31", "R1_2026Q1": "2026-03-31", "R2_2026Q2": "2026-06-30"}
order = list(cuts)
ev = {}
for b, d in cuts.items():
    k = d.replace("-", "")
    upto = ",".join(repr(x) for x in order[:order.index(b) + 1])
    Z = "dwh.mv_eet_zone_exposure_daily"
    r = {
        "readings_cum": V(f"SELECT COUNT(*) FROM dwh.fact_telemetry_reading WHERE event_date_key <= {k}"),
        "partitions": V(f"SELECT COUNT(*) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE "
                        f"inhparent = 'dwh.fact_telemetry_reading'::regclass AND c.relname <= 'fact_telemetry_reading_{k[:6]}'"),
        "in_range_30d": V(f"SELECT ROUND(100.0 * (1 - SUM(excursion_readings)::numeric / SUM(readings)), 2) FROM {Z} "
                          f"WHERE reading_date > DATE '{d}' - 30 AND reading_date <= DATE '{d}'"),
        "events_30d": V(f"SELECT COUNT(*) FROM dwh.fact_excursion_event WHERE start_ts_utc > TIMESTAMPTZ '{d} 23:59:59+00' - INTERVAL '30 days' "
                        f"AND start_ts_utc <= TIMESTAMPTZ '{d} 23:59:59+00'"),
        "exc_hours_30d": V(f"SELECT ROUND(SUM(excursion_minutes) / 60.0, 0) FROM {Z} WHERE reading_date > DATE '{d}' - 30 AND reading_date <= DATE '{d}'"),
        "events_total": V(f"SELECT COUNT(*) FROM dwh.fact_excursion_event WHERE start_date_key <= {k}"),
        "events_cold_total": V(f"SELECT COUNT(*) FROM dwh.fact_excursion_event e JOIN dwh.dim_device d USING (device_sk) "
                               f"WHERE start_date_key <= {k} AND d.storage_condition = '2-8 C'"),
        "transit_exc_readings": V(f"SELECT COALESCE(SUM(excursion_readings), 0) FROM {Z} WHERE location_type = 'In transit' AND reading_date <= DATE '{d}'"),
        "open_alerts": V(f"SELECT COUNT(*) FROM ops.eet_alert WHERE status = 'Open' AND raised_by IN ({upto})"),
        "shipments": V(f"SELECT COUNT(*) FROM dwh.fact_shipment_traceability WHERE source_batch_id IN ({upto})"),
        "otif_q": V(f"SELECT ROUND(100.0 * SUM(otif) / SUM(shipments), 1) FROM dwh.mv_eet_carrier_monthly "
                    f"WHERE month_start > DATE '{d}' - INTERVAL '3 months' AND month_start <= DATE '{d}'"),
        "freight_pct_value_cum": V(f"SELECT ROUND(100.0 * SUM(freight_cost_usd) / SUM(shipment_value_usd), 2) FROM dwh.mv_eet_carrier_monthly WHERE month_start <= DATE '{d}'"),
    }
    ev[b] = r
final = {
    "trace": Q("SELECT trace_status, COUNT(DISTINCT production_batch_id) FROM dwh.mv_eet_batch_traceability GROUP BY 1 ORDER BY 1"),
    "batches_traced": V("SELECT COUNT(DISTINCT production_batch_id) FROM dwh.mv_eet_batch_traceability"),
    "carriers": Q("SELECT carrier_name, transport_mode, SUM(shipments), ROUND(100.0 * SUM(otif) / SUM(shipments), 1), "
                  "ROUND(SUM(freight_cost_usd) / NULLIF(SUM(shipped_packs), 0), 3), ROUND(100.0 * SUM(freight_cost_usd) / NULLIF(SUM(shipment_value_usd), 0), 1) "
                  "FROM dwh.mv_eet_carrier_monthly GROUP BY 1, 2 ORDER BY 1"),
    "top_zones": Q("SELECT d.storage_zone_id, d.storage_condition, COUNT(*), SUM(duration_minutes) FROM dwh.fact_excursion_event e "
                   "JOIN dwh.dim_device d USING (device_sk) GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 5"),
    "severity": Q("SELECT severity, COUNT(*) FROM dwh.fact_excursion_event GROUP BY 1 ORDER BY 1"),
    "monitored_zones": V("SELECT COUNT(DISTINCT storage_zone_id) FROM dwh.fact_inventory_snapshot WHERE storage_zone_id IN "
                         "(SELECT storage_zone_id FROM dwh.dim_device)"),
    "zones_total": V("SELECT COUNT(DISTINCT storage_zone_id) FROM dwh.fact_inventory_snapshot"),
    "errors": Q("SELECT batch_id, widget, variant, COUNT(*) FROM ops.query_log WHERE NOT success GROUP BY 1, 2, 3 ORDER BY 1"),
    "bench": Q("SELECT batch_id, ROUND(AVG(duration_ms) FILTER (WHERE variant = 'base' AND widget LIKE 'E%'), 1), "
               "ROUND(AVG(duration_ms) FILTER (WHERE variant = 'optimized' AND widget LIKE 'E%'), 2), "
               "COUNT(*) FILTER (WHERE widget LIKE 'E%'), COUNT(*) FILTER (WHERE NOT success AND widget LIKE 'E%') "
               "FROM ops.query_log GROUP BY 1 ORDER BY 1"),
    "eet_transform_s": Q("SELECT batch_id, ROUND(SUM(duration_s)::numeric, 2) FROM ops.transform_log WHERE step IN "
                         "('dim_shipment_scd1','dim_device_scd1','ensure_telemetry_partitions','fact_telemetry_reading',"
                         "'fact_thermal_exposure_hourly','fact_excursion_event','fact_shipment_traceability','raise_excursion_alerts') "
                         "OR step LIKE 'refresh_mv_eet%' GROUP BY 1 ORDER BY 1"),
    "microbatch_runs": Q("SELECT run_id, COUNT(*), ROUND(SUM(duration_s)::numeric, 2) FROM ops.transform_log WHERE run_id LIKE 'EET_STREAM%' GROUP BY 1 ORDER BY 1"),
    "loads": Q("SELECT batch_id, SUM(rows_read), SUM(rows_loaded), SUM(rows_rejected), ROUND(SUM(duration_s), 1) FROM ops.batch_load_log GROUP BY 1 ORDER BY 1"),
}
print("M4JSON=" + json.dumps({"ev": ev, "final": final}, default=str))
