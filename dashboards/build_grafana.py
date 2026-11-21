"""Builds the 4 Grafana data-engineering dashboards (JSON) that read the ops schema.
Run once: python dashboards/build_grafana.py  -> dashboards/grafana/json/*.json"""
import json
from pathlib import Path

OUT = Path(__file__).parent / "grafana" / "json"
DS = {"type": "grafana-postgresql-datasource", "uid": "pharma-dwh"}
LATEST = "(SELECT batch_id FROM ops.pipeline_run WHERE status = 'SUCCESS' ORDER BY ended_at DESC LIMIT 1)"


NEUTRAL = {"mode": "fixed", "fixedColor": "#8ab8ff"}


def panel(pid, title, ptype, sql, x, y, w, h, fmt="table", options=None, field=None):
    field = dict(field or {})
    if ptype == "stat":
        field.setdefault("color", NEUTRAL)
        options = dict(options or {})
        options.setdefault("colorMode", "value")
        options.setdefault("graphMode", "none")
        options.setdefault("reduceOptions", {"values": False, "calcs": ["lastNotNull"], "fields": "/.*/"})
    return {"id": pid, "title": title, "type": ptype, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": [{"refId": "A", "datasource": DS, "rawQuery": True, "editorMode": "code",
                         "format": fmt, "rawSql": sql}],
            "options": options or {}, "fieldConfig": {"defaults": field or {}, "overrides": []}}


def dashboard(uid, title, panels, time_from="now-7d"):
    return {"uid": uid, "title": title, "schemaVersion": 39, "refresh": "30s", "time": {"from": time_from, "to": "now"},
            "tags": ["pharma", "data-engineering", "milestone1"], "panels": panels}


BAR_H = {"orientation": "horizontal", "showValue": "always", "xField": "file", "legend": {"showLegend": False}}

batch = dashboard("de-batch", "1. Batch Ingestion", [
    panel(1, "Batch success rate (%)", "stat",
          "SELECT ROUND(100.0 * SUM(CASE WHEN status='SUCCESS' THEN 1 ELSE 0 END) / COUNT(*), 2) AS success_rate FROM ops.batch_load_log",
          0, 0, 6, 5, field={"unit": "percent", "min": 0, "max": 100}),
    panel(2, "Files loaded", "stat", "SELECT COUNT(*) AS files FROM ops.batch_load_log", 6, 0, 6, 5),
    panel(3, "Rows loaded (all batches)", "stat", "SELECT SUM(rows_loaded) AS rows FROM ops.batch_load_log", 12, 0, 6, 5),
    panel(4, "Rows rejected by validation", "stat", "SELECT SUM(rows_rejected) AS rejected FROM ops.batch_load_log", 18, 0, 6, 5),
    panel(5, "Load duration (s) per source file - latest batch", "barchart",
          f"SELECT source_domain AS file, duration_s FROM ops.batch_load_log WHERE batch_id = {LATEST} ORDER BY duration_s DESC",
          0, 5, 12, 10, options=BAR_H, field={"unit": "s"}),
    panel(6, "Rows processed per batch", "barchart",
          "SELECT batch_id AS file, SUM(rows_read) AS rows_read, SUM(rows_loaded) AS rows_loaded, SUM(rows_rejected) AS rows_rejected "
          "FROM ops.batch_load_log GROUP BY batch_id ORDER BY MIN(started_at)", 12, 5, 12, 10,
          options={"orientation": "vertical", "showValue": "auto", "xField": "file", "stacking": "none"}),
    panel(7, "Load log", "table",
          "SELECT batch_id, source_domain, file_name, rows_read, rows_loaded, rows_rejected, duration_s, rows_per_second, status, started_at "
          "FROM ops.batch_load_log ORDER BY started_at DESC", 0, 15, 24, 9),
])

stream = dashboard("de-stream", "2. Streaming Ingestion (IoT telemetry)", [
    panel(1, "Average throughput (events/s)", "stat",
          "SELECT ROUND(SUM(events_committed) / SUM(EXTRACT(EPOCH FROM window_end - window_start)), 1) AS eps FROM ops.stream_metrics",
          0, 0, 6, 5, field={"unit": "short"}),
    panel(2, "Avg end-to-end latency (s)", "stat", "SELECT ROUND(AVG(avg_latency_s), 3) AS latency FROM ops.stream_metrics",
          6, 0, 6, 5, field={"unit": "s"}),
    panel(3, "Malformed / dropped records", "stat", "SELECT SUM(malformed_dropped) AS dropped FROM ops.stream_metrics", 12, 0, 6, 5),
    panel(4, "Events committed", "stat", "SELECT SUM(events_committed) AS events FROM ops.stream_metrics", 18, 0, 6, 5),
    panel(5, "Stream throughput (events/s) per micro-batch", "timeseries",
          "SELECT window_end AS time, throughput_eps AS \"throughput eps\" FROM ops.stream_metrics ORDER BY 1",
          0, 5, 24, 9, fmt="time_series"),
    panel(6, "End-to-end latency (s): avg vs p95", "timeseries",
          "SELECT window_end AS time, avg_latency_s AS avg, p95_latency_s AS p95 FROM ops.stream_metrics ORDER BY 1",
          0, 14, 12, 8, fmt="time_series", field={"unit": "s"}),
    panel(7, "Malformed records per micro-batch", "timeseries",
          "SELECT window_end AS time, malformed_dropped AS malformed FROM ops.stream_metrics ORDER BY 1",
          12, 14, 12, 8, fmt="time_series"),
], time_from="now-1h")

storage = dashboard("de-storage", "3. Storage & Staging", [
    panel(1, "Database size (MB)", "stat", "SELECT database_mb FROM ops.database_footprint ORDER BY taken_at DESC LIMIT 1",
          0, 0, 6, 5, field={"unit": "decmbytes"}),
    panel(2, "Postgres data directory (MB)", "stat",
          "SELECT data_dir_mb FROM ops.database_footprint ORDER BY taken_at DESC LIMIT 1", 6, 0, 6, 5, field={"unit": "decmbytes"}),
    panel(3, "Rows in star schema (facts + dims)", "stat",
          f"SELECT SUM(row_count) FROM ops.storage_snapshot WHERE batch_id = {LATEST} AND layer='dwh' AND table_name NOT LIKE 'dwh.mv_%'",
          12, 0, 6, 5),
    panel(4, "Date coverage of sales fact", "stat",
          f"SELECT TO_CHAR(min_date, 'YYYY-MM') || ' to ' || TO_CHAR(max_date, 'YYYY-MM') AS coverage FROM ops.storage_snapshot WHERE batch_id = {LATEST} AND table_name='dwh.fact_sales'",
          18, 0, 6, 5),
    panel(5, "Storage breakdown: staging rows by source domain", "piechart",
          f"SELECT source_domain, row_count FROM ops.storage_snapshot WHERE batch_id = {LATEST} AND layer='staging' AND source_domain <> 'rejected'",
          0, 5, 12, 10, options={"pieType": "donut", "displayLabels": ["name", "percent"], "reduceOptions": {"values": True}}),
    panel(6, "Size (MB) per table", "barchart",
          f"SELECT table_name AS file, size_mb FROM ops.storage_snapshot WHERE batch_id = {LATEST} ORDER BY size_mb DESC",
          12, 5, 12, 10, options=BAR_H, field={"unit": "decmbytes"}),
    panel(7, "Row growth per refresh", "barchart",
          "SELECT batch_id AS file, SUM(row_count) FILTER (WHERE layer='staging') AS staging_rows, "
          "SUM(row_count) FILTER (WHERE table_name LIKE 'dwh.fact%') AS fact_rows FROM ops.storage_snapshot GROUP BY batch_id ORDER BY MIN(taken_at)",
          0, 15, 12, 9, options={"orientation": "vertical", "xField": "file"}),
    panel(8, "Date coverage check (distinct months vs expected)", "table",
          f"SELECT table_name, min_date::text AS min_date, max_date::text AS max_date, distinct_months, expected_months, "
          f"CASE WHEN distinct_months = expected_months THEN 'complete' ELSE 'gaps' END AS status "
          f"FROM ops.storage_snapshot WHERE batch_id = {LATEST} AND min_date IS NOT NULL ORDER BY table_name",
          12, 15, 12, 9),
])

query = dashboard("de-query", "4. Query Performance", [
    panel(1, "Queries executed today", "stat",
          "SELECT COUNT(*) FROM ops.query_log WHERE executed_at::date = CURRENT_DATE", 0, 0, 6, 5),
    panel(2, "Query error rate (%)", "stat",
          "SELECT ROUND(100.0 * SUM(CASE WHEN success THEN 0 ELSE 1 END) / COUNT(*), 2) FROM ops.query_log",
          6, 0, 6, 5, field={"unit": "percent"}),
    panel(3, "Avg optimized query time (ms)", "stat",
          f"SELECT ROUND(AVG(duration_ms), 1) FROM ops.query_log WHERE variant='optimized' AND batch_id = {LATEST}",
          12, 0, 6, 5, field={"unit": "ms"}),
    panel(4, "Avg base (star-join) query time (ms)", "stat",
          f"SELECT ROUND(AVG(duration_ms), 1) FROM ops.query_log WHERE variant='base' AND batch_id = {LATEST}",
          18, 0, 6, 5, field={"unit": "ms"}),
    panel(5, "Average execution time (ms) per dashboard widget - latest refresh", "barchart",
          f"SELECT widget AS file, ROUND(AVG(duration_ms) FILTER (WHERE variant='base'), 1) AS base, "
          f"ROUND(AVG(duration_ms) FILTER (WHERE variant='optimized'), 1) AS optimized "
          f"FROM ops.query_log WHERE batch_id = {LATEST} GROUP BY widget ORDER BY widget",
          0, 5, 24, 10, options={"orientation": "vertical", "xField": "file", "showValue": "always"}, field={"unit": "ms"}),
    panel(6, "Active queries per refresh", "barchart",
          "SELECT batch_id AS file, COUNT(*) FILTER (WHERE caller='benchmark') AS benchmark, "
          "COUNT(*) FILTER (WHERE caller='dashboard_refresh') AS dashboard_refresh FROM ops.query_log GROUP BY batch_id ORDER BY MIN(executed_at)",
          0, 15, 12, 9, options={"orientation": "vertical", "xField": "file", "stacking": "normal"}),
    panel(7, "Query time trend across refreshes (ms)", "barchart",
          "SELECT batch_id AS file, ROUND(AVG(duration_ms) FILTER (WHERE variant='base'), 1) AS base, "
          "ROUND(AVG(duration_ms) FILTER (WHERE variant='optimized'), 1) AS optimized FROM ops.query_log GROUP BY batch_id ORDER BY MIN(executed_at)",
          12, 15, 12, 9, options={"orientation": "vertical", "xField": "file"}, field={"unit": "ms"}),
])

if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for name, d in [("01_batch_ingestion", batch), ("02_streaming_ingestion", stream),
                    ("03_storage", storage), ("04_query_performance", query)]:
        (OUT / f"{name}.json").write_text(json.dumps(d, indent=2))
        print("wrote", name)
