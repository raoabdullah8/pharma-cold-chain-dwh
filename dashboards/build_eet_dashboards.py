"""Builds the 4 Grafana BI dashboards for the EET (End-to-End Traceability & Cold-Chain) data mart.

    python dashboards/build_eet_dashboards.py   ->  dashboards/grafana/json_eet/*.json

Same design rules and palette as the SDI / IER dashboards (helpers imported from build_bi_dashboards):
  * every dashboard starts from a decision and shows freshness (last refresh, latest batch, telemetry through)
  * heatmaps = warehouse zone (rows) x day or hour of day (columns); only cells with an excursion are coloured,
    on one ordered warm scale (amber -> orange -> red) so the eye goes to the worst cells first
  * cold-chain (2-8 C) is always violet, ambient (15-25 C) blue; the allowed range is drawn as reference lines
  * every widget reads the EET query layer (materialized views) or the small event / alert tables
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from build_bi_dashboards import (CRIT, DS, GOOD, GRAY, MAG, SERIOUS, WARN, COLD, LAST_RUN, _pid, bars,  # noqa: E402
                                 by_name, color_override, fixed, gauge_cell, lines, panel, stat, table, thresholds, var)

OUT = Path(__file__).parent / "grafana" / "json_eet"
ZED = "dwh.mv_eet_zone_exposure_daily"
CAR = "dwh.mv_eet_carrier_monthly"
BT = "dwh.mv_eet_batch_traceability"
WH = "warehouse_name IN ($warehouse)"
LATEST = f"(SELECT MAX(reading_date) FROM {ZED})"
AMBIENT = MAG

V_WAREHOUSE = var("warehouse", "Warehouse",
                  "SELECT DISTINCT warehouse_name FROM dwh.dim_warehouse WHERE warehouse_name IS NOT NULL ORDER BY 1")
V_CARRIER = var("carrier", "Carrier",
                "SELECT DISTINCT carrier_name FROM dwh.dim_carrier WHERE carrier_sk <> -1 ORDER BY 1")
V_MEDICINE = var("medicine", "Medicine",
                 f"SELECT DISTINCT generic_name FROM {BT} WHERE generic_name IS NOT NULL ORDER BY 1")


def usd(name, decimals=0):
    return by_name(name, [{"id": "unit", "value": "currencyUSD"}, {"id": "decimals", "value": decimals}])


def heat_cells(names, steps):
    """Colour only cells with a value, on an ordered warm scale."""
    return [by_name(n, [{"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
                        {"id": "color", "value": {"mode": "thresholds"}},
                        {"id": "thresholds", "value": thresholds(steps)},
                        {"id": "custom.width", "value": 52}]) for n in names]


def dashboard(uid, title, description, panels, variables):
    return {"uid": uid, "title": title, "description": description, "schemaVersion": 39, "version": 1,
            "editable": True, "graphTooltip": 1, "refresh": "30s",
            "time": {"from": "2023-01-01T00:00:00.000Z", "to": "now"},
            "timepicker": {"refresh_intervals": ["10s", "30s", "1m", "5m"]},
            "tags": ["pharma", "eet-bi", "milestone4"],
            "links": [{"title": "EET dashboards", "type": "dashboards", "tags": ["eet-bi"], "asDropdown": False,
                       "includeVars": True, "keepTime": True, "targetBlank": False, "icon": "external link"}],
            "templating": {"list": variables}, "panels": panels}


def freshness(y=0):
    return [
        stat("Last successful refresh (PKT)",
             f"SELECT TO_CHAR({LAST_RUN} AT TIME ZONE 'Asia/Karachi', 'DD Mon YYYY HH24:MI') AS \"refreshed\"",
             0, y, 6, 3, text_size=22, description="End time of the latest SUCCESS run in ops.pipeline_run."),
        stat("Latest batch in the EET mart",
             "SELECT last_batch_id AS batch FROM ops.etl_watermark WHERE target_table = 'dwh.eet_mart'",
             6, y, 6, 3, text_size=22, description="R0_BASE = 2023-2025 history; R1/R2 = oversampled refreshes."),
        stat("Telemetry through (UTC)",
             "SELECT TO_CHAR(MAX(event_ts_utc) AT TIME ZONE 'UTC', 'DD Mon YYYY HH24:MI') AS \"through\" FROM dwh.fact_telemetry_reading",
             12, y, 6, 3, text_size=22, description="Latest sensor reading in fact_telemetry_reading."),
        stat("Telemetry partitions (months)",
             "SELECT COUNT(*) AS partitions FROM pg_inherits WHERE inhparent = 'dwh.fact_telemetry_reading'::regclass",
             18, y, 6, 3, text_size=22,
             description="fact_telemetry_reading is range-partitioned by event date, one partition per month."),
    ]


# ============================================================== 1. Executive / compliance overview
_pid[0] = 500
exec_panels = freshness() + [
    stat("Readings in range (last 30 days)",
         f"SELECT ROUND(100.0 * (1 - SUM(excursion_readings)::numeric / NULLIF(SUM(readings), 0)), 2) AS pct FROM {ZED} "
         f"WHERE reading_date > {LATEST} - 30",
         0, 3, 4, 5, unit="percent", decimals=2, steps=[(None, CRIT), (99, WARN), (99.8, GOOD)],
         description="Share of all sensor readings (zones + transit) inside the allowed range of the goods monitored."),
    stat("Excursion events (last 30 days)",
         "SELECT COUNT(*) AS events FROM dwh.fact_excursion_event WHERE start_ts_utc > "
         "(SELECT MAX(event_ts_utc) FROM dwh.fact_telemetry_reading) - INTERVAL '30 days'",
         4, 3, 4, 5, steps=[(None, GOOD), (1, WARN), (10, CRIT)],
         description="Continuous out-of-range periods (consecutive out-of-range readings of one logger = one event)."),
    stat("Excursion hours (last 30 days)",
         f"SELECT ROUND(SUM(excursion_minutes) / 60.0, 0) AS hours FROM {ZED} WHERE reading_date > {LATEST} - 30",
         8, 3, 4, 5, unit="h", steps=[(None, GOOD), (1, WARN), (48, CRIT)],
         description="Out-of-range readings x the logger's reading interval (zone loggers 3 h, transit loggers 30 min)."),
    stat("Open excursion alerts", "SELECT COUNT(*) AS alerts FROM ops.eet_alert WHERE status = 'Open'",
         12, 3, 4, 5, steps=[(None, GOOD), (1, WARN), (25, CRIT)],
         description="Raised by the load and by the 2-minute micro-batch DAG for every excursion detected after the base load."),
    stat("Batches needing QA review", f"SELECT COUNT(DISTINCT production_batch_id) AS batches FROM {BT} "
         f"WHERE trace_status LIKE 'Review%'", 16, 3, 4, 5, color=SERIOUS,
         description="Batches that sat in a warehouse zone on a day it had an excursion, or had an excursion in transit."),
    stat("Carrier OTIF (latest quarter)",
         f"SELECT ROUND(100.0 * SUM(otif) / SUM(shipments), 1) AS otif FROM {CAR} "
         f"WHERE month_start > (SELECT MAX(month_start) FROM {CAR}) - INTERVAL '3 months'",
         20, 3, 4, 5, unit="percent", decimals=1, steps=[(None, CRIT), (85, WARN), (95, GOOD)],
         description="Shipments delivered on time and in full."),
    lines("Excursion hours per week: cold-chain (2-8 C) vs ambient (15-25 C) zones",
          f"SELECT DATE_TRUNC('week', reading_date) AS time, CASE WHEN storage_condition = '2-8 C' THEN 'Cold chain 2-8 C' "
          f"ELSE 'Ambient 15-25 C' END AS metric, SUM(excursion_minutes) / 60.0 AS value FROM {ZED} "
          f"WHERE $__timeFilter(reading_date) AND location_type = 'Warehouse zone' AND {WH} GROUP BY 1, 2 ORDER BY 1",
          0, 8, 14, 9, unit="h", draw="bars",
          overrides=[color_override("Cold chain 2-8 C", COLD), color_override("Ambient 15-25 C", AMBIENT)],
          description="About 60 % of excursion events are in cold-chain zones; transit loggers stayed in range."),
    bars("Trace status of every production batch",
         f"SELECT trace_status AS status, COUNT(DISTINCT production_batch_id) AS batches FROM {BT} GROUP BY 1 ORDER BY 2 DESC",
         14, 8, 10, 9, "status", unit="short", color=MAG,
         overrides=[], description="Compliant = full telemetry, no exposure. Review = exposed to an excursion. "
                                   "Gap = shipment without transit telemetry."),
    table("Latest excursion alerts",
          "SELECT TO_CHAR(start_ts_utc AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI') AS \"start (UTC)\", location, "
          "storage_condition AS range, duration_minutes AS \"minutes\", peak_temp_c AS \"peak C\", severity, status, raised_by AS \"detected in\" "
          "FROM ops.eet_alert ORDER BY start_ts_utc DESC LIMIT 12",
          0, 17, 24, 9,
          overrides=[by_name("severity", [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                          {"id": "mappings", "value": [{"type": "value", "options": {
                                              "Critical": {"color": CRIT}, "Major": {"color": SERIOUS}, "Minor": {"color": WARN}}}]}])],
          description="Newest first. 'Open' = detected by a refresh or by the 2-minute stream; 'Historical' = base load."),
]
executive = dashboard("eet-exec", "EET 1 - Cold-chain compliance overview",
                      "Is every batch kept within its temperature range from plant to warehouse, and where must QA act?",
                      exec_panels, [V_WAREHOUSE])

# ============================================================== 2. Live excursion heatmaps
_pid[0] = 600
days = ", ".join(f"SUM(excursion_minutes) FILTER (WHERE reading_date = {LATEST} - {13 - i}) AS \"D-{13 - i}\"" for i in range(14))
day_cols = [f"D-{13 - i}" for i in range(14)]
hours = ", ".join(f"SUM(h.excursion_minutes) FILTER (WHERE h.hour_of_day = {i}) AS \"{i:02d}h\"" for i in range(0, 24, 3))
hour_cols = [f"{i:02d}h" for i in range(0, 24, 3)]
heat_panels = freshness() + [
    table("Temperature excursion heatmap: warehouse zone x day (last 14 days, excursion minutes)",
          f"SELECT location AS zone, storage_condition AS range, {days}, SUM(excursion_minutes) FILTER (WHERE reading_date > {LATEST} - 14) AS total "
          f"FROM {ZED} WHERE location_type = 'Warehouse zone' AND {WH} GROUP BY 1, 2 ORDER BY total DESC NULLS LAST, 1",
          0, 3, 24, 11, overrides=heat_cells(day_cols + ["total"], [(None, "transparent"), (1, WARN), (181, SERIOUS), (361, CRIT)]),
          description="Rows = monitored zones, columns = the last 14 days (D-0 = latest day). A cell is coloured only if "
                      "the zone had readings outside its allowed range that day: amber = 1 reading (3 h), orange = 2, red = 3+."),
    table("When do excursions happen? zone x time of day (all data in the selected period, excursion minutes)",
          f"SELECT d.storage_zone_id AS zone, d.storage_condition AS range, {hours}, SUM(h.excursion_minutes) AS total "
          f"FROM dwh.fact_thermal_exposure_hourly h JOIN dwh.dim_device d ON d.device_sk = h.device_sk "
          f"LEFT JOIN dwh.dim_warehouse w ON w.warehouse_sk = h.warehouse_sk "
          f"WHERE d.location_type = 'Warehouse zone' AND $__timeFilter(h.hour_utc) AND w.warehouse_name IN ($warehouse) "
          f"GROUP BY 1, 2 HAVING SUM(h.excursion_minutes) > 0 ORDER BY total DESC",
          0, 14, 12, 10, overrides=heat_cells(hour_cols + ["total"], [(None, "transparent"), (1, WARN), (1440, SERIOUS), (2880, CRIT)]),
          description="Zone loggers read every 3 hours (UTC). A pattern by time of day points to a cause such as door "
                      "openings at shift changes or defrost cycles."),
    table("In transit: exposure by carrier and transport mode",
          "SELECT carrier_name AS carrier, transport_mode AS mode, SUM(readings) AS readings, SUM(excursion_minutes) AS \"excursion min\", "
          "MIN(min_temp_c) AS \"min C\", MAX(max_temp_c) AS \"max C\", ROUND(AVG(mkt_c), 2) AS \"avg daily MKT C\", "
          "SUM(door_opens) AS \"door opens\", SUM(late_readings) AS \"late readings\" "
          f"FROM {ZED} WHERE location_type = 'In transit' AND $__timeFilter(reading_date) GROUP BY 1, 2 ORDER BY 4 DESC, 1",
          12, 14, 12, 10, overrides=heat_cells(["excursion min"], [(None, "transparent"), (1, CRIT)])
          + [by_name("excursion min", [{"id": "custom.width", "value": 110}])],
          description="Transit loggers read every 30 minutes. MKT = Mean Kinetic Temperature, the single temperature "
                      "that produces the same thermal stress as the fluctuating readings."),
    lines("Live temperature, cold-chain zones (2-8 C): daily max vs the 2-8 C range",
          f"SELECT reading_date AS time, location AS metric, max_temp_c AS value FROM {ZED} "
          f"WHERE location_type = 'Warehouse zone' AND storage_condition = '2-8 C' AND {WH} "
          f"AND $__timeFilter(reading_date) ORDER BY 1",
          0, 24, 12, 9, unit="celsius",
          overrides=[], description="Daily maximum per cold-chain zone (dashboard time range, default last 12 months); "
                                    "the red dashed line is the 8 C limit, anything above it is an excursion."),
    lines("Humidity, all zones: daily average vs 65-75 % limit",
          f"SELECT reading_date AS time, location AS metric, avg_humidity_pct AS value FROM {ZED} "
          f"WHERE location_type = 'Warehouse zone' AND {WH} AND $__timeFilter(reading_date) ORDER BY 1",
          12, 24, 12, 9, unit="percent",
          description="Average relative humidity per zone (dashboard time range). Humidity excursions are counted separately."),
]
# allowed-range reference lines on the temperature chart
heat_panels[-2]["fieldConfig"]["defaults"]["custom"]["thresholdsStyle"] = {"mode": "dashed"}
heat_panels[-2]["fieldConfig"]["defaults"]["thresholds"] = thresholds([(None, "transparent"), (2, GRAY), (8, CRIT)])
heat_panels[-2]["fieldConfig"]["defaults"]["color"] = {"mode": "palette-classic"}
heat_panels[-1]["fieldConfig"]["defaults"]["color"] = {"mode": "palette-classic"}
HEAT_TIME = {"from": "now-1y", "to": "now"}
heatmaps = dashboard("eet-heat", "EET 2 - Live temperature & humidity excursion heatmaps",
                     "Where and when do warehouse zones and in-transit loads leave their allowed range?",
                     heat_panels, [V_WAREHOUSE])
heatmaps["time"] = HEAT_TIME

# ============================================================== 3. Carrier OTIF & freight
_pid[0] = 700
CF = "carrier_name IN ($carrier)"
carrier_panels = freshness() + [
    bars("OTIF %, on-time % and in-full % by carrier",
         f"SELECT carrier_name || ' (' || transport_mode || ')' AS carrier, ROUND(100.0 * SUM(otif) / SUM(shipments), 1) AS \"OTIF %\", "
         f"ROUND(100.0 * SUM(on_time) / SUM(shipments), 1) AS \"on time %\", ROUND(100.0 * SUM(in_full) / SUM(shipments), 1) AS \"in full %\" "
         f"FROM {CAR} WHERE $__timeFilter(month_start) AND {CF} GROUP BY 1 ORDER BY 2",
         0, 3, 12, 10, "carrier", unit="percent", legend=True,
         overrides=[color_override("OTIF %", MAG), color_override("on time %", GRAY), color_override("in full %", GOOD)],
         description="OTIF = delivered on the promised date AND with the full quantity."),
    bars("Freight cost efficiency: freight as % of shipment value",
         f"SELECT carrier_name || ' (' || transport_mode || ')' AS carrier, "
         f"ROUND(100.0 * SUM(freight_cost_usd) / NULLIF(SUM(shipment_value_usd), 0), 1) AS \"freight % of value\" "
         f"FROM {CAR} WHERE $__timeFilter(month_start) AND {CF} GROUP BY 1 ORDER BY 2 DESC",
         12, 3, 12, 10, "carrier", unit="percent", color=SERIOUS,
         description="Freight cost divided by the value (at cost) of the goods shipped. Air is the most reliable but "
                     "costs several times more than road; USD per pack and per mile are in the scorecard below."),
    lines("OTIF % per quarter by carrier",
          f"SELECT DATE_TRUNC('quarter', month_start) AS time, carrier_name AS metric, 100.0 * SUM(otif) / SUM(shipments) AS value "
          f"FROM {CAR} WHERE $__timeFilter(month_start) AND {CF} GROUP BY 1, 2 ORDER BY 1",
          0, 13, 12, 9, unit="percent", description="Each refresh adds a quarter."),
    lines("Freight spend per month by transport mode",
          f"SELECT month_start AS time, transport_mode AS metric, SUM(freight_cost_usd) AS value FROM {CAR} "
          f"WHERE $__timeFilter(month_start) AND {CF} GROUP BY 1, 2 ORDER BY 1",
          12, 13, 12, 9, unit="currencyUSD", draw="bars"),
    table("Carrier scorecard (selected period)",
          f"SELECT carrier_name AS carrier, transport_mode AS mode, SUM(shipments) AS shipments, "
          f"ROUND(100.0 * SUM(otif) / SUM(shipments), 1) AS \"OTIF %\", ROUND(SUM(delay_days)::numeric / SUM(shipments), 2) AS \"avg delay d\", "
          f"ROUND(SUM(transit_hours)::numeric / SUM(shipments), 1) AS \"avg transit h\", SUM(damaged_packs) AS \"damaged packs\", "
          f"SUM(short_packs) AS \"short packs\", SUM(freight_cost_usd) AS \"freight\", "
          f"ROUND(SUM(freight_cost_usd) / NULLIF(SUM(shipped_packs), 0), 3) AS \"USD / pack\", "
          f"ROUND(SUM(freight_cost_usd) / NULLIF(SUM(distance_miles), 0), 3) AS \"USD / mile\", "
          f"ROUND(100.0 * SUM(shipments_with_telemetry) / SUM(shipments), 1) AS \"telemetry coverage %\", "
          f"SUM(shipments_with_excursion) AS \"excursion shipments\" "
          f"FROM {CAR} WHERE $__timeFilter(month_start) AND {CF} GROUP BY 1, 2 ORDER BY 4 DESC",
          0, 22, 24, 8, overrides=[gauge_cell("OTIF %", MAG), usd("freight")],
          description="Sortable. Telemetry coverage = share of shipments that carried a working logger."),
]
carriers = dashboard("eet-carrier", "EET 3 - Carrier OTIF & freight cost efficiency",
                     "Which carriers deliver on time and in full, at what freight cost, and with full cold-chain telemetry?",
                     carrier_panels, [V_CARRIER])

# ============================================================== 4. Batch traceability
_pid[0] = 800
MF = "generic_name IN ($medicine)"
trace_panels = freshness() + [
    stat("Batches traced", f"SELECT COUNT(DISTINCT production_batch_id) AS batches FROM {BT} WHERE {MF}", 0, 3, 6, 4, color=MAG),
    stat("Compliant end to end", f"SELECT ROUND(100.0 * COUNT(DISTINCT production_batch_id) FILTER (WHERE trace_status = 'Compliant') "
         f"/ NULLIF(COUNT(DISTINCT production_batch_id), 0), 1) AS pct FROM {BT} WHERE {MF}", 6, 3, 6, 4, unit="percent",
         steps=[(None, CRIT), (80, WARN), (95, GOOD)]),
    stat("Need QA review", f"SELECT COUNT(DISTINCT production_batch_id) AS batches FROM {BT} WHERE {MF} AND trace_status LIKE 'Review%'",
         12, 3, 6, 4, color=SERIOUS),
    stat("Telemetry gaps", f"SELECT COUNT(DISTINCT production_batch_id) AS batches FROM {BT} WHERE {MF} AND trace_status LIKE 'Gap%'",
         18, 3, 6, 4, color=WARN),
    table("Batch journey: plant -> shipment -> carrier -> warehouse -> storage zones (sortable, filter by medicine)",
          f"SELECT production_batch_id AS batch, generic_name AS medicine, CASE WHEN cold_chain_flag = 'Y' THEN 'Yes ❄' ELSE 'No' END AS \"cold chain\", "
          f"plant_name AS plant, TO_CHAR(batch_release_date, 'YYYY-MM-DD') AS released, TO_CHAR(expiry_date, 'YYYY-MM-DD') AS expiry, "
          f"shipment_id AS shipment, carrier_name AS carrier, transport_mode AS mode, warehouse_name AS warehouse, "
          f"TO_CHAR(dispatch_date, 'YYYY-MM-DD') AS dispatched, TO_CHAR(delivery_date, 'YYYY-MM-DD') AS delivered, "
          f"transit_status AS transit, transit_max_temp_c AS \"transit max C\", transit_mkt_c AS \"transit MKT C\", "
          f"days_in_storage AS \"days stored\", days_in_excursion_zone AS \"days in excursion zone\", "
          f"storage_max_temp_c AS \"storage max C\", on_hand_latest AS \"on hand now\", trace_status AS status "
          f"FROM {BT} WHERE {MF} ORDER BY CASE WHEN trace_status LIKE 'Review%' THEN 0 WHEN trace_status LIKE 'Gap%' THEN 1 ELSE 2 END, "
          f"days_in_excursion_zone DESC NULLS LAST, dispatch_date DESC LIMIT 200",
          0, 7, 24, 12,
          overrides=[by_name("status", [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                        {"id": "mappings", "value": [{"type": "value", "options": {
                                            "Compliant": {"color": GOOD}, "Review: excursion exposure": {"color": SERIOUS},
                                            "Gap: no transit telemetry": {"color": WARN}}}]}])],
          description="One row per batch x shipment x receiving warehouse: the full chain of custody a recall or QA "
                      "release decision needs. Batches to review first are at the top."),
    bars("Batches needing review by medicine",
         f"SELECT generic_name AS medicine, COUNT(DISTINCT production_batch_id) AS batches FROM {BT} "
         f"WHERE trace_status LIKE 'Review%' AND {MF} GROUP BY 1 ORDER BY 2 DESC LIMIT 12",
         0, 19, 12, 9, "medicine", unit="short", color=SERIOUS),
    bars("Exposure while stored, by receiving warehouse (batch-days in an excursion zone)",
         f"SELECT warehouse_name AS warehouse, SUM(days_in_excursion_zone) AS \"batch-days exposed\", "
         f"COUNT(DISTINCT production_batch_id) FILTER (WHERE days_in_excursion_zone > 0) AS \"batches exposed\" "
         f"FROM {BT} WHERE {MF} GROUP BY 1 ORDER BY 2 DESC",
         12, 19, 12, 9, "warehouse", legend=True,
         overrides=[color_override("batch-days exposed", SERIOUS), color_override("batches exposed", MAG)],
         description="Only zones with a logger are monitored (14 of the 84 storage zones in the WMS); exposure in "
                     "unmonitored zones is unknown, which is itself a compliance gap."),
]
trace = dashboard("eet-trace", "EET 4 - End-to-end batch traceability",
                  "For any batch: where was it made, how did it travel, where was it stored, and was it ever out of range?",
                  trace_panels, [V_MEDICINE])

DASHBOARDS = [("01_eet_compliance", executive), ("02_eet_heatmaps", heatmaps),
              ("03_eet_carrier_otif", carriers), ("04_eet_traceability", trace)]

if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for name, d in DASHBOARDS:
        (OUT / f"{name}.json").write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
        print("wrote", name, len(d["panels"]), "panels")
