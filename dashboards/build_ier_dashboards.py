"""Builds the 4 Grafana BI dashboards for the IER (Inventory, Expiry & Replenishment) data mart.

    python dashboards/build_ier_dashboards.py   ->  dashboards/grafana/json_ier/*.json

Same design rules and palette as the SDI dashboards (helpers are imported from build_bi_dashboards):
  * every dashboard starts from a decision and shows freshness (last refresh, latest batch, data through)
  * one colour per stock status everywhere:
        Stockout #dc3c3d, Critical #f18a59, Below safety stock #fbb315, Healthy #0aac23, Overstock #9887ef
  * expiry buckets use one ordered warm scale (Expired darkest -> 61-90 days lightest)
  * every widget reads the IER query layer (materialized views refreshed by the pipeline / daily DAG)
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from build_bi_dashboards import (CRIT, DS, GOOD, GRAY, MAG, SERIOUS, WARN, COLD, LAST_RUN, _pid, bars,  # noqa: E402
                                 by_name, color_override, fixed, gauge_cell, lines, stat, table, thresholds, var)

OUT = Path(__file__).parent / "grafana" / "json_ier"

STATUS_COLORS = [("Stockout", CRIT), ("Critical", SERIOUS), ("Below safety stock", WARN), ("Healthy", GOOD),
                 ("Overstock", COLD)]
BUCKET_COLORS = [("Expired", "#8f1d1e"), ("0-30 days", CRIT), ("31-60 days", SERIOUS), ("61-90 days", WARN)]

SPD = "dwh.mv_ier_stock_position_daily"
ER = "dwh.mv_ier_expiry_risk"
FEFO = "dwh.mv_ier_fefo_daily"
REP = "dwh.mv_ier_replenishment_monthly"
WH = "warehouse_name IN ($warehouse)"
LATEST_SPD = f"snapshot_date = (SELECT MAX(snapshot_date) FROM {SPD})"
LATEST_ER = f"snapshot_date = (SELECT MAX(snapshot_date) FROM {ER})"
LAST30 = f"snapshot_date > (SELECT MAX(snapshot_date) FROM {FEFO}) - 30"

V_WAREHOUSE = var("warehouse", "Warehouse",
                  "SELECT DISTINCT warehouse_name FROM dwh.dim_warehouse WHERE warehouse_name IS NOT NULL ORDER BY 1")


def status_overrides():
    return [color_override(n, c) for n, c in STATUS_COLORS]


def bucket_overrides():
    return [color_override(n, c) for n, c in BUCKET_COLORS]


def usd(name, decimals=0):
    return by_name(name, [{"id": "unit", "value": "currencyUSD"}, {"id": "decimals", "value": decimals}])


def pct(name):
    return by_name(name, [{"id": "unit", "value": "percent"}])


def dashboard(uid, title, description, panels, variables):
    return {"uid": uid, "title": title, "description": description, "schemaVersion": 39, "version": 1,
            "editable": True, "graphTooltip": 1, "refresh": "30s",
            "time": {"from": "2023-01-01T00:00:00.000Z", "to": "now"},
            "timepicker": {"refresh_intervals": ["10s", "30s", "1m", "5m"]},
            "tags": ["pharma", "ier-bi", "milestone3"],
            "links": [{"title": "IER dashboards", "type": "dashboards", "tags": ["ier-bi"], "asDropdown": False,
                       "includeVars": True, "keepTime": True, "targetBlank": False, "icon": "external link"}],
            "templating": {"list": variables}, "panels": panels}


def freshness(y=0):
    return [
        stat("Last successful refresh (PKT)",
             f"SELECT TO_CHAR({LAST_RUN} AT TIME ZONE 'Asia/Karachi', 'DD Mon YYYY HH24:MI') AS \"refreshed\"",
             0, y, 6, 3, text_size=22,
             description="End time of the latest SUCCESS run in ops.pipeline_run. Dashboards auto-refresh every 30 s."),
        stat("Latest batch in the IER mart",
             "SELECT last_batch_id AS batch FROM ops.etl_watermark WHERE target_table = 'dwh.ier_mart'",
             6, y, 6, 3, text_size=22, description="R0_BASE = 2023-2025 history; R1/R2 = oversampled refreshes."),
        stat("Inventory snapshot through",
             f"SELECT TO_CHAR(MAX(snapshot_date), 'DD Mon YYYY') AS \"through\" FROM {SPD}",
             12, y, 6, 3, text_size=22, description="Latest WMS daily snapshot in fact_inventory_snapshot."),
        stat("Snapshot partitions (months)",
             "SELECT COUNT(*) AS partitions FROM pg_inherits WHERE inhparent = 'dwh.fact_inventory_snapshot'::regclass",
             18, y, 6, 3, text_size=22,
             description="fact_inventory_snapshot is range-partitioned by SnapshotDate, one partition per month. "
                         "A refresh that brings a new quarter adds 3 partitions."),
    ]


def status_count(status):
    return (f"SELECT COUNT(*) AS \"{status}\" FROM {SPD} WHERE {LATEST_SPD} AND {WH} AND stock_status = '{status}'")


# ============================================================== 1. Executive overview
_pid[0] = 100
exec_panels = freshness() + [
    stat("Stock on hand (cost value)", f"SELECT SUM(stock_value_usd) AS value FROM {SPD} WHERE {LATEST_SPD} AND {WH}",
         0, 3, 4, 5, unit="currencyUSD", decimals=0, color=MAG,
         description="Closing packs x unit manufacturing cost (SCD2 price valid on the snapshot day), latest day."),
    stat("Stockout / critical lines",
         f"SELECT COUNT(*) FILTER (WHERE stock_status IN ('Stockout', 'Critical')) AS lines FROM {SPD} WHERE {LATEST_SPD} AND {WH}",
         4, 3, 4, 5, steps=[(None, GOOD), (1, WARN), (10, CRIT)],
         description="Warehouse x medicine lines with zero stock or cover below half the safety-stock days."),
    stat("Below safety stock", status_count("Below safety stock"), 8, 3, 4, 5, steps=[(None, GOOD), (1, WARN), (15, SERIOUS)],
         description="Cover (on hand / 28-day avg daily demand) below the medicine's safety-stock days."),
    stat("Overstock value", f"SELECT SUM(stock_value_usd) AS value FROM {SPD} WHERE {LATEST_SPD} AND {WH} AND stock_status = 'Overstock'",
         12, 3, 4, 5, unit="currencyUSD", decimals=0, color=COLD,
         description="Capital tied up in lines whose cover is more than 4x the safety-stock days (or with no demand)."),
    stat("Value expiring in <= 90 days",
         f"SELECT COALESCE(SUM(value_at_risk_usd), 0) AS value FROM {ER} WHERE {LATEST_ER} AND {WH} "
         f"AND expiry_bucket IN ('Expired', '0-30 days', '31-60 days', '61-90 days')",
         16, 3, 4, 5, unit="currencyUSD", decimals=0, steps=[(None, GOOD), (1000, WARN), (25000, CRIT)],
         description="Financial at-risk value: stock that expires within 90 days (or already has) at cost."),
    stat("FEFO compliance (last 30 days)",
         f"SELECT ROUND(100.0 * SUM(compliant_lines) / NULLIF(SUM(pick_lines), 0), 2) AS fefo FROM {FEFO} WHERE {LAST30} AND {WH}",
         20, 3, 4, 5, unit="percent", decimals=2, steps=[(None, CRIT), (95, WARN), (98, GOOD)],
         description="Share of picked lots audited by the WMS as First-Expired-First-Out. Target >= 98 %."),
    lines("Stock on hand per day (cost value)",
          f"SELECT snapshot_date AS time, SUM(stock_value_usd) AS \"stock value\" FROM {SPD} "
          f"WHERE $__timeFilter(snapshot_date) AND {WH} GROUP BY 1 ORDER BY 1",
          0, 8, 12, 9, unit="currencyUSD",
          description="Inventory investment over time. Each refresh (R1, R2) extends the line by one quarter."),
    lines("Stock status mix per week (warehouse x medicine lines)",
          f"SELECT DATE_TRUNC('week', snapshot_date) AS time, stock_status AS metric, "
          f"COUNT(*)::numeric / COUNT(DISTINCT snapshot_date) AS value FROM {SPD} "
          f"WHERE $__timeFilter(snapshot_date) AND {WH} GROUP BY 1, 2 ORDER BY 1",
          12, 8, 12, 9, unit="short", draw="bars", overrides=status_overrides(),
          description="Average number of lines in each status per week. Green should dominate; red/orange are stockout risk, "
                      "purple is excess stock."),
    table("Where to act today: highest stockout risk",
          f"SELECT warehouse_name AS warehouse, generic_name AS medicine, "
          f"CASE WHEN cold_chain_flag = 'Y' THEN 'Yes ❄' ELSE 'No' END AS \"cold chain\", stock_status AS status, "
          f"on_hand AS \"on hand\", avg_daily_demand_28d AS \"packs / day\", days_of_cover AS \"days of cover\", "
          f"safety_stock_days AS \"safety stock days\", stockout_risk_pct AS \"stockout risk %\" "
          f"FROM {SPD} WHERE {LATEST_SPD} AND {WH} AND stock_status IN ('Stockout', 'Critical', 'Below safety stock') "
          f"ORDER BY stockout_risk_pct DESC, days_of_cover LIMIT 12",
          0, 17, 24, 9, overrides=[gauge_cell("stockout risk %", CRIT)],
          description="Lines to replenish first. Stockout risk % = 1 - days of cover / (safety stock + manufacturing lead time)."),
]
executive = dashboard("ier-exec", "IER 1 - Executive overview",
                      "Are the warehouses holding the right stock: no stockouts, no excess, no expiry waste?",
                      exec_panels, [V_WAREHOUSE])

# ============================================================== 2. Stockout vs overstock monitor
_pid[0] = 200
status_pivot = ", ".join(f"COUNT(*) FILTER (WHERE stock_status = '{s}') AS \"{s}\"" for s, _ in STATUS_COLORS)
monitor_panels = freshness() + [
    bars("Stock status by regional warehouse (latest day)",
         f"SELECT warehouse_name || ' (' || state || ')' AS warehouse, {status_pivot} FROM {SPD} "
         f"WHERE {LATEST_SPD} AND {WH} GROUP BY 1 ORDER BY 1",
         0, 3, 12, 10, "warehouse", stacking="normal", legend=True, overrides=status_overrides(), show_value="auto",
         description="Each bar = medicines stocked in that warehouse, coloured by where their cover sits against the "
                     "stockout and overstock thresholds."),
    bars("Average stockout risk % by warehouse (latest day)",
         f"SELECT warehouse_name AS warehouse, ROUND(AVG(stockout_risk_pct), 1) AS \"avg stockout risk %\" FROM {SPD} "
         f"WHERE {LATEST_SPD} AND {WH} GROUP BY 1 ORDER BY 2 DESC",
         12, 3, 12, 10, "warehouse", unit="percent", color=SERIOUS,
         description="Mean of the per-medicine stockout risk score. Higher = more medicines close to running out "
                     "before a new batch can be produced and delivered."),
    lines("Stockout risk % trend by warehouse (7-day average)",
          f"SELECT snapshot_date AS time, warehouse_name AS metric, "
          f"AVG(AVG(stockout_risk_pct)) OVER (PARTITION BY warehouse_name ORDER BY snapshot_date ROWS 6 PRECEDING) AS value "
          f"FROM {SPD} WHERE $__timeFilter(snapshot_date) AND {WH} GROUP BY snapshot_date, warehouse_name ORDER BY 1",
          0, 13, 12, 9, unit="percent",
          description="Real-time monitor: a rising line means demand is outpacing replenishment in that region."),
    bars("Capacity used vs overstock share (latest day)",
         f"SELECT warehouse_name AS warehouse, ROUND(100.0 * SUM(on_hand) / MAX(total_capacity_packs), 1) AS \"% capacity used\", "
         f"ROUND(100.0 * SUM(on_hand) FILTER (WHERE stock_status = 'Overstock') / MAX(total_capacity_packs), 1) AS \"% capacity in overstock\" "
         f"FROM {SPD} WHERE {LATEST_SPD} AND {WH} GROUP BY 1 ORDER BY 2 DESC",
         12, 13, 12, 9, "warehouse", unit="percent", legend=True,
         overrides=[color_override("% capacity used", MAG), color_override("% capacity in overstock", COLD)],
         description="How much of each warehouse's pallet capacity is filled, and how much of that is excess stock."),
    table("Days of cover vs thresholds, every medicine (latest day, sortable)",
          f"SELECT warehouse_name AS warehouse, generic_name AS medicine, disease_category AS category, stock_status AS status, "
          f"on_hand AS \"on hand\", avg_daily_demand_28d AS \"packs / day\", days_of_cover AS \"days of cover\", "
          f"safety_stock_days AS \"stockout below (days)\", 4 * safety_stock_days AS \"overstock above (days)\", "
          f"stockout_risk_pct AS \"stockout risk %\", stock_value_usd AS \"stock value\" "
          f"FROM {SPD} WHERE {LATEST_SPD} AND {WH} ORDER BY stockout_risk_pct DESC NULLS LAST, days_of_cover DESC",
          0, 22, 24, 11, overrides=[gauge_cell("stockout risk %", CRIT), usd("stock value")],
          description="Thresholds per medicine: below safety-stock days = stockout risk; above 4x safety-stock days = overstock."),
]
monitor = dashboard("ier-stock", "IER 2 - Regional stockout vs overstock monitor",
                    "Which warehouses and medicines are about to stock out, and where is excess stock tying up capital?",
                    monitor_panels, [V_WAREHOUSE])

# ============================================================== 3. Near-expiry risk matrix
_pid[0] = 300
bucket_pivot = ", ".join(f"SUM(value_at_risk_usd) FILTER (WHERE expiry_bucket = '{b}') AS \"{b}\"" for b, _ in BUCKET_COLORS)
NEAR = "expiry_bucket IN ('Expired', '0-30 days', '31-60 days', '61-90 days')"
expiry_panels = freshness() + [
    stat("Expiring within 30 days",
         f"SELECT COALESCE(SUM(value_at_risk_usd), 0) AS v FROM {ER} WHERE {LATEST_ER} AND {WH} AND expiry_bucket IN ('Expired', '0-30 days')",
         0, 3, 6, 4, unit="currencyUSD", decimals=0, color=CRIT, description="Includes stock already past expiry."),
    stat("Expiring in 31-60 days",
         f"SELECT COALESCE(SUM(value_at_risk_usd), 0) AS v FROM {ER} WHERE {LATEST_ER} AND {WH} AND expiry_bucket = '31-60 days'",
         6, 3, 6, 4, unit="currencyUSD", decimals=0, color=SERIOUS),
    stat("Expiring in 61-90 days",
         f"SELECT COALESCE(SUM(value_at_risk_usd), 0) AS v FROM {ER} WHERE {LATEST_ER} AND {WH} AND expiry_bucket = '61-90 days'",
         12, 3, 6, 4, unit="currencyUSD", decimals=0, color=WARN),
    stat("Packs below minimum remaining shelf life",
         f"SELECT COALESCE(SUM(below_min_shelf_life_packs), 0) AS packs FROM {ER} WHERE {LATEST_ER} AND {WH}",
         18, 3, 6, 4, unit="locale", steps=[(None, GOOD), (1, WARN), (5000, CRIT)],
         description="Packs a pharmacy or hospital would refuse: remaining shelf life under the medicine's minimum "
                     "(180-270 days)."),
    table("Near-expiry risk matrix: value at risk by warehouse and bucket (latest day)",
          f"SELECT warehouse_name AS warehouse, {bucket_pivot}, SUM(value_at_risk_usd) FILTER (WHERE {NEAR}) AS \"total <= 90 days\", "
          f"SUM(value_at_risk_usd) AS \"all stock\" FROM {ER} WHERE {LATEST_ER} AND {WH} GROUP BY 1 ORDER BY 6 DESC NULLS LAST, 7 DESC",
          0, 7, 24, 8,
          overrides=[usd(b) for b, _ in BUCKET_COLORS] + [usd("total <= 90 days"), usd("all stock")]
                    + [by_name(b, [{"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
                                   {"id": "color", "value": {"mode": "thresholds"}},
                                   {"id": "thresholds", "value": thresholds([(None, "transparent"), (0.01, c)])}])
                       for b, c in BUCKET_COLORS],
          description="Rows = regional warehouses, columns = 30/60/90-day expiry windows, cells = stock at cost. "
                      "Act on the darkest cells first (transfer, discount, return to supplier)."),
    lines("Value expiring within 90 days, over time",
          f"SELECT snapshot_date AS time, expiry_bucket AS metric, SUM(value_at_risk_usd) AS value FROM {ER} "
          f"WHERE $__timeFilter(snapshot_date) AND {WH} AND {NEAR} GROUP BY 1, 2 ORDER BY 1",
          0, 15, 12, 9, unit="currencyUSD", draw="bars", overrides=bucket_overrides(),
          description="Spikes show lots that were not sold or moved before their last 90 days."),
    bars("Remaining shelf life profile of all stock (latest day)",
         f"SELECT expiry_bucket AS bucket, SUM(qty_packs) AS packs FROM {ER} WHERE {LATEST_ER} AND {WH} GROUP BY 1 "
         f"ORDER BY MIN(min_days_to_expiry)",
         12, 15, 12, 9, "bucket", unit="short", color=MAG,
         description="Most stock should sit in 180+ days; mass moving left means slow sell-through."),
    table("Near-expiry lots to act on (latest day)",
          f"SELECT warehouse_name AS warehouse, generic_name AS medicine, "
          f"CASE WHEN cold_chain_flag = 'Y' THEN 'Yes ❄' ELSE 'No' END AS \"cold chain\", expiry_bucket AS bucket, "
          f"min_days_to_expiry AS \"days to expiry\", lots, qty_packs AS packs, value_at_risk_usd AS \"value at risk\" "
          f"FROM {ER} WHERE {LATEST_ER} AND {WH} AND expiry_bucket IN ('Expired', '0-30 days', '31-60 days', '61-90 days', '91-180 days') "
          f"ORDER BY min_days_to_expiry, value_at_risk_usd DESC LIMIT 15",
          0, 24, 24, 9, overrides=[usd("value at risk"), gauge_cell("days to expiry", WARN, "short")],
          description="Lot groups closest to expiry, with the money involved."),
]
expiry = dashboard("ier-expiry", "IER 3 - Near-expiry risk matrix",
                   "How much stock expires in the next 30/60/90 days, where is it, and what is it worth?",
                   expiry_panels, [V_WAREHOUSE])

# ============================================================== 4. FEFO compliance & replenishment
_pid[0] = 400
fefo_panels = freshness() + [
    bars("FEFO compliance score per warehouse (last 30 days)",
         f"SELECT warehouse_name AS warehouse, ROUND(100.0 * SUM(compliant_lines) / NULLIF(SUM(pick_lines), 0), 2) AS \"FEFO %\" "
         f"FROM {FEFO} WHERE {LAST30} AND {WH} GROUP BY 1 ORDER BY 2",
         0, 3, 12, 9, "warehouse", unit="percent", color=MAG,
         overrides=[by_name("FEFO %", [{"id": "min", "value": 90}, {"id": "max", "value": 100},
                                      {"id": "color", "value": {"mode": "thresholds"}},
                                      {"id": "thresholds", "value": thresholds([(None, CRIT), (95, WARN), (98, GOOD)])}])],
         description="Picked lots that followed First-Expired-First-Out, per warehouse. Target 98 %; below 95 % is red."),
    lines("FEFO compliance % per month",
          f"SELECT DATE_TRUNC('month', snapshot_date) AS time, warehouse_name AS metric, "
          f"100.0 * SUM(compliant_lines) / NULLIF(SUM(pick_lines), 0) AS value FROM {FEFO} "
          f"WHERE $__timeFilter(snapshot_date) AND {WH} GROUP BY 1, 2 ORDER BY 1",
          12, 3, 12, 9, unit="percent", description="Trend per warehouse; each refresh adds three months."),
    table("FEFO scorecard (last 30 days)",
          f"SELECT warehouse_name AS warehouse, SUM(pick_lines) AS \"pick lines\", "
          f"ROUND(100.0 * SUM(compliant_lines) / NULLIF(SUM(pick_lines), 0), 2) AS \"FEFO % (lines)\", "
          f"ROUND(100.0 * SUM(compliant_packs) / NULLIF(SUM(picked_packs), 0), 2) AS \"FEFO % (packs)\", "
          f"SUM(skip_lot_lines) AS \"skip-lot picks\", ROUND(AVG(avg_picking_accuracy_pct), 2) AS \"picking accuracy %\", "
          f"ROUND(AVG(avg_dock_to_stock_hours), 1) AS \"dock-to-stock h\" FROM {FEFO} WHERE {LAST30} AND {WH} GROUP BY 1 ORDER BY 3",
          0, 12, 24, 7, overrides=[gauge_cell("FEFO % (lines)", MAG)],
          description="Skip-lot picks = our own check: a later-expiring lot was picked while an earlier one sat untouched."),
    bars("Replenishment OTIF % by plant",
         f"SELECT plant_name AS plant, ROUND(100.0 * SUM(otif_lines) / SUM(shipment_lines), 1) AS \"OTIF %\", "
         f"ROUND(100.0 * SUM(on_time_lines) / SUM(shipment_lines), 1) AS \"on time %\", "
         f"ROUND(100.0 * SUM(in_full_lines) / SUM(shipment_lines), 1) AS \"in full %\" "
         f"FROM {REP} WHERE $__timeFilter(month_start) AND {WH} GROUP BY 1 ORDER BY 2",
         0, 19, 12, 9, "plant", unit="percent", legend=True,
         overrides=[color_override("OTIF %", MAG), color_override("on time %", GRAY), color_override("in full %", GOOD)],
         description="Inbound shipments from manufacturing plants to the warehouses. Late inbound = higher stockout risk."),
    lines("Order-to-receipt cycle time (days) per month",
          f"SELECT month_start AS time, warehouse_name AS metric, "
          f"SUM(total_order_to_receipt_days)::numeric / NULLIF(SUM(lines_with_cycle), 0) AS value FROM {REP} "
          f"WHERE $__timeFilter(month_start) AND {WH} GROUP BY 1, 2 ORDER BY 1",
          12, 19, 12, 9, unit="d", draw="bars",
          description="Days from manufacturing order to receipt at the warehouse: the real replenishment lead time."),
    table("Production batches: yield, delay and lead time by plant",
          "SELECT p.plant_name AS plant, COUNT(*) AS batches, SUM(b.released_qty) AS \"released packs\", "
          "ROUND(AVG(b.yield_pct), 2) AS \"avg yield %\", ROUND(AVG(b.actual_lead_time_days), 1) AS \"order-to-release days\", "
          "ROUND(AVG(b.delay_days), 2) AS \"avg delay days\", SUM(b.deviation_flag) AS deviations, "
          "ROUND(SUM(b.total_cost_usd) / NULLIF(SUM(b.released_qty), 0), 4) AS \"cost / released pack\" "
          "FROM dwh.fact_batch_production b JOIN dwh.dim_plant p ON p.plant_sk = b.plant_sk "
          "JOIN dwh.dim_date d ON d.date_key = b.order_date_key WHERE $__timeFilter(d.full_date) GROUP BY 1 ORDER BY 5 DESC",
          0, 28, 24, 7, overrides=[usd("cost / released pack", 4)],
          description="Upstream side of replenishment: slow or low-yield plants explain later stockouts."),
]
fefo = dashboard("ier-fefo", "IER 4 - FEFO compliance & replenishment",
                 "Are warehouses issuing the earliest-expiring stock first, and is replenishment arriving on time?",
                 fefo_panels, [V_WAREHOUSE])

DASHBOARDS = [("01_ier_executive", executive), ("02_ier_stock_monitor", monitor),
              ("03_ier_expiry_matrix", expiry), ("04_ier_fefo_replenishment", fefo)]

if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for name, d in DASHBOARDS:
        (OUT / f"{name}.json").write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
        print("wrote", name, len(d["panels"]), "panels")
