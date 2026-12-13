"""Builds the Milestone 5 (All-Integrated / Enterprise Fact Constellation) Grafana dashboards.

    python dashboards/build_ai_dashboards.py   ->  dashboards/grafana/json_ai/*.json

  AI 1  360-Degree Inventory Intelligence   supply vs demand vs stock vs cold-chain risk in one view
  AI 2  Action Centre                        what to reorder, rebalance, release or move - and how much
  AI 3  Medicine 360 deep-dive               one medicine across production, shipments, stock, sales, hospitals
  DE 5  Pipeline Observability               health of every pipeline component: freshness, SLA, retries,
                                             task durations, ingestion throughput, simulator streams

Same palette and helpers as the SDI / IER / EET dashboards (imported from build_bi_dashboards).
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from build_bi_dashboards import (COLD, CRIT, GOOD, GRAY, LAST_RUN, MAG, SERIOUS, WARN, bars, by_name,  # noqa: E402
                                 color_override, lines, stat, table, thresholds, var)

OUT = Path(__file__).parent / "grafana" / "json_ai"
POS = "dwh.mv_ai_position_latest"
WF = "dwh.mv_ai_weekly_flow"
MB = "dwh.mv_ai_monthly_balance"
F360 = "dwh.fact_inventory_360_daily"
WH = "warehouse_name IN ($warehouse)"
CAT = "disease_category IN ($category)"
MED = "generic_name = '$medicine'"
# complete months only (the latest refresh can end mid-month)
FULL_M = f"month_start < (SELECT DATE_TRUNC('month', MAX(month_start) + INTERVAL '1 month') FROM {MB} WHERE hospital_forecast_packs > 0)"

V_WAREHOUSE = var("warehouse", "Warehouse", f"SELECT DISTINCT warehouse_name FROM {POS} ORDER BY 1")
V_CATEGORY = var("category", "Therapeutic category", f"SELECT DISTINCT disease_category FROM {POS} ORDER BY 1")
V_MEDICINE = var("medicine", "Medicine", f"SELECT DISTINCT generic_name FROM {POS} ORDER BY 1")

ACTION_COLORS = [("Reorder now", CRIT), ("QA review before release", SERIOUS), ("Move near-expiry stock", WARN),
                 ("Pause replenishment", GRAY), ("No action", GOOD)]


def usd(name, decimals=0):
    return by_name(name, [{"id": "unit", "value": "currencyUSD"}, {"id": "decimals", "value": decimals}])


def action_cells(name):
    mapping = {a: {"color": c, "index": i} for i, (a, c) in enumerate(ACTION_COLORS)}
    return by_name(name, [{"id": "mappings", "value": [{"type": "value", "options": mapping},
                                                      {"type": "regex", "options": {"pattern": "Rebalance.*",
                                                       "result": {"color": MAG, "index": 9}}}]},
                          {"id": "custom.cellOptions", "value": {"type": "color-text"}}])


def dashboard(uid, title, description, panels, variables, tags, time_from="2023-01-01T00:00:00.000Z"):
    return {"uid": uid, "title": title, "description": description, "schemaVersion": 39, "version": 1,
            "editable": True, "graphTooltip": 1, "refresh": "30s",
            "time": {"from": time_from, "to": "now"},
            "timepicker": {"refresh_intervals": ["10s", "30s", "1m", "5m"]},
            "tags": ["pharma", "milestone5"] + tags,
            "links": [{"title": "Milestone 5 dashboards", "type": "dashboards", "tags": ["milestone5"],
                       "asDropdown": False, "includeVars": True, "keepTime": True, "icon": "external link"}],
            "templating": {"list": variables}, "panels": panels}


def freshness(y=0):
    return [
        stat("Last successful refresh (PKT)",
             f"SELECT TO_CHAR({LAST_RUN} AT TIME ZONE 'Asia/Karachi', 'DD Mon YYYY HH24:MI') AS \"refreshed\"",
             0, y, 6, 3, text_size=22, description="End time of the latest SUCCESS run of the master workflow."),
        stat("Latest batch in the AI layer",
             "SELECT last_batch_id AS batch FROM ops.etl_watermark WHERE target_table = 'dwh.ai_mart'",
             6, y, 6, 3, text_size=22, description="R0_BASE = 2023-2025 history, R1_2026Q1, R2_2026Q2."),
        stat("Stock position as of", f"SELECT TO_CHAR(MAX(snapshot_date), 'DD Mon YYYY') AS d FROM {POS}",
             12, y, 6, 3, text_size=22, description="Latest warehouse snapshot day in the 360 fact."),
        stat("Marts integrated", "SELECT COUNT(*) || ' / 4' AS m FROM ops.etl_watermark WHERE target_table IN "
             "('dwh.sdi_mart','dwh.ier_mart','dwh.eet_mart','dwh.ai_mart') AND last_batch_id = "
             "(SELECT last_batch_id FROM ops.etl_watermark WHERE target_table = 'dwh.ai_mart')",
             18, y, 6, 3, text_size=22, color=GOOD,
             description="SDI, IER, EET and AI all on the same batch = one consistent enterprise view."),
    ]


# ---------------------------------------------------------------- AI 1: 360 inventory intelligence
def ai1():
    f = f"WHERE {WH} AND {CAT}"
    p = freshness(0)
    p += [
        stat("Stock on hand (USD)", f"SELECT SUM(stock_value_usd) FROM {POS} {f}", 0, 3, 4, 4, unit="currencyUSD",
             color=MAG, decimals=1, description="Value of all stock in the selected warehouses today."),
        stat("Demand last 28 d (packs)", f"SELECT SUM(sales_28d) FROM {POS} {f}", 4, 3, 4, 4, unit="short", color=MAG),
        stat("Inbound last 28 d (packs)", f"SELECT SUM(inbound_28d) FROM {POS} {f}", 8, 3, 4, 4, unit="short", color=MAG),
        stat("Lines at risk of stockout", f"SELECT COUNT(*) FROM {POS} {f} AND stock_status IN ('Stockout','Critical','Below safety stock')",
             12, 3, 4, 4, steps=[(None, GOOD), (1, WARN), (5, CRIT)],
             description="Warehouse x medicine lines in Stockout or below safety stock."),
        stat("Near-expiry value (<90 d)", f"SELECT SUM(near_expiry_90_value) FROM {POS} {f}", 16, 3, 4, 4,
             unit="currencyUSD", decimals=1, steps=[(None, GOOD), (1, WARN)]),
        stat("Packs held for QA review", f"SELECT SUM(qa_hold_packs) FROM {POS} {f}", 20, 3, 4, 4, unit="short",
             steps=[(None, GOOD), (1, SERIOUS)],
             description="Stock of batches whose traceability status is Review (EET mart) - not sellable yet."),
        lines("Weekly supply vs demand (packs) - does inbound keep up with sales?",
              f"SELECT week_start AS time, SUM(inbound_packs) AS \"Inbound\", SUM(demand_packs) AS \"Demand\" "
              f"FROM {WF} WHERE {WH} AND {CAT} AND $__timeFilter(week_start) GROUP BY 1 ORDER BY 1",
              0, 7, 12, 9, unit="short", overrides=[color_override("Inbound", GRAY), color_override("Demand", MAG)]),
        lines("Average stock on hand (USD, weekly)",
              f"SELECT week_start AS time, SUM(avg_stock_value_usd) AS \"Stock value\" FROM {WF} "
              f"WHERE {WH} AND {CAT} AND $__timeFilter(week_start) GROUP BY 1 ORDER BY 1",
              12, 7, 12, 9, unit="currencyUSD"),
        bars("Stock status mix by warehouse (lines)",
             f"SELECT warehouse_name, COUNT(*) FILTER (WHERE stock_status='Stockout') AS \"Stockout\", "
             f"COUNT(*) FILTER (WHERE stock_status IN ('Critical','Below safety stock')) AS \"Critical / below safety\", "
             f"COUNT(*) FILTER (WHERE stock_status='Healthy') AS \"Healthy\", "
             f"COUNT(*) FILTER (WHERE stock_status='Overstock') AS \"Overstock\" FROM {POS} {f} GROUP BY 1 ORDER BY 1",
             0, 16, 8, 9, "warehouse_name", stacking="normal", legend=True,
             overrides=[color_override("Stockout", CRIT), color_override("Critical / below safety", WARN),
                        color_override("Healthy", GOOD), color_override("Overstock", GRAY)]),
        bars("Cold-chain risk: pack-days of stock in zones with excursions (weekly, last 12 w)",
             f"SELECT TO_CHAR(week_start,'DD Mon') AS week, SUM(exposed_pack_days) AS \"Exposed pack-days\" FROM {WF} "
             f"WHERE {WH} AND {CAT} AND week_start > (SELECT MAX(week_start) - 84 FROM {WF}) GROUP BY week_start ORDER BY week_start",
             8, 16, 8, 9, "week", horizontal=False, color=COLD, show_value="never"),
        table("Days of cover by category and warehouse",
              f"SELECT disease_category AS \"Category\", warehouse_name AS \"Warehouse\", "
              f"ROUND(SUM(on_hand)/NULLIF(SUM(avg_daily_demand_28d),0),0) AS \"Days of cover\", "
              f"ROUND(AVG(target_cover_days),0) AS \"Target\" FROM {POS} {f} GROUP BY 1,2 ORDER BY 3",
              16, 16, 8, 9,
              overrides=[by_name("Days of cover", [{"id": "custom.cellOptions", "value": {"type": "color-background"}},
                                                    {"id": "color", "value": {"mode": "thresholds"}},
                                                    {"id": "thresholds", "value": thresholds([(None, CRIT), (14, WARN), (30, GOOD), (180, GRAY)])}])]),
    ]
    return dashboard("ai-360-inventory", "AI 1 - 360 Degree Inventory Intelligence",
                     "Supply, demand, stock and cold-chain risk in one view (drill-across of SDI, IER and EET marts).",
                     p, [V_WAREHOUSE, V_CATEGORY], ["ai-bi"])


# ---------------------------------------------------------------- AI 2: action centre
def ai2():
    f = f"WHERE {WH} AND {CAT}"
    p = freshness(0)
    p += [
        stat("Packs to reorder", f"SELECT SUM(action_qty) FROM {POS} {f} AND recommended_action='Reorder now'",
             0, 3, 6, 4, unit="short", color=CRIT),
        stat("Packs to rebalance between warehouses", f"SELECT COALESCE(SUM(action_qty),0) FROM {POS} {f} AND recommended_action LIKE 'Rebalance%'",
             6, 3, 6, 4, unit="short", color=MAG,
             description="Moving surplus from another warehouse is faster and cheaper than a new order."),
        stat("Packs awaiting QA release", f"SELECT COALESCE(SUM(action_qty),0) FROM {POS} {f} AND recommended_action='QA review before release'",
             12, 3, 6, 4, unit="short", color=SERIOUS),
        stat("Excess packs - pause replenishment", f"SELECT COALESCE(SUM(action_qty),0) FROM {POS} {f} AND recommended_action='Pause replenishment'",
             18, 3, 6, 4, unit="short", color=GRAY),
        bars("Recommended actions (lines)",
             f"SELECT recommended_action AS action, COUNT(*) AS \"Lines\" FROM {POS} {f} GROUP BY 1 ORDER BY MIN(priority)",
             0, 7, 8, 9, "action", overrides=[color_override(a, c) for a, c in ACTION_COLORS]),
        table("Action list - highest priority first",
              f"SELECT priority AS \"P\", warehouse_name AS \"Warehouse\", generic_name AS \"Medicine\", "
              f"stock_status AS \"Status\", ROUND(days_of_cover,0) AS \"Cover (d)\", target_cover_days AS \"Target (d)\", "
              f"recommended_action AS \"Action\", action_qty AS \"Qty (packs)\", donor_warehouse AS \"From\" "
              f"FROM {POS} {f} AND recommended_action <> 'No action' ORDER BY priority, action_qty DESC",
              8, 7, 16, 18, overrides=[action_cells("Action")]),
        table("Rebalancing opportunities",
              f"SELECT donor_warehouse AS \"From\", warehouse_name AS \"To\", generic_name AS \"Medicine\", "
              f"action_qty AS \"Packs\", donor_excess AS \"Donor surplus\" FROM {POS} {f} AND recommended_action LIKE 'Rebalance%' "
              f"ORDER BY 4 DESC", 0, 16, 8, 9),
    ]
    return dashboard("ai-action-centre", "AI 2 - Inventory Action Centre",
                     "Decision list: reorder, rebalance, release after QA, move near-expiry, or pause replenishment.",
                     p, [V_WAREHOUSE, V_CATEGORY], ["ai-bi"])


# ---------------------------------------------------------------- AI 3: medicine deep-dive
def ai3():
    m = f"WHERE {MED}"
    p = freshness(0)
    p += [
        stat("On hand (packs)", f"SELECT SUM(on_hand) FROM {POS} {m}", 0, 3, 6, 4, unit="short", color=MAG),
        stat("Days of cover", f"SELECT ROUND(SUM(on_hand)/NULLIF(SUM(avg_daily_demand_28d),0),0) FROM {POS} {m}",
             6, 3, 6, 4, steps=[(None, CRIT), (14, WARN), (30, GOOD)]),
        stat("Hospital unfulfilled (last full month)",
             f"SELECT SUM(hospital_unfulfilled_packs) FROM {MB} {m} AND month_start = (SELECT MAX(month_start) FROM {MB} WHERE hospital_forecast_packs > 0)",
             12, 3, 6, 4, unit="short", steps=[(None, GOOD), (1, CRIT)]),
        stat("Recommended action", f"SELECT STRING_AGG(DISTINCT recommended_action, ', ') FROM {POS} {m}",
             18, 3, 6, 4, text_size=18),
        lines("Monthly flow: released -> shipped in -> sold (packs)",
              f"SELECT month_start AS time, SUM(released_packs) AS \"Released (production)\", SUM(inbound_packs) AS \"Inbound to warehouses\", "
              f"SUM(sales_packs) AS \"Pharmacy sales\" FROM {MB} {m} AND $__timeFilter(month_start) AND {FULL_M} GROUP BY 1 ORDER BY 1",
              0, 7, 12, 9, unit="short", overrides=[color_override("Released (production)", COLD),
                                                    color_override("Inbound to warehouses", GRAY),
                                                    color_override("Pharmacy sales", MAG)]),
        lines("Hospital forecast vs consumed vs unfulfilled (packs)",
              f"SELECT month_start AS time, SUM(hospital_forecast_packs) AS \"Forecast\", SUM(hospital_consumed_packs) AS \"Consumed\", "
              f"SUM(hospital_unfulfilled_packs) AS \"Unfulfilled\" FROM {MB} {m} AND $__timeFilter(month_start) AND {FULL_M} GROUP BY 1 ORDER BY 1",
              12, 7, 12, 9, unit="short", overrides=[color_override("Forecast", GRAY), color_override("Consumed", MAG),
                                                     color_override("Unfulfilled", CRIT)]),
        lines("Month-end stock on hand (packs)",
              f"SELECT month_start AS time, SUM(month_end_on_hand) AS \"On hand\" FROM {MB} {m} AND $__timeFilter(month_start) AND {FULL_M} GROUP BY 1 ORDER BY 1",
              0, 16, 12, 8, unit="short"),
        table("Position by warehouse",
              f"SELECT warehouse_name AS \"Warehouse\", stock_status AS \"Status\", on_hand AS \"On hand\", "
              f"ROUND(days_of_cover,0) AS \"Cover (d)\", near_expiry_90_packs AS \"Near expiry\", qa_hold_packs AS \"QA hold\", "
              f"recommended_action AS \"Action\", action_qty AS \"Qty\" FROM {POS} {m} ORDER BY 1",
              12, 16, 12, 8, overrides=[action_cells("Action")]),
    ]
    v = dict(V_MEDICINE)
    v["multi"] = False
    v["includeAll"] = False
    v["current"] = {"text": "Atorvastatin", "value": "Atorvastatin"}
    return dashboard("ai-medicine-360", "AI 3 - Medicine 360 Deep-dive",
                     "One medicine end to end: production release, shipments, warehouse stock, pharmacy and hospital demand.",
                     p, [v], ["ai-bi"])


# ---------------------------------------------------------------- DE 5: pipeline observability
def de5():
    p = [
        stat("Master workflow runs (success / failed)",
             "SELECT COUNT(*) FILTER (WHERE status='SUCCESS') || ' / ' || COUNT(*) FILTER (WHERE status='FAILED') FROM ops.pipeline_run",
             0, 0, 6, 4, text_size=26),
        stat("SLA compliance (all components)",
             "SELECT ROUND(100.0*COUNT(*) FILTER (WHERE status='MET')/NULLIF(COUNT(*),0),1) FROM ops.sla_status",
             6, 0, 6, 4, unit="percent", steps=[(None, CRIT), (90, WARN), (99, GOOD)]),
        stat("Failed transform steps (all time)", "SELECT COUNT(*) FROM ops.transform_log WHERE status <> 'SUCCESS'",
             12, 0, 6, 4, steps=[(None, GOOD), (1, CRIT)],
             description="Failed attempts; Airflow retries them with exponential back-off (1 min -> 10 min)."),
        stat("Simulator throughput, last run (rows/s)",
             "SELECT SUM(rows_per_sec) FROM ops.simulator_log WHERE sim_run_id = (SELECT sim_run_id FROM ops.simulator_log ORDER BY started_at DESC LIMIT 1)",
             18, 0, 6, 4, unit="short", color=MAG),
        table("Freshness per mart",
              "SELECT REPLACE(target_table,'dwh.','') AS \"Component\", last_batch_id AS \"Batch\", "
              "TO_CHAR(updated_at AT TIME ZONE 'Asia/Karachi','DD Mon HH24:MI') AS \"Updated (PKT)\", "
              "ROUND(EXTRACT(EPOCH FROM now()-updated_at)/60) AS \"Age (min)\" FROM ops.etl_watermark ORDER BY updated_at DESC",
              0, 4, 8, 8,
              overrides=[by_name("Age (min)", [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                                {"id": "color", "value": {"mode": "thresholds"}},
                                                {"id": "thresholds", "value": thresholds([(None, GOOD), (1440, WARN)])}])]),
        table("SLA status - latest run",
              "SELECT component AS \"Component\", duration_s AS \"Duration (s)\", sla_s AS \"SLA (s)\", status AS \"Status\" "
              "FROM ops.sla_status WHERE run_id = (SELECT run_id FROM ops.sla_status ORDER BY checked_at DESC LIMIT 1) ORDER BY 1",
              8, 4, 8, 8,
              overrides=[by_name("Status", [{"id": "mappings", "value": [{"type": "value", "options": {
                  "MET": {"color": GOOD, "index": 0}, "BREACHED": {"color": CRIT, "index": 1}}}]},
                  {"id": "custom.cellOptions", "value": {"type": "color-background"}}])]),
        table("Recent runs",
              "SELECT batch_id AS \"Batch\", status AS \"Status\", TO_CHAR(started_at AT TIME ZONE 'Asia/Karachi','DD Mon HH24:MI') AS \"Start\", "
              "ROUND(EXTRACT(EPOCH FROM ended_at-started_at)) AS \"Seconds\" FROM ops.pipeline_run ORDER BY started_at DESC LIMIT 10",
              16, 4, 8, 8),
        bars("Duration per component and batch (s)",
             "SELECT batch_id, SUM(duration_s) FILTER (WHERE component='ingestion') AS \"Ingestion\", "
             "SUM(duration_s) FILTER (WHERE component='sdi_mart') AS \"SDI\", SUM(duration_s) FILTER (WHERE component='ier_mart') AS \"IER\", "
             "SUM(duration_s) FILTER (WHERE component='eet_mart') AS \"EET\", SUM(duration_s) FILTER (WHERE component='ai_mart') AS \"AI\" "
             "FROM ops.sla_status WHERE run_id IN (SELECT DISTINCT ON (batch_id) run_id FROM ops.sla_status ORDER BY batch_id, checked_at DESC) "
             "GROUP BY 1 ORDER BY 1",
             0, 12, 12, 9, "batch_id", horizontal=False, stacking="normal", legend=True, show_value="never", unit="s"),
        bars("Slowest transform steps, latest run (s)",
             "SELECT step, duration_s AS \"Seconds\" FROM ops.transform_log WHERE run_id = "
             "(SELECT run_id FROM ops.pipeline_run ORDER BY started_at DESC LIMIT 1) ORDER BY duration_s DESC LIMIT 10",
             12, 12, 12, 9, "step", unit="s"),
        bars("Ingestion throughput per source, latest batch (rows/s)",
             "SELECT source_key, MAX(rows_per_second) AS \"Rows/s\" FROM ops.batch_load_log WHERE batch_id = "
             "(SELECT batch_id FROM ops.batch_load_log ORDER BY started_at DESC LIMIT 1) GROUP BY 1 ORDER BY 2 DESC",
             0, 21, 12, 9, "source_key", unit="short"),
        table("Real-time simulator - producer threads (latest run per batch)",
              "SELECT batch_id AS \"Batch\", stream AS \"Stream\", thread_name AS \"Thread\", rows_emitted AS \"Rows\", "
              "chunks AS \"Chunks\", seconds AS \"Seconds\", rows_per_sec AS \"Rows/s\", first_event AS \"First event\", "
              "last_event AS \"Last event\" FROM ops.simulator_log ORDER BY started_at DESC, rows_emitted DESC LIMIT 14",
              12, 21, 12, 9),
        table("Failures, retries and rejected rows",
              "SELECT * FROM (SELECT batch_id AS \"Batch\", 'Transform step failed (retried)' AS \"Type\", step AS \"Where\", "
              "TO_CHAR(started_at AT TIME ZONE 'Asia/Karachi','DD Mon HH24:MI') AS \"When\", LEFT(error_message, 120) AS \"Detail\" "
              "FROM ops.transform_log WHERE status <> 'SUCCESS' "
              "UNION ALL SELECT batch_id, 'Rows rejected at ingestion', source_key, TO_CHAR(started_at AT TIME ZONE 'Asia/Karachi','DD Mon HH24:MI'), "
              "rows_rejected || ' of ' || rows_read || ' rows failed validation' FROM ops.batch_load_log WHERE rows_rejected > 0 "
              "UNION ALL SELECT batch_id, 'SLA breached', component, TO_CHAR(checked_at AT TIME ZONE 'Asia/Karachi','DD Mon HH24:MI'), "
              "duration_s || ' s vs target ' || sla_s || ' s' FROM ops.sla_status WHERE status = 'BREACHED') x ORDER BY \"When\" DESC LIMIT 20",
              0, 30, 24, 6,
              defaults={"noValue": "No failures, no retries, no rejected rows and no SLA breaches in any run - every step succeeded on its first attempt"},
              description="Empty is the healthy state. A failed step is retried by Airflow with exponential back-off (1 min -> 10 min); "
                          "rejected rows and SLA breaches are logged here without stopping the load."),
    ]
    return dashboard("de-pipeline-observability", "DE 5 - Pipeline Observability (all components)",
                     "Real-time health of the enterprise master workflow: freshness, SLA, durations, throughput, simulator, failures.",
                     p, [], ["de", "observability"], time_from="now-7d")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    for name, d in {"01_ai_360_inventory": ai1(), "02_ai_action_centre": ai2(), "03_ai_medicine_360": ai3(),
                    "05_de_pipeline_observability": de5()}.items():
        (OUT / f"{name}.json").write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
        print("wrote", name, len(d["panels"]), "panels")


if __name__ == "__main__":
    main()
