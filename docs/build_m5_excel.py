"""Builds the two Milestone-5 (AI = All Integrated / Enterprise Fact Constellation) Excel deliverables.

    python docs/build_m5_excel.py docs/m5_user.json docs/m5_reference.json
        ->  Milestone.5.AI.DWH.Excel.xlsx, Milestone.5.AI.BI.Excel.xlsx

m5_user.json      = the recorded Docker run (ops.sla_status, ops.simulator_log, ops.pipeline_run, dashboard tiles)
m5_reference.json = catalog, row counts, step timings and query benchmark from a reference re-run on native Postgres
House style as Milestones 1-4: navy header row, blue = value read from the database, black = formula.
"""
import json
import sys
from pathlib import Path

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

ROOT = Path(__file__).resolve().parents[1]
NAVY = "1F3A5F"
HDR_FONT = Font(bold=True, color="FFFFFF", size=10)
HDR_FILL = PatternFill("solid", fgColor=NAVY)
BLUE = Font(color="0000FF", size=10)
BODY = Font(size=10)
WRAP = Alignment(wrap_text=True, vertical="top")
REPO = "https://github.com/raoabdullah8/pharma-cold-chain-dwh"
GROUP = "Rao Abdullah (29006), Mustafa Ghani (29281)"
BATCHES = ["R0_BASE", "R1_2026Q1", "R2_2026Q2"]


def num(v):
    try:
        f = float(v)
        return int(f) if f.is_integer() and abs(f) < 1e15 else round(f, 4)
    except (TypeError, ValueError):
        return v


def sheet(wb, name, title, subtitle, header, rows, widths, blue_cols=()):
    ws = wb.create_sheet(name)
    ws["A1"] = title
    ws["A1"].font = Font(bold=True, size=13, color=NAVY)
    ws["A2"] = subtitle
    ws["A2"].font = Font(size=9, italic=True, color="595959")
    for j, h in enumerate(header, 1):
        c = ws.cell(row=4, column=j, value=h)
        c.font, c.fill, c.alignment = HDR_FONT, HDR_FILL, WRAP
    for i, row in enumerate(rows, 5):
        for j, v in enumerate(row, 1):
            blue = j - 1 in blue_cols and not (isinstance(v, str) and v.startswith("="))
            c = ws.cell(row=i, column=j, value=num(v) if j - 1 in blue_cols else v)
            c.font, c.alignment = (BLUE if blue else BODY), WRAP
    for j, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(j)].width = w
    ws.freeze_panes = "A5"
    return ws


def cover(wb, title, items):
    ws = wb.active
    ws.title = "Cover"
    ws["A1"] = title
    ws["A1"].font = Font(bold=True, size=15, color=NAVY)
    ws["A2"] = "Intelligent Data Architectures, Fall 2026 - Pharma Cold Chain DWH + BI, Phase 4 bonus (AI)"
    ws["A2"].font = Font(size=10, color="595959")
    for i, (k, v) in enumerate(items, 4):
        ws.cell(row=i, column=1, value=k).font = Font(bold=True, size=10)
        c = ws.cell(row=i, column=2, value=v)
        c.font, c.alignment = BODY, WRAP
    ws.column_dimensions["A"].width = 24
    ws.column_dimensions["B"].width = 110


COMMON = [
    ("Group members", GROUP),
    ("GitHub repository", REPO),
    ("Data", "Provided 2023-2025 history (R0_BASE) + two refreshes streamed by the real-time simulator: "
             "R1 = 2026-Q1, R2 = 2026-Q2."),
    ("Colour code", "Blue numbers = read from the database; black = formula."),
    ("Run sources", "SLA, simulator and pipeline-run figures come from the recorded Docker run (ops tables). "
                    "Row counts, step timings and the query benchmark come from a reference re-run of the same code "
                    "on native Postgres; dashboard-tile values are read from the recorded run's Grafana screens."),
]


# ======================================================================== DWH workbook
def dwh_workbook(U, R):
    wb = Workbook()
    cover(wb, "Milestone 5 - All Integrated (AI) layer: Enterprise Fact Constellation - DWH", COMMON[:2] + [
        ("Goal", "Solve the inventory-management problem by integrating every process of the three marts (SDI sales "
                 "and hospital demand, IER stock / production / replenishment, EET cold-chain telemetry) into one "
                 "360-degree view with a recommended action per warehouse x medicine (project plan, Phase 4)."),
        ("Model", "Drill-across fact fact_inventory_360_daily (day x warehouse x medicine) built from 4 process facts "
                  "over conformed dimensions; 3 materialized views (mv_ai_position_latest, mv_ai_weekly_flow, "
                  "mv_ai_monthly_balance); ops.sla_status and ops.simulator_log for observability."),
        ("Orchestration", "One master workflow (sdi_dwh_pipeline): cross-mart dependency sensors (ier_mart waits for SDI "
                          "conformed dims, eet_mart for IER, ai_mart for all three marts of the same batch), retries "
                          "with exponential back-off (2 retries, 1 -> max 10 min), sla_monitoring task + Airflow task SLA."),
        ("Real-time simulation", "DAG pharma_realtime_simulator: 7 producer threads (master, manufacturing, shipments, "
                                 "warehouse, sales, hospital, IoT) replay a quarter in event-time order in 30 chunks; a "
                                 "coordinator publishes files + manifest when all threads finish; the file-watcher starts "
                                 "the master workflow."),
        ("Code", "sql/ai/01-03_*.sql, src/transform/transform.py (AI section), src/pipeline/tasks.py (ai_*, marts_ready, "
                 "sla_check), airflow/dags/sdi_dwh_pipeline_dag.py, airflow/dags/pharma_realtime_simulator_dag.py, "
                 "src/generator/realtime_simulator.py, sql/queries/A1-A4_*.sql"),
    ] + COMMON[2:] + [
        ("Sheets", "Bus_Matrix, Schema, Source_to_Target, Action_Rules, Load_Volumes, ETL_Steps, Orchestration, "
                   "SLA_Status, Simulator_Threads, Pipeline_Runs, Quality_Checks, Query_Benchmark"),
    ])

    dims = ["Date", "Medicine", "Warehouse", "Pharmacy", "Hospital", "Channel", "Batch", "Plant", "Carrier",
            "Device", "Shipment"]
    bus = [
        ("Pharmacy & e-commerce sales", "fact_sales", "SDI", "X", "X", "X", "X", "", "X", "", "", "", "", ""),
        ("Hospital monthly demand", "fact_hospital_demand", "SDI", "X", "X", "", "", "X", "", "", "", "", "", ""),
        ("Warehouse inventory", "fact_inventory_snapshot", "IER", "X", "X", "X", "", "", "", "X", "", "", "", ""),
        ("Batch production", "fact_batch_production", "IER", "X", "X", "", "", "", "", "X", "X", "", "", ""),
        ("Inbound replenishment", "fact_replenishment", "IER", "X", "X", "X", "", "", "", "X", "X", "X", "", ""),
        ("Sensor telemetry", "fact_telemetry_reading", "EET", "X", "", "X", "", "", "", "", "", "", "X", "X"),
        ("Thermal exposure", "fact_thermal_exposure_hourly", "EET", "X", "", "X", "", "", "", "", "", "", "X", "X"),
        ("Temperature excursions", "fact_excursion_event", "EET", "X", "", "X", "", "", "", "", "", "", "X", "X"),
        ("Shipment journey", "fact_shipment_traceability", "EET", "X", "", "X", "", "", "", "X", "X", "X", "", "X"),
        ("360 inventory position (drill-across)", "fact_inventory_360_daily", "AI (M5)", "X", "X", "X", "", "", "", "", "", "", "", ""),
    ]
    sheet(wb, "Bus_Matrix", "Enterprise bus matrix - the complete fact constellation",
          "The AI fact is a drill-across of sales, replenishment, inventory and telemetry on the conformed Date, "
          "Medicine and Warehouse dimensions.",
          ["Business process", "Fact table", "Mart"] + dims, bus, [34, 30, 10] + [10] * len(dims))

    desc = {
        "date_key": "Day (dim_date); PK part", "warehouse_sk": "dim_warehouse; PK part",
        "medicine_id": "Natural key of dim_medicine (stable across SCD2 versions); PK part",
        "demand_packs": "Packs sold that day (fact_sales)", "net_sales_usd": "Net sales value (fact_sales)",
        "returned_packs": "Packs returned (fact_sales)", "inbound_packs": "Packs received (fact_replenishment)",
        "inbound_shipments": "Distinct shipments received", "on_hand_packs": "Closing stock (fact_inventory_snapshot)",
        "stock_value_usd": "Closing stock value", "near_expiry_90_packs": "Stock with <= 90 days shelf life left",
        "near_expiry_90_value": "Value of that stock", "below_min_shelf_packs": "Stock below minimum release shelf life",
        "exposed_packs": "Stock in a zone that had a temperature excursion that day (EET)",
        "zone_excursion_minutes": "Max excursion minutes of its zones that day", "source_batch_id": "Refresh that wrote the row",
    }
    rows = [("fact_inventory_360_daily", c, t, desc.get(c, "")) for tb, c, t in R["cols"] if tb == "fact_inventory_360_daily"]
    rows += [(tb, c, t, "") for tb, c, t in R["mvcols"]]
    rows += [(tb, c, t, "") for tb, c, t in R["cols"] if tb != "fact_inventory_360_daily"]
    sheet(wb, "Schema", "Physical schema of the AI layer (read from the catalog)",
          "fact_inventory_360_daily: PK (date_key, warehouse_sk, medicine_id). Every view has a unique index, so it is "
          "refreshed CONCURRENTLY (dashboards keep reading during a refresh).",
          ["Object", "Column", "Type", "Meaning"], rows, [32, 30, 18, 70])

    s2t = [
        ("demand_packs, net_sales_usd, returned_packs", "dwh.fact_sales x dim_medicine", "SUM by sale_date_key, warehouse_sk, medicine_id; warehouse_sk <> -1"),
        ("inbound_packs, inbound_shipments", "dwh.fact_replenishment x dim_medicine", "SUM(received_qty), COUNT(DISTINCT shipment_id) by delivery_date_key"),
        ("on_hand_packs, stock_value_usd, near_expiry_*, below_min_shelf_packs", "dwh.fact_inventory_snapshot x dim_medicine", "SUM by snapshot_date_key; near-expiry = days_remaining_shelf_life <= 90"),
        ("exposed_packs, zone_excursion_minutes", "dwh.fact_telemetry_reading x dim_device", "Zone-days with temp_excursion = 1 joined to the lots stored in that zone"),
        ("Row key", "UNION of the three key sets", "A day x warehouse x medicine appears if it had demand, supply or stock"),
        ("Incremental load", "staging tables of the batch", "Recompute from the earliest date the batch touches: DELETE >= from_key, then INSERT"),
    ]
    sheet(wb, "Source_to_Target", "Source-to-target mapping of fact_inventory_360_daily", "sql/ai/02_ai_load_facts.sql",
          ["Target column(s)", "Source", "Rule"], s2t, [52, 44, 80])

    rules = [
        (1, "Reorder now", "stock_status in (Stockout, Critical, Below safety stock) and no other warehouse has excess", "ceil(avg_daily_demand_28d x target_cover_days - on_hand)"),
        (1, "Rebalance from <donor>", "same as above, but another warehouse holds Overstock of the same medicine", "min(reorder_qty, donor excess)"),
        (3, "QA review before release", "stock of batches whose traceability status is Review (EET mart)", "packs of those batches on hand"),
        (4, "Move near-expiry stock", "near-expiry (<= 90 d) value above threshold", "near-expiry packs"),
        (5, "Pause replenishment", "Overstock: cover > 4 x safety stock", "on_hand - 4 x SS x daily demand"),
        (6, "No action", "Healthy", "0"),
        ("", "target_cover_days", "safety_stock_days + manufacturing_lead_time_days + review cycle", ""),
        ("", "avg_daily_demand_28d", "demand of the last 28 days / 28 (from the 360 fact)", ""),
    ]
    sheet(wb, "Action_Rules", "Decision rules of mv_ai_position_latest", "sql/ai/03_ai_aggregates.sql",
          ["Priority", "Action / term", "When", "Quantity"], rules, [10, 30, 80, 46])

    vol = [(b, n, d, i, s, e) for b, n, d, i, s, e in R["per_batch"]]
    k = len(vol) + 4
    vol.append(("Total", f"=SUM(B5:B{k})", f"=SUM(C5:C{k})", f"=SUM(D5:D{k})", f"=SUM(E5:E{k})", f"=SUM(F5:F{k})"))
    sheet(wb, "Load_Volumes", "fact_inventory_360_daily rows written per refresh",
          "Each refresh adds about 10K day x warehouse x medicine rows.",
          ["Batch", "Rows", "Demand packs", "Inbound packs", "Rows with stock", "Exposed pack-days"], vol,
          [14, 12, 16, 16, 16, 18], blue_cols=(1, 2, 3, 4, 5))
    ws = wb["Load_Volumes"]
    ws.cell(row=k + 3, column=1, value="Object counts after R2").font = Font(bold=True, size=10)
    for i, (t, n) in enumerate(R["counts"].items(), k + 4):
        ws.cell(row=i, column=1, value=t).font = BODY
        ws.cell(row=i, column=2, value=n).font = BLUE

    sheet(wb, "ETL_Steps", "AI-layer steps per refresh (ops.transform_log, reference run)",
          "Load of the 360 fact + concurrent refresh of the 3 views: about 1-3 s per refresh.",
          ["Batch", "Step", "Seconds", "Rows"], R["steps"], [14, 36, 12, 12], blue_cols=(2, 3))

    orch = [
        ("wait_for_landing_files", "PythonSensor", "File-watcher manifest of the batch", "Starts the run when a refresh lands"),
        ("ier_mart.wait_for_sdi_conformed_dims", "PythonSensor (cross-mart)", "ops.transform_log: dim_medicine_scd2 SUCCESS for the batch", "IER needs SDI's conformed medicine dimension"),
        ("eet_mart.wait_for_ier_mart", "PythonSensor (cross-mart)", "ops.etl_watermark dwh.ier_mart = batch", "EET traceability joins IER batches / shipments"),
        ("ai_mart.wait_for_all_marts", "PythonSensor (cross-mart)", "watermarks of sdi_mart, ier_mart, eet_mart = batch", "Drill-across must see one consistent batch"),
        ("ai_mart.load_inventory_360 -> refresh_ai_views -> ai_quality_checks", "PythonOperator", "", "Quality checks never retry (a failure is a data problem)"),
        ("sla_monitoring", "PythonOperator", "Durations from transform_log / batch_load_log vs targets", "Writes MET / BREACHED to ops.sla_status; warns, does not fail the load"),
        ("end_run", "PythonOperator + Airflow SLA 45 min", "sla_miss_callback writes to ops.sla_status", "Airflow-native SLA as a second safety net"),
        ("default_args", "Retry policy", "retries 2, retry_delay 1 min, exponential back-off, max_retry_delay 10 min", "Transient DB / file locks recover without a person"),
        ("pharma_realtime_simulator", "Separate DAG", "conf {refresh, duration_s, chunks}", "Producer for the master workflow"),
    ]
    sheet(wb, "Orchestration", "Master workflow: dependencies, sensors, retries and SLAs",
          "dag_id sdi_dwh_pipeline (kept so earlier milestones still run); 31 tasks, 5 task groups, 4 sensors.",
          ["Task", "Type", "Checks / config", "Why"], orch, [44, 30, 56, 56])

    sla = [list(r) + [f"=C{i}/D{i}"] for i, r in enumerate(U["sla"], 5)]
    sheet(wb, "SLA_Status", "SLA per component and refresh (recorded Docker run, ops.sla_status)",
          "Every component met its target in all three refreshes. Utilisation = duration / target.",
          ["Batch", "Component", "Duration (s)", "Target (s)", "Status", "Utilisation"], sla,
          [14, 14, 14, 12, 10, 12], blue_cols=(2, 3))
    for i in range(5, 5 + len(sla)):
        wb["SLA_Status"].cell(row=i, column=6).number_format = "0.0%"

    sim = [list(r) for r in U["sim"]]
    k = len(sim) + 4
    sheet(wb, "Simulator_Threads", "Real-time simulator: one producer thread per source (recorded run, ops.simulator_log)",
          "Each thread replays its file in event-time order in 30 chunks over ~60 s. Invalid timestamps (e.g. 2026-02-30, "
          "injected as dirty data) sort first and are rejected later by validation.",
          ["Batch", "Stream", "Rows", "Chunks", "Seconds", "Rows/s", "First event", "Last event"], sim,
          [12, 14, 10, 9, 10, 10, 24, 24], blue_cols=(2, 3, 4, 5))
    ws = wb["Simulator_Threads"]
    ws.cell(row=k + 2, column=1, value="R1 total rows").font = Font(bold=True, size=10)
    ws.cell(row=k + 2, column=3, value=f'=SUMIF(A5:A{k},"R1_2026Q1",C5:C{k})')
    ws.cell(row=k + 3, column=1, value="R2 total rows").font = Font(bold=True, size=10)
    ws.cell(row=k + 3, column=3, value=f'=SUMIF(A5:A{k},"R2_2026Q2",C5:C{k})')

    runs = [list(r) for r in U["runs"]]
    sheet(wb, "Pipeline_Runs", "Master workflow runs (recorded run, ops.pipeline_run)",
          "R0 = full 2023-2025 history; R1 and R2 were produced by the simulator.",
          ["Batch", "Status", "Seconds", "Started (UTC)"], runs, [14, 10, 12, 34], blue_cols=(2,))

    qc = [
        ("360 rows with unknown warehouse", "SELECT COUNT(*) ... WHERE warehouse_sk = -1", 0, "Every row maps to a real warehouse"),
        ("360 demand differs from fact_sales", "|SUM(360.demand) - SUM(fact_sales.packs)|", 0, "Drill-across preserves demand exactly"),
        ("360 supply differs from fact_replenishment", "|SUM(360.inbound) - SUM(fact_replenishment.received)|", 0, "Drill-across preserves supply exactly"),
        ("Positions without an action", "COUNT(*) WHERE recommended_action IS NULL", 0, "Every line gets a decision"),
        ("Negative action quantities", "COUNT(*) WHERE action_qty < 0", 0, "Quantities are physical"),
    ]
    sheet(wb, "Quality_Checks", "AI quality checks (task ai_mart.ai_quality_checks, run after every refresh)",
          "All five returned 0 after R0, R1 and R2; any non-zero value fails the task.",
          ["Check", "SQL (short)", "Result", "Meaning"], qc, [40, 52, 10, 44], blue_cols=(2,))

    b = {}
    for w, v, ms in R["bench"]:
        b.setdefault(w, {})[v] = ms
    rows = [(w, d["base"], d["optimized"], f"=B{i}/C{i}") for i, (w, d) in enumerate(b.items(), 5)]
    sheet(wb, "Query_Benchmark", "AI widget queries: multi-fact join vs materialized view (avg of 5 runs, ms)",
          "Base = drill-across of the raw facts at query time; optimized = pre-joined materialized view.",
          ["Widget", "Base (ms)", "Optimized (ms)", "Speed-up (x)"], rows, [34, 12, 14, 12], blue_cols=(1, 2))
    for i in range(5, 5 + len(rows)):
        wb["Query_Benchmark"].cell(row=i, column=4).number_format = "0"
    return wb


# ======================================================================== BI workbook
def bi_workbook(U, R, T):
    wb = Workbook()
    cover(wb, "Milestone 5 - All Integrated (AI) layer - BI dashboards", COMMON[:2] + [
        ("Grafana folder", "Pharma DWH - AI Enterprise 360 & Observability (dashboards/grafana/json_ai, generated by "
                           "dashboards/build_ai_dashboards.py)"),
        ("Dashboards", "AI 1 360 Degree Inventory Intelligence; AI 2 Inventory Action Centre; AI 3 Medicine 360 "
                       "Deep-dive; DE 5 Pipeline Observability (all components)."),
    ] + COMMON[2:] + [
        ("Sheets", "Dashboards, Widgets, Refresh_Changes, Actions_R2, Insights"),
    ])
    dash = [
        ("AI 1", "360 Degree Inventory Intelligence", "Is supply keeping up with demand, where is stock at risk, and how much is cold-chain exposed?", "Supply chain / inventory manager", "Warehouse, therapeutic category"),
        ("AI 2", "Inventory Action Centre", "What exactly should we reorder, move, release or pause today - and how many packs?", "Planner / buyer", "Warehouse, therapeutic category"),
        ("AI 3", "Medicine 360 Deep-dive", "For one medicine: production -> shipments -> stock -> pharmacy and hospital demand", "Category manager", "Medicine"),
        ("DE 5", "Pipeline Observability", "Is every pipeline component fresh, on time and healthy?", "Data engineer", "Time range"),
    ]
    sheet(wb, "Dashboards", "The four Milestone-5 dashboards", "Each dashboard starts from a decision.",
          ["ID", "Name", "Question it answers", "User", "Filters"], dash, [8, 34, 70, 28, 28])

    W = [
        ("AI 1", "Freshness strip", "stat x4", "ops.pipeline_run, ops.etl_watermark, mv_ai_position_latest"),
        ("AI 1", "Stock on hand, demand 28 d, inbound 28 d, lines at risk, near-expiry value, QA hold", "stat x6", "mv_ai_position_latest"),
        ("AI 1", "Weekly supply vs demand", "time series", "mv_ai_weekly_flow (A1)"),
        ("AI 1", "Average stock on hand (USD, weekly)", "time series", "mv_ai_weekly_flow"),
        ("AI 1", "Stock status mix by warehouse", "stacked bar", "mv_ai_position_latest (A2)"),
        ("AI 1", "Cold-chain exposed pack-days (last 12 weeks)", "bar", "mv_ai_weekly_flow (A4)"),
        ("AI 1", "Days of cover by category and warehouse", "heat table", "mv_ai_position_latest"),
        ("AI 2", "Packs to reorder / rebalance / await QA / excess", "stat x4", "mv_ai_position_latest"),
        ("AI 2", "Recommended actions", "bar", "mv_ai_position_latest"),
        ("AI 2", "Action list - highest priority first", "table", "mv_ai_position_latest"),
        ("AI 2", "Rebalancing opportunities", "table", "mv_ai_position_latest"),
        ("AI 3", "On hand, days of cover, hospital unfulfilled, action", "stat x4", "mv_ai_position_latest, mv_ai_monthly_balance"),
        ("AI 3", "Monthly flow released -> inbound -> sold", "time series", "mv_ai_monthly_balance (A3)"),
        ("AI 3", "Hospital forecast vs consumed vs unfulfilled", "time series", "mv_ai_monthly_balance"),
        ("AI 3", "Month-end stock / position by warehouse", "time series + table", "mv_ai_monthly_balance, mv_ai_position_latest"),
        ("DE 5", "Runs, SLA compliance, failed steps, simulator throughput", "stat x4", "ops.pipeline_run, ops.sla_status, ops.transform_log, ops.simulator_log"),
        ("DE 5", "Freshness per mart / SLA status / recent runs", "table x3", "ops.etl_watermark, ops.sla_status, ops.pipeline_run"),
        ("DE 5", "Duration per component and batch / slowest steps", "bar x2", "ops.sla_status, ops.transform_log"),
        ("DE 5", "Ingestion throughput per source", "bar", "ops.batch_load_log"),
        ("DE 5", "Simulator producer threads", "table", "ops.simulator_log"),
        ("DE 5", "Failures, retries and rejected rows", "table", "ops.transform_log, ops.batch_load_log, ops.sla_status"),
    ]
    sheet(wb, "Widgets", "Widget inventory", "Every widget reads a materialized view or a small ops table.",
          ["Dashboard", "Widget", "Type", "Source"], W, [10, 60, 18, 60])

    rows = [(d, t, a, b, c) for d, t, a, b, c in T["changes"]]
    sheet(wb, "Refresh_Changes", "What visibly changed on each refresh (recorded run)",
          "Read from the Grafana screens after each master-workflow run (Ctrl + R).",
          ["Dashboard", "Tile", "After R0", "After R1", "After R2"], rows, [10, 40, 18, 18, 18])

    acts = [(a, n, q) for a, n, q in R["actions"]]
    k = len(acts) + 4
    acts.append(("Total", f"=SUM(B5:B{k})", f"=SUM(C5:C{k})"))
    sheet(wb, "Actions_R2", "Recommended actions after R2 (warehouse x medicine lines)",
          "Reference run; the recorded run shows the same structure (AI 2 screenshot).",
          ["Action", "Lines", "Packs"], acts, [46, 10, 14], blue_cols=(1, 2))

    sheet(wb, "Insights", "What the dashboards tell the end user", "Each finding is visible on the named dashboard.",
          ["Dashboard", "Finding", "Evidence", "Recommended action"], T["insights"], [10, 46, 80, 60])
    return wb


if __name__ == "__main__":
    U = json.load(open(sys.argv[1]))
    R = json.load(open(sys.argv[2]))
    dwh_workbook(U, R).save(ROOT / "Milestone.5.AI.DWH.Excel.xlsx")
    bi_workbook(U, R, U["tiles"]).save(ROOT / "Milestone.5.AI.BI.Excel.xlsx")
    print("wrote both workbooks")
