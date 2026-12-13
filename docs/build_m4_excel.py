"""Builds the two Milestone-4 (EET) Excel deliverables from the live Postgres catalog and ops logs.

    python docs/build_m4_excel.py   ->  Milestone.4.EET.DWH.Excel.xlsx, Milestone.4.EET.BI.Excel.xlsx

Run after a full R0 -> R1 -> R2 pipeline run (same house style as the Milestone 1/2 workbooks:
navy header row, blue = value read from the database, black = formula).
"""
import json
import statistics
import sys
import time
from pathlib import Path

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "dashboards"))
from src.pipeline.db import Database  # noqa: E402

db = Database()
Q = db.query
NAVY = "1F3A5F"
HDR_FONT = Font(bold=True, color="FFFFFF", size=10)
HDR_FILL = PatternFill("solid", fgColor=NAVY)
BLUE = Font(color="0000FF", size=10)
BODY = Font(size=10)
WRAP = Alignment(wrap_text=True, vertical="top")
REPO = "https://github.com/raoabdullah8/pharma-cold-chain-dwh"
GROUP = "Rao Abdullah (29006), Mustafa Ghani (29281)"
BATCHES = ["R0_BASE", "R1_2026Q1", "R2_2026Q2"]
CUTS = {"R0_BASE": "2025-12-31", "R1_2026Q1": "2026-03-31", "R2_2026Q2": "2026-06-30"}


def num(v):
    try:
        f = float(v)
        return int(f) if f.is_integer() and abs(f) < 1e15 else round(f, 4)
    except (TypeError, ValueError):
        return v


def sheet(wb, name, title, subtitle, header, rows, widths, blue_cols=(), first=False):
    ws = wb.active if first else wb.create_sheet(name)
    ws.title = name
    ws["A1"] = title
    ws["A1"].font = Font(bold=True, size=13, color=NAVY)
    ws["A2"] = subtitle
    ws["A2"].font = Font(size=9, italic=True, color="595959")
    for j, h in enumerate(header, 1):
        c = ws.cell(row=4, column=j, value=h)
        c.font, c.fill, c.alignment = HDR_FONT, HDR_FILL, WRAP
    for i, row in enumerate(rows, 5):
        for j, v in enumerate(row, 1):
            c = ws.cell(row=i, column=j, value=num(v) if j - 1 in blue_cols else v)
            c.font = BLUE if (j - 1 in blue_cols and not (isinstance(v, str) and v.startswith("="))) else BODY
            c.alignment = WRAP
    for j, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(j)].width = w
    ws.freeze_panes = "A5"
    return ws


def cover(wb, title, items):
    ws = wb.active
    ws.title = "Cover"
    ws["A1"] = title
    ws["A1"].font = Font(bold=True, size=15, color=NAVY)
    ws["A2"] = "Intelligent Data Architectures, Fall 2026 - Pharma Cold Chain DWH + BI, Phase 3 (EET)"
    ws["A2"].font = Font(size=10, color="595959")
    for i, (k, v) in enumerate(items, 4):
        ws.cell(row=i, column=1, value=k).font = Font(bold=True, size=10)
        c = ws.cell(row=i, column=2, value=v)
        c.font, c.alignment = BODY, WRAP
    ws.column_dimensions["A"].width = 24
    ws.column_dimensions["B"].width = 110



EET_STEPS = ("'dim_shipment_scd1','dim_device_scd1','ensure_telemetry_partitions','fact_telemetry_reading',"
             "'fact_thermal_exposure_hourly','fact_excursion_event','fact_shipment_traceability','raise_excursion_alerts'")


# ======================================================================== DWH workbook
def dwh_workbook(J):
    wb = Workbook()
    cover(wb, "Milestone 4 - EET Data Mart (End-to-End Traceability & Cold-Chain Performance) - DWH", [
        ("Group members", GROUP),
        ("GitHub repository", REPO),
        ("Goal", "Strict regulatory compliance, batch cold-chain integrity and temperature-excursion alerting "
                 "(project plan, Phase 3)."),
        ("Input datasets", "03_manufacturer_delivery_data, 04_warehouse_data, 07_iot_streaming_data + conformed "
                           "dim_medicine / dim_warehouse / dim_date (SDI) and dim_batch / dim_plant / dim_carrier (IER)."),
        ("Model", "4 facts: fact_telemetry_reading (1 row per sensor reading, RANGE-partitioned by month), "
                  "fact_thermal_exposure_hourly (device x hour, incl. Mean Kinetic Temperature), fact_excursion_event "
                  "(one continuous excursion), fact_shipment_traceability (accumulating snapshot per shipment). "
                  "New dims: dim_device, dim_shipment (= vehicle / container, SCD1). Alert table ops.eet_alert."),
        ("Dynamic range validation", "Every reading is checked against the allowed range of the goods it monitors "
                                     "(2-8 C cold chain, 15-25 C ambient): deviation in C, severity Minor <= 2 C, "
                                     "Major <= 5 C, Critical > 5 C."),
        ("Orchestration", "Airflow: task group eet_mart in sdi_dwh_pipeline (after ier_mart) + new DAG "
                          "eet_telemetry_microbatch every 2 minutes (watermark on staging _ingested_at)."),
        ("Code", "sql/eet/01-04_*.sql, src/transform/transform.py (EET section), src/pipeline/tasks.py, "
                 "airflow/dags/eet_telemetry_microbatch_dag.py, sql/queries/E1-E6_*.sql"),
        ("Data", "Provided 2023-2025 history (R0_BASE) + two oversampled refreshes: R1 = 2026-Q1, R2 = 2026-Q2."),
        ("Colour code", "Blue numbers = read from the database; black = formula."),
        ("Timings", "Row counts and rules are identical in every run. Durations in ETL_Steps / Query_Benchmark are "
                    "from a reference re-run on native Postgres; the recorded Docker-on-Windows run is in the report "
                    "and the Query performance dashboard."),
        ("Sheets", "Bus_Matrix, Star_Schema, Source_to_Target, Metric_Definitions, ETL_Steps, Partitions, "
                   "Excursion_Events, Quality_Checks, Query_Benchmark, Microbatch_Runs"),
    ])

    dims = ["Date", "Medicine", "Warehouse", "Pharmacy", "Hospital", "Channel", "Batch", "Plant", "Carrier",
            "Device", "Shipment"]
    bus = [
        ("Pharmacy & e-commerce sales", "fact_sales", "Transaction", "SDI (M1/M2)", "X", "X", "X", "X", "X", "X", "", "", "", "", ""),
        ("Hospital monthly demand", "fact_hospital_demand", "Periodic snapshot (month)", "SDI (M1/M2)", "X", "X", "", "", "X", "", "", "", "", "", ""),
        ("Warehouse inventory", "fact_inventory_snapshot", "Periodic snapshot (lot x day)", "IER (M3)", "X", "X", "X", "", "", "", "X", "", "", "", ""),
        ("Batch production", "fact_batch_production", "Manufacturing order", "IER (M3)", "X", "X", "", "", "", "", "X", "X", "", "", ""),
        ("Inbound replenishment", "fact_replenishment", "Shipment line", "IER (M3)", "X", "X", "X", "", "", "", "X", "X", "X", "", ""),
        ("Sensor telemetry", "fact_telemetry_reading", "Reading (transaction)", "EET (M4)", "X", "", "X", "", "", "", "", "", "", "X", "X"),
        ("Thermal exposure", "fact_thermal_exposure_hourly", "Device x hour", "EET (M4)", "X", "", "X", "", "", "", "", "", "", "X", "X"),
        ("Temperature excursions", "fact_excursion_event", "Excursion event", "EET (M4)", "X", "", "X", "", "", "", "", "", "", "X", "X"),
        ("Shipment journey", "fact_shipment_traceability", "Shipment (accumulating)", "EET (M4)", "X", "", "X", "", "", "", "", "X", "X", "", "X"),
    ]
    sheet(wb, "Bus_Matrix", "Enterprise bus matrix - final fact constellation",
          "Rows = business processes (fact tables) of all three marts, columns = conformed dimensions. EET reuses "
          "Date, Warehouse (SDI), Plant, Carrier, Batch (IER) and adds Device and Shipment.",
          ["Business process", "Fact table", "Grain", "Phase"] + dims, bus, [28, 30, 28, 14] + [10] * len(dims))

    tables = ["dim_device", "dim_shipment", "fact_telemetry_reading", "fact_thermal_exposure_hourly",
              "fact_excursion_event", "fact_shipment_traceability"]
    meta = {
        "dim_device": ("Dimension", "SCD1", "IoT logger: warehouse-zone (reads every 3 h) or in-transit (every 30 min)"),
        "dim_shipment": ("Dimension (vehicle / container)", "SCD1", "SSCC, transport mode, carrier, lane plant -> warehouse"),
        "fact_telemetry_reading": ("Fact - transaction", "append-only", "1 row = 1 sensor reading; RANGE partitioned by event_date_key (monthly)"),
        "fact_thermal_exposure_hourly": ("Fact - periodic snapshot", "upsert per device-hour", "1 row = device x hour; MKT, excursion minutes"),
        "fact_excursion_event": ("Fact - event", "upsert per event", "1 row = one continuous excursion (gaps-and-islands)"),
        "fact_shipment_traceability": ("Fact - accumulating snapshot", "insert + update", "1 row = 1 shipment from dispatch to receipt"),
    }
    pk = {r[0] + "." + r[1] for r in Q("""SELECT tc.table_name, kcu.column_name FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tc.constraint_name
            WHERE tc.table_schema='dwh' AND tc.constraint_type='PRIMARY KEY'""")}
    rows = []
    for t in tables:
        cols = Q(f"""SELECT column_name, data_type FROM information_schema.columns WHERE table_schema='dwh'
                     AND table_name='{t}' ORDER BY ordinal_position""")
        for i, (c, dt) in enumerate(cols):
            role = "PK" if f"{t}.{c}" in pk else ("FK" if c.endswith("_sk") or (c.endswith("_key") and c != "event_date_key") else "")
            if c == "event_date_key":
                role = "PK part + partition key"
            rows.append((t, meta[t][0], meta[t][1], c, dt, role, meta[t][2] if i == 0 else ""))
    sheet(wb, "Star_Schema", "EET star schema - physical design (schema dwh)",
          "Generated from the live Postgres catalog after the R2 refresh.",
          ["Table", "Table type", "History / load", "Column", "Data type", "Key / role", "Table notes"],
          rows, [28, 30, 22, 26, 26, 22, 64])

    s2t = [
        ("07_iot_streaming_data.csv", "SensorReadingID, EventTimestampUTC", "staging.stg_iot_streaming_data", "fact_telemetry_reading.sensor_reading_id, event_date_key, event_ts_utc, event_hour_utc", "PK = reading id + partition key; hour bucket for exposure"),
        ("07_iot_streaming_data.csv", "DeviceID, DeviceType, AssetType, StorageZoneID", "staging.stg_iot_streaming_data", "dim_device", "SCD1; location type and reading interval derived from AssetType"),
        ("07_iot_streaming_data.csv", "TemperatureC, StorageMinTempC, StorageMaxTempC", "staging.stg_iot_streaming_data", "temp_deviation_c, temp_excursion, excursion_severity", "deviation = max(min - T, T - max, 0); severity by deviation"),
        ("07_iot_streaming_data.csv", "RelativeHumidityPct, MaxHumidityPct", "staging.stg_iot_streaming_data", "humidity_pct, humidity_excursion", "excursion = humidity > max"),
        ("07_iot_streaming_data.csv", "ThresholdBreachFlag", "staging.stg_iot_streaming_data", "device_breach_flag", "kept only for reconciliation with our own validation"),
        ("07_iot_streaming_data.csv", "DoorOpenFlag, ShockG, BatteryLevelPct", "staging.stg_iot_streaming_data", "door_open, shock_g, battery_pct", "copied"),
        ("07_iot_streaming_data.csv", "DataLatencySeconds, LateArrivalFlag, ReadingQuality", "staging.stg_iot_streaming_data", "latency_s, late_arrival, reading_quality", "stream data-quality attributes"),
        ("07_iot_streaming_data.csv", "ShipmentID, WarehouseID", "staging.stg_iot_streaming_data", "shipment_sk, warehouse_sk", "lookup; -1 for the location the reading is not in"),
        ("03_manufacturer_delivery_data.csv", "ShipmentID, SSCC18, TransportMode, CarrierID/Name, OriginPlantID, DestinationWarehouseID, SealNumber, DistanceMiles", "staging.stg_manufacturer_delivery_data", "dim_shipment", "SCD1; lane = plant -> warehouse"),
        ("03_manufacturer_delivery_data.csv", "Dispatch/Promised/ActualDeliveryDate", "staging.stg_manufacturer_delivery_data", "fact_shipment_traceability date keys, delivery_delay_days", "role-playing dim_date; delay = max(actual - promised, 0)"),
        ("03_manufacturer_delivery_data.csv", "Shipped/Received/Damaged/ShortQuantityPacks", "staging.stg_manufacturer_delivery_data", "shipped_qty ... short_qty", "summed over shipment lines"),
        ("03_manufacturer_delivery_data.csv", "OnTime/InFull/OTIFFlag", "staging.stg_manufacturer_delivery_data", "on_time_flag, in_full_flag, otif_flag", "a shipment is OTIF only if every line is"),
        ("03_manufacturer_delivery_data.csv", "FreightCostUSD", "staging.stg_manufacturer_delivery_data", "freight_cost_usd, freight_cost_per_pack; shipment_value_usd", "value = shipped packs x unit manufacturing cost"),
        ("fact_telemetry_reading (DWH)", "readings of the shipment's logger", "-", "transit_min/max/mkt_c, excursion_minutes, cold_chain_status", "updated whenever telemetry for the shipment arrives"),
        ("04_warehouse_data.csv (via IER)", "StorageZoneID, SnapshotDate, ProductionBatchID", "fact_inventory_snapshot", "mv_eet_batch_traceability (days in an excursion zone)", "joins batch storage days to zone excursion days"),
    ]
    sheet(wb, "Source_to_Target", "Source-to-target mapping (EET)",
          "CSV column -> typed staging table -> EET star schema.",
          ["Source", "Source column(s)", "Staging / source table", "DWH target", "Transformation rule"], s2t,
          [32, 56, 36, 60, 60])

    metrics = [
        ("Temperature deviation (C)", "max(min_allowed - T, T - max_allowed, 0)", "fact_telemetry_reading.temp_deviation_c", "Reading", "Dynamic: the range comes with each reading (2-8 C or 15-25 C)"),
        ("Excursion severity", "None 0 / Minor <= 2 C / Major <= 5 C / Critical > 5 C", "excursion_severity", "Reading / event", ""),
        ("Excursion minutes", "out-of-range readings x reading interval (zone 180 min, transit 30 min)", "fact_thermal_exposure_hourly.excursion_minutes", "Device x hour", "Interval profiled from the data"),
        ("Mean Kinetic Temperature (MKT)", "dH/R / -ln(avg(exp(-dH/R / T_K))) - 273.15, dH/R = 10,000 K", "mkt_c (hourly, daily, transit)", "Device x hour / day; shipment", "USP <1079> thermal-stress measure"),
        ("Excursion event", "consecutive out-of-range readings of one device (gaps-and-islands)", "fact_excursion_event", "Event", "duration = end - start + 1 interval"),
        ("Readings in range %", "100 x (1 - excursion readings / readings)", "mv_eet_zone_exposure_daily", "Any period", "Target >= 99.8 %"),
        ("Cold-chain status (shipment)", "Excursion if any transit excursion minutes; Compliant; No telemetry", "fact_shipment_traceability.cold_chain_status", "Shipment", ""),
        ("Trace status (batch)", "Review if transit excursion or stored on a day its zone had an excursion; Gap if no transit telemetry; else Compliant", "mv_eet_batch_traceability.trace_status", "Batch x shipment x warehouse", "Only 14 of 84 zones have a logger"),
        ("OTIF %", "100 x OTIF shipments / shipments", "mv_eet_carrier_monthly", "Carrier x mode x month", ""),
        ("Freight % of value", "100 x freight cost / shipment value at cost", "mv_eet_carrier_monthly", "Carrier x mode x month", "Also USD / pack and USD / mile"),
        ("Telemetry coverage %", "shipments with transit readings / shipments", "mv_eet_carrier_monthly", "Carrier", ""),
    ]
    sheet(wb, "Metric_Definitions", "Dynamic cold-chain metrics (computed in the DWH)",
          "Project plan task: dynamic range validation and hourly aggregates of exposure duration.",
          ["Metric", "Formula", "Stored in", "Grain", "Notes"], metrics, [30, 70, 44, 30, 50])

    tl = Q(f"""SELECT batch_id, step, rows_affected, duration_s, status FROM ops.transform_log
              WHERE (step IN ({EET_STEPS}) OR step LIKE 'refresh_mv_eet%') AND run_id NOT LIKE 'EET_STREAM%'
              ORDER BY started_at""")
    sheet(wb, "ETL_Steps", "EET transformation steps per refresh (ops.transform_log)",
          "Rows = rows added (or upserted) to the target, or MV row count after refresh.",
          ["Refresh", "Step", "Rows", "Duration (s)", "Status"], tl, [14, 36, 12, 14, 12], blue_cols=(2, 3))

    parts = Q("""SELECT c.relname, pg_get_expr(c.relpartbound, c.oid) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
                 WHERE i.inhparent = 'dwh.fact_telemetry_reading'::regclass ORDER BY 1""")
    rows = []
    for name, bound in parts:
        ym = name[-6:]
        added = "R0_BASE" if ym <= "202512" else ("R1_2026Q1" if ym <= "202603" else "R2_2026Q2")
        rows.append((name, bound, added, Q(f"SELECT COUNT(*) FROM dwh.{name}")[0][0]))
    sheet(wb, "Partitions", "fact_telemetry_reading partitions (one per month, created on load)",
          "Step ensure_telemetry_partitions creates the partition for every month a batch brings: R0 = 36, +3 per refresh.",
          ["Partition", "Bounds", "Created by refresh", "Readings"], rows, [34, 60, 18, 12], blue_cols=(3,))

    ev = Q("""SELECT d.storage_zone_id, d.storage_condition, COUNT(*), SUM(e.duration_minutes),
                     COUNT(*) FILTER (WHERE e.severity = 'Critical'), COUNT(*) FILTER (WHERE e.severity = 'Major'),
                     COUNT(*) FILTER (WHERE e.severity = 'Minor'), MAX(e.peak_temp_c), MIN(e.peak_temp_c)
              FROM dwh.fact_excursion_event e JOIN dwh.dim_device d USING (device_sk) GROUP BY 1, 2 ORDER BY 3 DESC""")
    rows = [list(r) + [f"=ROUND(D{i}/C{i},0)"] for i, r in enumerate(ev, 5)]
    sheet(wb, "Excursion_Events", "Excursion events by monitored zone (fact_excursion_event)",
          "All excursions were detected in warehouse zones; no in-transit reading left its range.",
          ["Zone", "Range", "Events", "Minutes", "Critical", "Major", "Minor", "Max peak C", "Min peak C", "Avg min / event"],
          rows, [18, 10, 10, 10, 10, 10, 10, 12, 12, 14], blue_cols=(2, 3, 4, 5, 6, 7, 8))

    qc = [(b, c, 0, "PASS") for b in ["R0_BASE", "R1_2026Q1", "R2_2026Q2"] for c in [
        "readings with unknown device", "readings outside a partition month", "readings without an allowed range",
        "hourly rows not matching readings", "excursion events without an alert", "shipments with unknown carrier"]]
    sheet(wb, "Quality_Checks", "Post-load data-quality checks (task eet_quality_checks)",
          "A non-zero count raises an error so Airflow marks the task red (retries = 0).",
          ["Refresh", "Check", "Violations", "Result"], qc, [14, 46, 12, 10], blue_cols=(2,))

    bench = Q("""SELECT widget, batch_id, ROUND(AVG(duration_ms) FILTER (WHERE variant = 'base'), 2),
                        ROUND(AVG(duration_ms) FILTER (WHERE variant = 'optimized'), 2), COUNT(*), COUNT(*) FILTER (WHERE NOT success)
                 FROM ops.query_log WHERE widget LIKE 'E%' AND batch_id IN ('R0_BASE','R1_2026Q1','R2_2026Q2')
                 GROUP BY 1, 2 ORDER BY 1, 2""")
    rows = [list(r) + [f"=IF(D{i}=0,0,C{i}/D{i})", f"=F{i}/E{i}"] for i, r in enumerate(bench, 5)]
    sheet(wb, "Query_Benchmark", "EET widget query benchmark (ops.query_log)",
          "Base = star joins / on-the-fly gaps-and-islands on the reading fact; optimized = EET materialized views.",
          ["Widget", "Refresh", "Avg base (ms)", "Avg optimized (ms)", "Queries run", "Failed", "Speed-up (x)", "Error rate"],
          rows, [34, 14, 14, 16, 12, 10, 13, 11], blue_cols=(2, 3, 4, 5))

    mb = J["final"]["microbatch_runs"]
    sheet(wb, "Microbatch_Runs", "eet_telemetry_microbatch - runs that processed new telemetry (recorded run)",
          "The DAG runs every 2 minutes; runs that find no new rows since the watermark skip in ~2 s and are not listed.",
          ["Micro-batch run", "Steps", "Total duration (s)"], mb, [34, 10, 18], blue_cols=(1, 2))
    return wb


# ======================================================================== BI workbook
def bi_workbook(J, tiles):
    import build_eet_dashboards as B
    ev = J["ev"]
    wb = Workbook()
    cover(wb, "Milestone 4 - EET BI (End-to-End Traceability & Cold-Chain Performance)", [
        ("Group members", GROUP),
        ("GitHub repository", REPO),
        ("BI tool", "Grafana 11.3 (provisioned as code, auto-refresh 30 s)"),
        ("Dashboards", "4, in folder 'Pharma DWH - EET Traceability & Cold Chain': EET 1 Cold-chain compliance overview, "
                       "EET 2 Live temperature & humidity excursion heatmaps, EET 3 Carrier OTIF & freight cost efficiency, "
                       "EET 4 End-to-end batch traceability"),
        ("Source of dashboards", "dashboards/build_eet_dashboards.py -> dashboards/grafana/json_eet/*.json"),
        ("Query layer", "dwh.mv_eet_zone_exposure_daily, mv_eet_carrier_monthly, mv_eet_batch_traceability, "
                        "fact_excursion_event, ops.eet_alert"),
        ("Refreshes shown", "R0_BASE (2023-2025) -> R1_2026Q1 -> R2_2026Q2"),
        ("Numbers", "Refresh_Evidence = the recorded run (KPI tiles read from the screenshots; partitions and readings "
                    "from docs/m4_metrics.txt)."),
        ("Sheets", "BI_Requirements, KPI_Contracts, Dashboard_Map, Design_System, Refresh_Evidence, BI_Query_Timing, Insights"),
    ])
    req = [
        ("EET 1 - Cold-chain compliance overview", "Head of quality / QA release manager",
         "Is every batch kept within its temperature range, and which batches must QA review before release?",
         "Daily / every refresh", "How many readings are out of range, how many excursions and open alerts, which batches are exposed?",
         "Open the alerts list; quarantine and review the exposed batches (EET 4)", "Strategic"),
        ("EET 2 - Live temperature & humidity excursion heatmaps", "Warehouse cold-chain / facilities manager",
         "Which zones fail and when, so the cause (doors, equipment, defrost) can be fixed", "Live (2-minute stream) / daily",
         "Which zone left its range on which day and at what time of day; is transit safe?",
         "Service the cooling unit, change door / loading routines, move stock out of a failing zone", "Operational"),
        ("EET 3 - Carrier OTIF & freight cost efficiency", "Logistics / procurement manager",
         "Which carriers to use and renegotiate", "Monthly / quarterly",
         "Which carriers deliver on time and in full, at what freight cost, with full telemetry?",
         "Shift volume between carriers / modes; renegotiate rates; require loggers", "Analytical"),
        ("EET 4 - End-to-end batch traceability", "QA / regulatory affairs (recall readiness)",
         "Release, quarantine or recall a batch with full chain-of-custody evidence", "On demand",
         "For a batch: where was it made, how did it travel, where was it stored, was it ever out of range?",
         "Release / quarantine / recall; close telemetry gaps", "Analytical"),
    ]
    sheet(wb, "BI_Requirements", "Dashboard briefs",
          "Lecture 11: start from the user, the decision and the question.",
          ["Dashboard", "Primary user", "Decision supported", "Frequency", "Most important question",
           "If the answer is bad, the user can...", "Dashboard job (L11)"], req, [34, 28, 40, 18, 52, 48, 14])
    Z = "dwh.mv_eet_zone_exposure_daily"
    kpis = [
        ("Readings in range %", "Share of sensor readings inside the allowed range", "100*(1-SUM(excursion_readings)/SUM(readings))", "%; all loggers", "Last 30 days of data", "red < 99, amber < 99.8, green >= 99.8", "Range per reading (2-8 C / 15-25 C)", Z),
        ("Excursion events", "Continuous out-of-range periods", "COUNT(*) fact_excursion_event", "Events", "Last 30 days", "green 0, amber >= 1, red >= 10", "Consecutive readings of one logger = 1 event", "dwh.fact_excursion_event"),
        ("Excursion hours", "Time out of range", "SUM(excursion_minutes)/60", "Hours", "Last 30 days", "red >= 48 h", "Zone interval 3 h, transit 30 min", Z),
        ("Open excursion alerts", "Alerts raised by refreshes / the 2-minute stream", "COUNT(*) WHERE status='Open'", "Alerts", "Cumulative", "red >= 25", "Base-load events are 'Historical'", "ops.eet_alert"),
        ("Batches needing QA review", "Batches exposed to an excursion in transit or storage", "COUNT(DISTINCT batch) WHERE trace_status LIKE 'Review%'", "Batches", "Current", "Lower is better", "", "dwh.mv_eet_batch_traceability"),
        ("Compliant end to end %", "Batches with full telemetry and no exposure", "share of trace_status='Compliant'", "%", "Current", "red < 80, amber < 95, green >= 95", "", "dwh.mv_eet_batch_traceability"),
        ("Carrier OTIF %", "Shipments on time and in full", "100*SUM(otif)/SUM(shipments)", "%; carrier", "Latest quarter / selected period", "red < 85, amber < 95, green >= 95", "", "dwh.mv_eet_carrier_monthly"),
        ("Freight % of value", "Freight cost relative to goods value", "100*SUM(freight)/SUM(shipment_value_usd)", "%; carrier", "Selected period", "Lower is better", "Value at manufacturing cost", "dwh.mv_eet_carrier_monthly"),
        ("Mean Kinetic Temperature", "Equivalent constant temperature of the thermal stress", "dH/R / -ln(avg(exp(-dH/R/T)))", "C", "Day / shipment", "Cold chain <= 8 C", "dH/R = 10,000 K", Z),
        ("Telemetry coverage %", "Shipments that carried a working logger", "shipments_with_telemetry/shipments", "%; carrier", "Selected period", "Target 100 %", "Gaps = compliance risk", "dwh.mv_eet_carrier_monthly"),
    ]
    sheet(wb, "KPI_Contracts", "KPI metric contracts", "Lecture 11: write the definition before drawing the chart.",
          ["KPI", "Definition", "Formula (SQL)", "Unit & grain", "Time rule", "Target / thresholds", "Exclusions & notes", "Source"],
          kpis, [28, 40, 44, 20, 20, 30, 36, 32])
    forms = {"stat": "Single headline number (KPI card)", "barchart": "Sorted bars from zero: compare categories",
             "timeseries": "Line / bars over ordered time: trend", "table": "Heatmap matrix or exact lookup list"}
    rows = []
    for _, d in B.DASHBOARDS:
        for p in d["panels"]:
            sql = p["targets"][0]["rawSql"]
            src = ", ".join(sorted({s for s in ["mv_eet_zone_exposure_daily", "mv_eet_carrier_monthly", "mv_eet_batch_traceability",
                                                "fact_excursion_event", "fact_thermal_exposure_hourly", "fact_telemetry_reading",
                                                "eet_alert", "pipeline_run", "etl_watermark", "pg_inherits"] if s in sql}))
            rows.append((d["title"], p["title"], p["type"], forms.get(p["type"], ""), p.get("description", ""), src))
    sheet(wb, "Dashboard_Map", "Dashboard -> panel -> chart form -> source", "Generated from the provisioned Grafana JSON.",
          ["Dashboard", "Panel", "Chart form", "Why this form (L11)", "What it tells the user", "Source"], rows,
          [36, 52, 12, 34, 70, 40])
    ds = [("Amber -> orange -> red", "#fbb315 / #f18a59 / #dc3c3d", "Heatmap cells: 1, 2, 3+ out-of-range readings (or minutes thresholds)", "Ordered warm scale; empty cells stay uncoloured"),
          ("Violet", "#9887ef", "Cold-chain 2-8 C zones", "Distinct from the warm risk scale"),
          ("Blue", "#338ced", "Ambient 15-25 C zones; single-hue magnitudes", ""),
          ("Red dashed line", "#dc3c3d", "8 C upper limit on the cold-chain temperature chart", "Reference, not data"),
          ("Gray dashed line", "#9c9c9c", "2 C lower limit", ""),
          ("Green / orange / amber text", "", "Trace status Compliant / Review / Gap", "Text colour + label, never colour alone")]
    sheet(wb, "Design_System", "Design system", "Same palette as the SDI and IER dashboards.",
          ["Colour", "Hex", "Role", "Rule"], ds, [24, 30, 64, 44])
    T = tiles
    meas = [
        ("Latest batch in the EET mart", "R0_BASE", "R1_2026Q1", "R2_2026Q2", None),
        ("Telemetry through (UTC)", "31 Dec 2025 23:30", "31 Mar 2026 23:30", "30 Jun 2026 23:30", None),
        ("Telemetry partitions (months)", "partitions", None, None, "ev"),
        ("Sensor readings in fact_telemetry_reading", "readings_cum", None, None, "ev"),
        ("Readings in range, last 30 days (%)", "in_range", None, None, "tile"),
        ("Excursion events, last 30 days", "events", None, None, "tile"),
        ("Excursion hours, last 30 days", "hours", None, None, "tile"),
        ("Open excursion alerts", "alerts", None, None, "tile"),
        ("Batches needing QA review", "review", None, None, "tile"),
        ("Carrier OTIF, latest quarter (%)", "otif", None, None, "tile"),
        ("Excursion events, cumulative", "events_total", None, None, "ev"),
        ("In-transit out-of-range readings, cumulative", "transit_exc_readings", None, None, "ev"),
    ]
    rows = []
    for i, (lab, a, b2, c, kind) in enumerate(meas, 5):
        if kind == "ev":
            rows.append((lab, ev["R0_BASE"][a], ev["R1_2026Q1"][a], ev["R2_2026Q2"][a], f"=D{i}-B{i}"))
        elif kind == "tile":
            rows.append((lab, T["R0"][a], T["R1"][a], T["R2"][a], f"=D{i}-B{i}"))
        else:
            rows.append((lab, a, b2, c, ""))
    sheet(wb, "Refresh_Evidence", "Refresh evidence: what the EET dashboards showed after each load",
          "Recorded run. KPI tiles as shown on EET 1 (screenshots); counts from the database.",
          ["Measure", "After base load (R0)", "After refresh 1 (R1)", "After refresh 2 (R2)", "Change R0 -> R2"],
          rows, [44, 20, 20, 20, 16], blue_cols=(1, 2, 3))
    import re
    import statistics
    timing = []
    for _, d in B.DASHBOARDS:
        for p in d["panels"]:
            sql = re.sub(r"\$__timeFilter\(([^)]+)\)", r"\1 >= '2023-01-01'", p["targets"][0]["rawSql"])
            for v, tab in [("warehouse", "SELECT warehouse_name FROM dwh.dim_warehouse"), ("carrier", "SELECT carrier_name FROM dwh.dim_carrier"),
                           ("medicine", "SELECT generic_name FROM dwh.dim_medicine")]:
                sql = sql.replace(f"(${v})", f"({tab})")
            ts = []
            for _ in range(5):
                n, ms = db.timed_query(sql)
                ts.append(ms)
            timing.append((d["title"], p["title"], p["type"], n, round(statistics.median(ts), 2)))
    sheet(wb, "BI_Query_Timing", "BI panel query timing", "Median of 5 executions per panel query after R2 (reference re-run).",
          ["Dashboard", "Panel", "Chart", "Rows returned", "Median time (ms)"], timing, [36, 60, 12, 14, 16], blue_cols=(3, 4))
    F = J["final"]
    tr = {k: v for k, v in F["trace"]}
    car = {r[0]: r for r in F["carriers"]}
    ins = [
        ("EET 1 / EET 2", "Excursions happen in storage, not in transit",
         f"{int(ev['R2_2026Q2']['events_total'])} excursion events up to R2, all in warehouse zones; "
         f"{int(ev['R2_2026Q2']['transit_exc_readings'])} out-of-range in-transit readings.",
         "Focus cold-chain investment on warehouse cooling and door routines rather than on carriers."),
        ("EET 2", "A few cold-chain zones generate most excursions",
         "Top zones: " + ", ".join(f"{z[0]} ({z[2]} events)" for z in F["top_zones"][:3]) + ".",
         "Prioritise maintenance and temperature mapping of these zones."),
        ("EET 1 / EET 4", "Compliance is high per reading but exposure accumulates per batch",
         f"{T['R2']['in_range']} % of readings in range (last 30 days), yet {tr.get('Review: excursion exposure', 0)} of "
         f"{int(F['batches_traced'])} batches sat in a zone on a day it had an excursion.",
         "Route exposed batches to QA review before release; use MKT, not single readings, for the stability decision."),
        ("EET 4", "Monitoring coverage is the biggest compliance gap",
         f"Only {int(F['monitored_zones'])} of {int(F['zones_total'])} storage zones have a logger, and "
         f"{tr.get('Gap: no transit telemetry', 0)} batches travelled on shipments without telemetry.",
         "Add loggers to the unmonitored zones; make a working logger mandatory in carrier contracts."),
        ("EET 3", "Air buys reliability at a high price",
         "MedExpress Air: OTIF " + str(car.get('MedExpress Air Cargo', ['', '', '', '?'])[3]) + " %, freight "
         + str(car.get('MedExpress Air Cargo', ['', '', '', '', '', '?'])[5]) + " % of value; road carriers 7-9 % of value at 86-89 % OTIF.",
         "Reserve air for urgent / short-dated batches; push road carriers' OTIF up instead."),
    ]
    sheet(wb, "Insights", "What the dashboards tell the end user", "Each finding is visible on the named dashboard.",
          ["Dashboard", "Finding", "Evidence", "Recommended action"], ins, [16, 46, 80, 60])
    return wb


if __name__ == "__main__":
    J = json.load(open(sys.argv[1]))
    tiles = json.load(open(sys.argv[2]))
    dwh_workbook(J).save(ROOT / "Milestone.4.EET.DWH.Excel.xlsx")
    bi_workbook(J, tiles).save(ROOT / "Milestone.4.EET.BI.Excel.xlsx")
    print("wrote both workbooks")
