# Pharma Cold Chain DWH + BI — Phase 1: Sales & Demand Intelligence (SDI), Phase 2: Inventory, Expiry & Replenishment (IER)

Intelligent Data Architectures, Fall 2026

## Group members

| Name | Roll number | GitHub |
|---|---|---|
| Rao Abdullah | 29006 | [raoabdullah8](https://github.com/raoabdullah8) |
| Mustafa Ghani | 29281 | [Mustafa-nox123](https://github.com/Mustafa-nox123) |

## Milestone 1 deliverables

| Deliverable | Where |
|---|---|
| Project report (PDF, 5 pages) | [`Milestone.1.SDI.DWH.Report.pdf`](Milestone.1.SDI.DWH.Report.pdf) |
| Excel file | [`Milestone.1.SDI.DWH.Excel.xlsx`](Milestone.1.SDI.DWH.Excel.xlsx) |
| Demo video (max 5 min) | `Milestone.1.SDI.DWH.Video.mp4` in the shared Google Drive folder: [https://drive.google.com/drive/folders/1PfKjvEZmVGX5ip7tFsEGPkSEFe8jnQ4w](https://drive.google.com/drive/folders/1PfKjvEZmVGX5ip7tFsEGPkSEFe8jnQ4w) (script: [`docs/video_script.md`](docs/video_script.md)) |
| All code (Airflow etc.) | `airflow/dags`, `src`, `sql`, `dashboards` |
| Oversampled data + data dictionary | [`data/oversampled/`](data/oversampled) and its [`DATA_DICTIONARY.md`](data/oversampled/DATA_DICTIONARY.md) |

## Milestone 2 (SDI BI) deliverables

| Deliverable | Where |
|---|---|
| Project report (PDF, 4 pages) | [`Milestone.1.SDI.BI.Report.pdf`](Milestone.1.SDI.BI.Report.pdf) (editable: [`docs/Milestone.1.SDI.BI.Report.docx`](docs/Milestone.1.SDI.BI.Report.docx)) |
| Excel file | [`Milestone.1.SDI.BI.Excel.xlsx`](Milestone.1.SDI.BI.Excel.xlsx) |
| Demo video (max 5 min, DWH + dashboards refreshed twice) | `Milestone.2.SDI.BI.Video.mp4` in the shared Google Drive folder: [https://drive.google.com/drive/folders/1PfKjvEZmVGX5ip7tFsEGPkSEFe8jnQ4w](https://drive.google.com/drive/folders/1PfKjvEZmVGX5ip7tFsEGPkSEFe8jnQ4w) |
| BI dashboards (code) | [`dashboards/build_bi_dashboards.py`](dashboards/build_bi_dashboards.py) → [`dashboards/grafana/json_bi/`](dashboards/grafana/json_bi) |

**4 Grafana BI dashboards** (folder *Pharma DWH - SDI Business Intelligence*, provisioned by docker-compose, auto-refresh 30 s, all reading the materialized-view query layer):

| Dashboard | Question it answers |
|---|---|
| SDI 1 – Executive overview | Is the latest quarter on track vs the same quarter last year, and where should we intervene? |
| SDI 2 – Channel revenue & margin | Which channels (Retail / Hospital / E-commerce) and therapeutic categories drive revenue and margin? |
| SDI 3 – Hospital forecast vs actual & unfulfilled demand | How biased are hospital forecasts, and where is demand going unfulfilled? |
| SDI 4 – Fast vs slow movers | Which medicines move fastest/slowest, and which slow movers are cold-chain? |

Every dashboard shows last refresh, latest batch and data-through at the top, so each refresh (R0 → R1 → R2) is visible.
Tip: Grafana pauses auto-refresh in background tabs — press F5 on a dashboard before presenting it.

## Milestone 3 (IER: Inventory, Expiry & Replenishment) deliverables

| Deliverable | Where |
|---|---|
| Project report (PDF, 5 pages) | [`Milestone.3.Report.pdf`](Milestone.3.Report.pdf) (editable: [`docs/Milestone.3.Report.docx`](docs/Milestone.3.Report.docx)) |
| Excel files | [`Milestone.3.IER.DWH.Excel.xlsx`](Milestone.3.IER.DWH.Excel.xlsx), [`Milestone.3.IER.BI.Excel.xlsx`](Milestone.3.IER.BI.Excel.xlsx) (built by [`docs/build_m3_excel.py`](docs/build_m3_excel.py)) |
| Demo video (max 5 min, DWH + dashboards refreshed twice) | `Milestone.3.IER.DWH.BI.Video.mp4` in the shared Google Drive folder (recording guide: [`docs/M3_VIDEO_GUIDE.md`](docs/M3_VIDEO_GUIDE.md)) |
| IER star schema + loads | [`sql/ier/`](sql/ier) (schema, dimension loads, fact loads, materialized views) |
| Airflow | `ier_mart` task group in [`sdi_dwh_pipeline_dag.py`](airflow/dags/sdi_dwh_pipeline_dag.py) + new [`ier_daily_snapshot_dag.py`](airflow/dags/ier_daily_snapshot_dag.py) (@daily) |
| Widget queries | `sql/queries/I1-I6_*.{base,optimized}.sql` |
| BI dashboards (code) | [`dashboards/build_ier_dashboards.py`](dashboards/build_ier_dashboards.py) -> [`dashboards/grafana/json_ier/`](dashboards/grafana/json_ier) |

**IER model.** `fact_inventory_snapshot` (lot x day, RANGE-partitioned by SnapshotDate, one partition per month,
created on load), `fact_batch_production` (manufacturing order), `fact_replenishment` (inbound shipment line);
new dimensions `dim_batch`, `dim_plant`, `dim_carrier` (SCD1) and `dim_inventory_profile` (junk); conformed
`dim_medicine` (+ Type-1 replenishment policy columns), `dim_warehouse`, `dim_date` shared with SDI.
Metrics computed in the DWH: Days Remaining Shelf Life + expiry buckets + value at risk, Days of Cover,
Stockout Risk %, stock status (Stockout / Critical / Below safety stock / Healthy / Overstock), FEFO Compliance %,
FEFO skip-lot check, OTIF %, order-to-receipt days.

**4 Grafana BI dashboards** (folder *Pharma DWH - IER Business Intelligence*):

| Dashboard | Question it answers |
|---|---|
| IER 1 - Executive overview | Is inventory healthy: no stockouts, no excess, no expiry waste? |
| IER 2 - Regional stockout vs overstock monitor | Which warehouses and medicines are about to stock out, and where is excess stock? |
| IER 3 - Near-expiry risk matrix | How much stock expires in 30/60/90 days, where, and what is it worth? |
| IER 4 - FEFO compliance & replenishment | Are warehouses picking First-Expired-First-Out, and is replenishment on time? |

Recorded run: R0 base -> R1 (2026-Q1) -> R2 (2026-Q2); snapshot partitions 36 -> 39 -> 42; 135,319 snapshot rows
after R2; IER widget queries ~3-4 ms on the materialized views vs ~330-460 ms as star joins (Docker on Windows).

> **Raw data warning:** if `data/raw/05_pharmacy_sales_data.csv` was ever opened in Excel, its dates and GS1 codes
> are corrupted and every sales row is rejected. Repair it once with
> `python scripts/repair_excel_csv.py data/raw/05_pharmacy_sales_data.csv` (see `docs/M3_VIDEO_GUIDE.md`).

## What the pipeline does

```
oversampling DAG ─► data/landing (CSVs + _READY manifest) ─► file-watcher / sensor
   ─► ingestion: 6 files batch (validate ► COPY), IoT telemetry streamed in micro-batches
   ─► staging (Postgres, append-only ODS) ─► SDI star schema (SCD2/SCD1/junk/role-playing dims,
      2 facts) ─► materialized views ─► 7 dashboard queries
   ─► IER mart (3 facts, monthly snapshot partitions) ─► 4 snapshot-layer MVs ─► 6 widget queries
ier_daily_snapshot DAG (@daily) ─► re-derives stockout risk / expiry / FEFO metrics + quality checks
every layer ─► ops schema ─► 4 Grafana dashboards (batch, streaming, storage, query)
```

Results of the recorded run: base load (2023–2025) followed by refresh R1 = 2026-Q1 and refresh R2 = 2026-Q2. After R2 the mart holds 637,976 sales and 31,734 hospital-demand rows. All 855 injected bad rows were quarantined. Optimised widget queries average 5 ms, against 186 ms for the plain star joins.

## Repository layout

```
airflow/dags/            pharma_oversampling_dag.py, sdi_dwh_pipeline_dag.py
src/generator/           oversample.py         – synthetic data for all 7 files
src/ingestion/           file_watcher.py, batch_loader.py, stream_simulator.py, validate.py
src/transform/           transform.py          – runs sql/dwh step by step, logs to ops
src/query/               benchmark.py          – times every widget query
src/pipeline/            config, db, schemas, tasks, storage_metrics
sql/staging, sql/dwh     DDL + load SQL (star schema, SCD2, materialized views)
sql/ier/                 IER mart: schema, dimension + fact loads, snapshot-layer materialized views
scripts/                 repair_excel_csv.py - restores an Excel-damaged source CSV
sql/queries/             7 widgets x {base, optimized}
dashboards/grafana/      provisioned Grafana dashboards (JSON) + datasource
dashboards/png/          rendered dashboards used in the report
data/oversampled/        R1_2026Q1/, R2_2026Q2/, DATA_DICTIONARY.md
run_local.py             same task chain without Airflow
docker-compose.yml       Postgres + Airflow + Grafana + file-watcher
```

## How to run

```bash
# 1. copy the 7 provided CSVs into data/raw/   (not committed: about 330 MB)
docker compose up -d                      # Airflow :8080 (airflow/airflow), Grafana :3000 (admin/admin)
docker compose exec airflow python /opt/project/run_local.py --init

# 2. base load: publish the provided files to the landing zone; the watcher triggers sdi_dwh_pipeline
docker compose exec airflow python -c "from src.pipeline import tasks; tasks.publish_base_history()"

# 3. refreshes: trigger pharma_oversampling with conf {"refresh": "R1"}, then {"refresh": "R2"}
```

Without Docker (Postgres 16 running locally): `pip install -r requirements.txt`, then
`python run_local.py --init` followed by `python run_local.py --batch R0`, `--batch R1`, `--batch R2`.
