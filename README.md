# Pharma Cold Chain DWH + BI — Phase 1: Sales & Demand Intelligence (SDI)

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

## What the pipeline does

```
oversampling DAG ─► data/landing (CSVs + _READY manifest) ─► file-watcher / sensor
   ─► ingestion: 6 files batch (validate ► COPY), IoT telemetry streamed in micro-batches
   ─► staging (Postgres, append-only ODS) ─► SDI star schema (SCD2/SCD1/junk/role-playing dims,
      2 facts) ─► materialized views ─► 7 dashboard queries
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
