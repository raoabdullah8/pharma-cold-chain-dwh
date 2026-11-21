# Milestone.1.SDI.DWH.Video: script (5 minutes max)

Record your screen with voice-over. Split the parts between members if you like.

| Time | Show on screen | Say (roughly) |
|---|---|---|
| 0:00–0:30 | README on GitHub, then the architecture diagram (report page 1) | "This is our Milestone 1, the Sales & Demand Intelligence mart. Data is generated, lands in a folder, a file-watcher picks it up, Airflow ingests it into Postgres staging, builds a star schema and runs optimised queries. Every step is measured on four dashboards." |
| 0:30–1:15 | Airflow UI: `pharma_oversampling` and `sdi_dwh_pipeline` graph views | "Two DAGs. The first generates one quarter of new data for all 7 files. The second waits for the landing manifest, loads master data first, then the other files in parallel, streams the IoT telemetry, builds dimensions and facts, refreshes materialized views, then benchmarks queries and captures storage metrics." |
| 1:15–2:00 | `src/generator/oversample.py` and `data/oversampled/R1_2026Q1/generation_stats…json` | "Each refresh equals the same quarter last year plus 6% growth, so seasonality is kept. Rows are cloned from real 2025 records, with lineage from batch to shipment, lot and sale. We also plant 0.4% bad rows on purpose." |
| 2:00–2:45 | Trigger `pharma_oversampling` with `{"refresh": "R2"}`, then show the landing folder and the watcher log | "The manifest lands, the watcher triggers the pipeline… here the stream consumer commits micro-batches of 500." |
| 2:45–3:30 | Grafana: Batch ingestion, then Streaming dashboards, refreshed after the run | "Sales takes longest to load, success rate is 100%, and every bad row was quarantined, matching exactly what we injected. The stream runs at about 1,000 events per second with around 250 ms latency." |
| 3:30–4:15 | Grafana: Storage and Query dashboards; Excel sheet Query_Benchmark | "Row counts grow after every refresh because history is kept, and coverage runs from January 2023 to June 2026 with no gaps. The base star joins take up to 400 ms; served from materialized views they take about 5 ms." |
| 4:15–4:50 | Excel sheets Star_Schema and Bus_Matrix; psql showing MED012 with 3 versions in `dim_medicine` | "Two facts share conformed dimensions. Medicine is SCD Type 2: when a price changes, old sales keep the old price. Here is MED012 with three versions." |
| 4:50–5:00 | GitHub repository | "Code, Excel, report and the oversampled data are all in the repository. Thank you." |

Tip: run the base load before recording, so the live part only shows refresh R2 (about 2 minutes).
