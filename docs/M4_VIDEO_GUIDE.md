# Milestone 4 video: instructions + script (for Rao)

**File name:** `Milestone.4.EET.DWH.BI.Video.mp4`
**Professor's rule:** max **5 minutes**, explain what we did, and show **the DWH and the dashboards refreshed twice**
(base load R0 → refresh R1 → refresh R2).
**When done:** upload to our shared Google Drive folder and push the link (step 6).

Same procedure as the M3 video. Plan ~45 minutes; keep the laptop **plugged in**.

---

## 0. What M4 is, so you can explain it

- **Goal (project plan Phase 3, End-to-End Traceability):** strict regulatory compliance, cold-chain integrity
  for every batch, and alerts when temperatures go out of range.
- **Data:** `07_iot_streaming_data` (336K sensor readings: 24 warehouse-zone loggers read every 3 h, 960 in-transit
  loggers read every 30 min), `03_manufacturer_delivery_data`, `04_warehouse_data` + all dimensions from the
  SDI and IER marts. This completes the **fact constellation**.
- **DWH (`sql/eet/`):** 4 facts
  - `fact_telemetry_reading`: every reading, **partitioned by month**, with **dynamic range validation**: each
    reading is checked against the range of the goods it monitors (2-8 °C cold chain / 15-25 °C ambient), giving a
    deviation and a severity (Minor ≤ 2 °C, Major ≤ 5 °C, Critical > 5 °C)
  - `fact_thermal_exposure_hourly`: per logger per hour: min/max/avg and **Mean Kinetic Temperature**, minutes out of range
  - `fact_excursion_event`: consecutive out-of-range readings merged into **one incident** (start, end, peak)
  - `fact_shipment_traceability`: one row per shipment: OTIF, freight cost, temperature during transit
  - new dims `dim_device`, `dim_shipment` (the vehicle / container); alerts in `ops.eet_alert`
- **Airflow:** new task group **`eet_mart`** in `sdi_dwh_pipeline` + new DAG **`eet_telemetry_microbatch`** that
  runs **every 2 minutes** (the plan's "high-frequency 1-5 min" requirement).
- **Grafana:** folder **Pharma DWH - EET Traceability & Cold Chain**, 4 dashboards (EET 1-4).

---

## 1. Setup (before recording)

```powershell
cd C:\path\to\pharma-cold-chain-dwh
git pull
```
The 7 raw CSVs must be in `data\raw\`, with the **repaired** `05_pharmacy_sales_data.csv` (same file as for M3).

Start Docker Desktop, then:
```powershell
docker compose down -v
docker compose up -d
```
Wait ~30 s (postgres **Healthy**), then:
```powershell
docker compose exec airflow python /opt/project/run_local.py --init
docker compose exec airflow python -c "from src.pipeline import tasks; tasks.publish_base_history()"
```
- Airflow http://localhost:8080 (airflow / airflow), Grafana http://localhost:3000 (admin / admin).
- **R0 takes ~15 minutes** (now three marts). Wait for an all-green `sdi_dwh_pipeline` column, including `eet_mart`.
- Check EET 1: **R0_BASE · 31 Dec 2025 23:30 · 36**.

**Gotchas (same as M3):** never trigger refreshes with the ▶ button (it ignores the config, so you get R1 again);
reload dashboards with **Ctrl + R**.

Open these tabs: Airflow DAG list, `sdi_dwh_pipeline` → Grid, `eet_telemetry_microbatch` → Grid, EET 1-4,
Data Engineering → Streaming + Query performance, PowerShell.

## 2. Refresh commands
```powershell
docker compose exec airflow airflow dags trigger pharma_oversampling --conf '{\"refresh\": \"R1\"}'
docker compose exec airflow airflow dags trigger pharma_oversampling --conf '{\"refresh\": \"R2\"}'
```
Each: `pharma_oversampling` ~3 min, then `sdi_dwh_pipeline` ~5 min. Wait for the all-green column, then Ctrl + R.

## 3. What must visibly change

| EET 1 top strip | After R0 | After R1 | After R2 |
|---|---|---|---|
| Latest batch in the EET mart | R0_BASE | R1_2026Q1 | R2_2026Q2 |
| Telemetry through (UTC) | 31 Dec 2025 23:30 | 31 Mar 2026 23:30 | 30 Jun 2026 23:30 |
| Telemetry partitions | 36 | 39 | 42 |

Our run (yours can differ slightly; read what is on your screen):

| EET 1 tile | R0 | R1 | R2 |
|---|---|---|---|
| Readings in range (30 d) | 99.85 % | 99.64 % | 99.63 % |
| Excursion events (30 d) | 13 | 29 | 25 |
| Open excursion alerts | 0 | 74 | 131 |
| Batches needing QA review | 113 | 117 | 126 |
| Carrier OTIF (latest quarter) | 89.3 % | 84.4 % | 96.6 % |

Also: `eet_telemetry_microbatch` gets a **green** run right after each refresh (the others are pink = nothing new).

---

## 4. Recording script (aim 4:30, max 5:00)

**0:00-0:25 | Intro (EET 1, R0)**
"This is Milestone 4: the End-to-End Traceability data mart and its BI dashboards. The goal is regulatory
compliance: every batch must stay within its temperature range from the plant to the warehouse, and we must alert
when it does not. It uses the IoT sensor stream, the shipment file and the warehouse file, and reuses every
dimension from our Sales and Inventory marts, which completes the fact constellation. Right now we have the
2023-2025 base: 36 monthly partitions of telemetry, zero open alerts."

**0:25-0:35 | Trigger R1 (PowerShell)** "Refresh 1 generates 2026-Q1 and drops it in the landing zone."

**0:35-1:30 | The DWH while R1 runs (Airflow: `sdi_dwh_pipeline` Graph/Grid, open `eet_mart`)**
"After the Inventory mart, the `eet_mart` group loads the device and shipment dimensions, then four facts. Every
sensor reading is validated against the range of the goods it monitors, two to eight degrees for cold chain, fifteen
to twenty-five for ambient, and gets a deviation and a severity. Readings roll up into an hourly exposure table with
Mean Kinetic Temperature; consecutive out-of-range readings become one excursion event, and each event raises an
alert. The shipment fact tracks every shipment from dispatch to receipt with on-time-in-full and freight cost."
Open `eet_telemetry_microbatch`: "And this DAG runs every two minutes. It processes the sensor stream
micro-batch by micro-batch using a watermark. Pink runs found nothing new; when the refresh streams new readings,
a run turns green."

**1:30-2:10 | After R1 (EET 1, Ctrl + R)**
"Now R1_2026Q1, telemetry through 31 March 2026, 39 partitions. The refresh detected new excursions, so there are
now 74 open alerts, listed here with location, duration, peak temperature and severity." Show
`eet_telemetry_microbatch` with its new green run.

**2:10-2:20 | Trigger R2 (PowerShell).**

**2:20-3:50 | Walk the dashboards while R2 runs**
- **EET 2, excursion heatmaps:** "Rows are monitored zones, columns the last 14 days: coloured cells are days a zone
  left its range. The second matrix shows the time of day; the transit table shows that no in-transit reading left
  its range, so all excursions happen in storage. The line chart shows each cold-chain zone against the 8-degree limit."
- **EET 3, carrier OTIF and freight:** "Air is the most reliable carrier, about 91 % on time in full, but freight
  costs 28 % of the goods' value; road carriers cost 7 to 9 %. The scorecard adds delays, damage and telemetry coverage."
- **EET 4, batch traceability:** "For every batch: plant, shipment, carrier, receiving warehouse, the temperature in
  transit, and how many days it sat in a zone that had an excursion. Filter by medicine. Batches to review are at the top."

**3:50-4:20 | After R2 (EET 1, Ctrl + R)**
"After refresh 2: R2_2026Q2, through 30 June 2026, 42 partitions, 131 open alerts and 126 batches flagged for QA
review." Show the micro-batch DAG's third green run.

**4:20-4:45 | Data-engineering dashboards:** Streaming ("about 1,000 events per second, 240 ms latency, malformed
events dropped") and Query performance ("zero percent errors; the optimized views answer in milliseconds").

**4:45-5:00 | Close.** "So the traceability mart was loaded, refreshed twice, the micro-batch DAG processed the
stream, and the dashboards changed with each refresh. Everything is on GitHub."

---

## 5. If something goes wrong
Same table as M3 (`docs/M3_VIDEO_GUIDE.md`), plus:

| Symptom | Fix |
|---|---|
| `eet_telemetry_microbatch` only shows pink runs | Normal between refreshes. It turns green within 2 min of a refresh streaming its IoT file. |
| EET 2 charts look empty on the right | Normal: the default range is the last 12 months; data ends 30 Jun 2026. |

## 6. After recording
Export ≤ 5:00 as **`Milestone.4.EET.DWH.BI.Video.mp4`**, upload to the Drive folder, add the file name to
`github_link.txt`, then:
```powershell
git add github_link.txt
git commit -m "Milestone 4 video link"
git push
```
