# Milestone 3 video guide: `Milestone.3.IER.DWH.BI.Video.mp4`

What the professor asks for: **max 5 minutes**, explain what was done, and show **the DWH and the dashboards
being refreshed twice** (R0 base → R1 → R2). Upload the mp4 to the shared Google Drive folder
(link in `github_link.txt`) and add the link to the README / `github_link.txt`.

---

## 1. One-time setup (about 20 minutes, do this BEFORE recording)

You need Docker Desktop (running) and Git. Keep the laptop **plugged in**.

```powershell
git clone https://github.com/raoabdullah8/pharma-cold-chain-dwh.git
cd pharma-cold-chain-dwh
```

**Raw data.** Copy the 7 provided CSVs into `data\raw\` (this folder is git-ignored, about 330 MB).

> ⚠ If your `05_pharmacy_sales_data.csv` was ever opened in Excel, its dates become `12/11/2023` and its
> GLN/GTIN codes become `9.506E+11`, and **all 500,000 sales rows get rejected** (SDI dashboards stay empty
> while every Airflow task is green). Check the second line of the file: the date must look like `2023-11-12`.
> If it does not, repair it once (needs `pip install pandas`; run from the repo folder):
>
> ```powershell
> python scripts\repair_excel_csv.py data\raw\05_pharmacy_sales_data.csv
> ```

**Start clean and load the base history (R0):**

```powershell
docker compose down -v
docker compose up -d
# wait ~30 s until postgres shows Healthy
docker compose exec airflow python /opt/project/run_local.py --init
docker compose exec airflow python -c "from src.pipeline import tasks; tasks.publish_base_history()"
```

- Airflow: http://localhost:8080 (airflow / airflow). It needs 1-3 minutes to start the first time.
- The file-watcher triggers `sdi_dwh_pipeline` automatically. The base load takes **10-15 minutes**.
- When it is green, check sales loaded (should be 500,000):

```powershell
docker compose exec postgres psql -U postgres -d pharma_dwh -c "SELECT COUNT(*) FROM dwh.fact_sales;"
```

- Grafana: http://localhost:3000 (admin / admin) → Dashboards → folder
  **Pharma DWH - IER Business Intelligence** (4 dashboards). Press **F5** on each one.

Before recording, open these tabs so you can switch fast:
1. Airflow DAG list  2. Airflow `sdi_dwh_pipeline` → Grid  3. IER 1  4. IER 2  5. IER 3  6. IER 4
7. Grafana folder *Pharma DWH - Data Engineering* → Batch ingestion / Query performance

Tip: Grafana pauses auto-refresh in background tabs, so **reload (Ctrl + R)** after switching to a dashboard.
On many laptops F5 is a brightness key; use Ctrl + R or the browser's reload arrow.

---

## 2. What changes on screen (say these numbers out loud)

| Tile (top strip of every IER dashboard) | After R0 | After R1 | After R2 |
|---|---|---|---|
| Latest batch in the IER mart | R0_BASE | R1_2026Q1 | R2_2026Q2 |
| Inventory snapshot through | 31 Dec 2025 | 31 Mar 2026 | 30 Jun 2026 |
| Snapshot partitions (months) | 36 | 39 | 42 |

Also changing: the **Stock on hand per day** line gets longer, the stock-status weekly bars extend, the FEFO
monthly line adds 3 points, the near-expiry matrix and the "where to act" table change.

---

## 3. Recording script (target 4:30, max 5:00)

**0:00-0:30 Intro (IER 1 on screen, showing R0).**
"This is Milestone 3 of our Pharma Cold Chain DWH: the Inventory, Expiry and Replenishment data mart and its
BI dashboards. The goal is to eliminate warehouse stockouts, overstocking and expiry waste. It uses the
manufacturing, manufacturer-delivery and warehouse files, and shares the medicine, warehouse and date
dimensions with the Sales mart from Milestones 1 and 2."

**0:30-1:15 The DWH (Airflow Grid of `sdi_dwh_pipeline`, open the `ier_mart` group).**
"After the shared ingestion and the SDI transform, the `ier_mart` task group loads the IER dimensions
(batch, plant, carrier, inventory profile), then three facts: a daily inventory snapshot partitioned by
SnapshotDate with one partition per month, batch production, and inbound replenishment. Then it refreshes
the snapshot layer, four materialized views that compute Stockout Risk, Days of Cover, Days Remaining Shelf
Life and FEFO compliance, and runs data-quality checks. A separate `ier_daily_snapshot` DAG recomputes these
metrics every day." (Show `ier_daily_snapshot` in the DAG list.)

**1:15-1:45 Refresh 1.** In this Airflow version the ▶ button triggers WITHOUT a config box, so trigger
from PowerShell (keep it visible on screen):
`docker compose exec airflow airflow dags trigger pharma_oversampling --conf '{\"refresh\": \"R1\"}'`
(the output must show conf `{'refresh': 'R1'}`). "Refresh 1 generates 2026-Q1 data and lands it; the file-watcher detects it
and starts the pipeline on its own." Show `sdi_dwh_pipeline` running. *(While waiting, you can show
IER 2 and explain it, see the 3:00 block.)*

**1:45-2:30 After R1 (IER 1, press F5).**
Point at the strip: "Latest batch is now R1_2026Q1, snapshot through 31 March 2026, and partitions went from
36 to 39: the load created three new monthly partitions." Point at the stock line and the status bars that
extended into 2026. Read the KPI tiles (stock value, stockout/critical lines, overstock value, value
expiring within 90 days, FEFO %).

**2:30-3:00 Refresh 2.** Same command with R2:
`docker compose exec airflow airflow dags trigger pharma_oversampling --conf '{\"refresh\": \"R2\"}'`
Check the run's Details → Run config shows `{"refresh": "R2"}` (if it says None you generated R1 again).

**3:00-4:15 Walk the dashboards while R2 runs, then F5 after it finishes.**
- **IER 2, Regional stockout vs overstock monitor:** "Every warehouse x medicine line is classified by
  days of cover against its safety stock: red stockout, orange critical, yellow below safety stock, green
  healthy, purple overstock (more than 4x safety stock days). The trend shows stockout risk per region,
  and the capacity chart shows how much space is tied up in excess stock."
- **IER 3, Near-expiry risk matrix:** "Rows are warehouses, columns are 30/60/90-day expiry windows, cells
  are stock at cost: the money at risk. Packs below minimum remaining shelf life would be refused by
  pharmacies."
- **IER 4, FEFO compliance and replenishment:** "FEFO compliance per warehouse against a 98% target, our
  own skip-lot check, and on the replenishment side OTIF by plant and order-to-receipt cycle time."
- Go back to IER 1 and press F5: "After refresh 2: R2_2026Q2, data through 30 June 2026, 42 partitions."

**4:15-4:45 Data-engineering dashboards (folder Pharma DWH - Data Engineering).**
Show Batch ingestion and Query performance: "Every refresh is logged: rows loaded and rejected per file, and
each IER widget query is benchmarked in a base star-join version and an optimized materialized-view version."

**4:45-5:00 Close.** "So the IER mart is loaded, refreshed twice, and the dashboards changed with each
refresh. All code is on GitHub."

---

## 4. If something goes wrong

| Symptom | Fix |
|---|---|
| `failed to connect to the docker API` | Docker Desktop is not running: start it, wait for *Engine running*. |
| localhost:8080 shows "didn't send any data" | Airflow is still starting: wait 1-2 minutes, reload. |
| SDI dashboards empty / red ⚠, IER fine | Sales file was Excel-damaged: see the repair step in section 1, then redo section 1. |
| A task is red | Click it → Logs, screenshot the error. |
| PC shut down mid-load | Redo section 1 from `docker compose down -v`. |
| R2 run shows "Run config: None" | You clicked ▶ in the UI: that generates R1 again. Use the PowerShell trigger command. |
| An extra `sdi_dwh_pipeline` run sits in "running" | Normal: the every-10-minutes sensor run waits for files and skips itself after ~9 minutes. |
