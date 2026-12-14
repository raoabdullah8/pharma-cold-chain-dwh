# Videos for Milestones 3, 4 and 5: one guide for Rao

Hi Rao, all the code, reports and Excel files are already pushed. **You only record 3 videos and push them.
Do not push anything else (and do NOT push the old M4 zip).**

| Video | File name | What it shows | Detailed script |
|---|---|---|---|
| M3 | `Milestone.3.IER.DWH.BI.Video.mp4` | IER mart (inventory, expiry, replenishment) + 4 IER dashboards | `docs/M3_VIDEO_GUIDE.md` sections 0 and 4 |
| M4 | `Milestone.4.EET.DWH.BI.Video.mp4` | EET mart (traceability, cold chain) + 4 EET dashboards | `docs/M4_VIDEO_GUIDE.md` sections 0 and 4 |
| M5 | `Milestone.5.AI.DWH.BI.Video.mp4` | AI layer (all marts integrated) + AI 1-3 + DE 5 dashboards, live simulator | **this file, part C** |

**Rules for every video (professor):** max **5:00**, explain what we did, and show **the DWH and the dashboards
refreshed twice** (base load R0 -> refresh R1 -> refresh R2). So each video needs its **own clean run**.

**Time needed:** about 3 x 35 minutes. Keep the laptop **plugged in** (a shutdown mid-run means starting that run again).

---

## A. One-time setup

1. Start **Docker Desktop** and wait for "Engine running".
2. In PowerShell:
   ```powershell
   cd C:\path\to\pharma-cold-chain-dwh
   git pull
   ```
3. The 7 raw CSVs must be in `data\raw\`, using the **repaired** `05_pharmacy_sales_data.csv` (the same one as before;
   if Excel ever opened and saved it, run `python scripts/repair_excel_csv.py` first).

Logins: Airflow http://localhost:8080 (airflow / airflow), Grafana http://localhost:3000 (admin / admin).

---

## B. The run you repeat for each video

### B1. Clean start + base load R0 (off camera, ~15 min)
```powershell
docker compose down -v
docker compose up -d
```
**Wait 2 minutes** (Airflow must be fully up), then:
```powershell
docker compose exec airflow python /opt/project/run_local.py --init
docker compose exec airflow python -c "from src.pipeline import tasks; tasks.publish_base_history()"
```
- The first command must print `schemas created`.
- Open `http://localhost:8080/dags/sdi_dwh_pipeline/grid`, switch **Auto-refresh** on.
- If no run appears within 2 minutes:
  `docker compose exec airflow airflow dags trigger sdi_dwh_pipeline`
- Wait until the whole column is **dark green down to `end_run`** (~12-15 min). Pink columns = "no new files",
  ignore them.

### B2. Start recording, then do the two refreshes on camera
Use **one** of these command pairs (see each video below for which):

**M3 and M4 videos (as in their guides):**
```powershell
docker compose exec airflow airflow dags trigger pharma_oversampling --conf '{\"refresh\": \"R1\"}'
docker compose exec airflow airflow dags trigger pharma_oversampling --conf '{\"refresh\": \"R2\"}'
```
**M5 video (the new real-time simulator):**
```powershell
docker compose exec airflow airflow dags trigger pharma_realtime_simulator --conf '{\"refresh\": \"R1\"}'
docker compose exec airflow airflow dags trigger pharma_realtime_simulator --conf '{\"refresh\": \"R2\"}'
```
After each one: the generator/simulator DAG takes ~2-5 min, then `sdi_dwh_pipeline` starts by itself and takes
~5 min. Wait for its column to be dark green, then press **Ctrl + R** in Grafana. Trigger R2 only after R1 is green.

**Golden rules:**
- Never use the Airflow **▶** button for R1/R2 (it ignores the config and loads R1 again). Always the commands above.
- Reload Grafana with **Ctrl + R** (F5 may be a brightness key).
- Long waits: pause the recording or cut them in editing. The video must be <= 5:00.
- The `sdi_dwh_pipeline` graph now also shows `ai_mart`, `sla_monitoring` and the `wait_for_...` sensors. That is
  fine in the M3/M4 videos; just talk about your mart's group (`ier_mart` / `eet_mart`).

---

## C. M5 video: what to explain and the script

### C0. What M5 is (so you can explain it)
- **Goal (project plan Phase 4, bonus): Enterprise Fact Constellation** that solves the inventory problem by joining
  every process: production releases (SDI), shipments and stock (IER), cold-chain telemetry and traceability (EET).
- **DWH, `sql/ai/`:**
  - `fact_inventory_360_daily`: one row per day x warehouse x medicine with **demand, inbound supply, stock on
    hand, near-expiry stock and stock sitting in zones that had a temperature excursion**. It is built by
    drill-across from 4 process facts.
  - 3 materialized views: `mv_ai_position_latest` (today's position + **recommended action**: Reorder now,
    Rebalance from another warehouse, QA review before release, Move near-expiry stock, Pause replenishment),
    `mv_ai_weekly_flow`, `mv_ai_monthly_balance`.
- **Orchestration (one master workflow `sdi_dwh_pipeline`):**
  - **cross-mart dependency sensors**: `ier_mart` waits for SDI's conformed dims, `eet_mart` waits for IER,
    `ai_mart` waits for all three marts of the same batch;
  - **retry policy**: 2 retries with exponential back-off (1 min -> max 10 min);
  - **SLA monitoring**: `sla_monitoring` checks every component's time against its target and logs MET / BREACHED.
- **24/7 real-time simulator (`pharma_realtime_simulator`):** **7 producer threads** (master, manufacturing,
  shipments, warehouse, sales, hospital, IoT) stream a whole quarter in event-time order, in 30 chunks, in about a
  minute; a coordinator publishes the files when all threads finish, and the pipeline picks them up automatically.
- **Speed:** the 4 AI dashboard queries take 85-320 ms when they join the raw facts, and 0.6-5 ms from the views.
- **Grafana folder "Pharma DWH - AI Enterprise 360 & Observability":** AI 1 360 Inventory Intelligence,
  AI 2 Action Centre, AI 3 Medicine 360, DE 5 Pipeline Observability.

### C1. What must visibly change (check before you talk)

| AI 1 top strip | After R0 | After R1 | After R2 |
|---|---|---|---|
| Latest batch in the AI layer | R0_BASE | R1_2026Q1 | R2_2026Q2 |
| Stock position as of | 31 Dec 2025 | 31 Mar 2026 | 30 Jun 2026 |
| Marts integrated | 4 / 4 | 4 / 4 | 4 / 4 |

Our run (yours can differ a little; read what is on your screen):

| Tile | R0 | R1 | R2 |
|---|---|---|---|
| AI 1 Stock on hand | $1.5M | $1.9M | $1.8M |
| AI 1 Lines at risk of stockout | 34 | 13 | 25 |
| AI 2 Packs to reorder | 188K | 92.1K | 209K |
| AI 2 Packs to rebalance | 16.5K | 687 | 8.53K |
| DE 5 Master workflow runs | 1 / 0 | 2 / 0 | 3 / 0 |
| DE 5 SLA compliance | 100 % | 100 % | 100 % |

DE 5's simulator table is empty after R0 (the simulator only runs for R1 and R2), then shows 7 threads.

### C2. Tabs to open before recording
Airflow: `sdi_dwh_pipeline` -> Graph, `pharma_realtime_simulator` -> Grid. Grafana: AI 1, AI 2, AI 3, DE 5.
PowerShell.

### C3. Recording script (aim 4:30, max 5:00)

**0:00-0:30 | Intro (AI 1 at R0).** "Milestone 5 is the bonus: an enterprise fact constellation. We joined all three
marts, SDI, IER and EET, into one 360-degree inventory view. Right now it holds the 2023-2025 history: batch R0,
stock as of 31 December 2025, and 4 of 4 marts are on the same batch."

**0:30-0:40 | Trigger R1 (PowerShell, simulator command).** "Refresh 1 comes from our real-time simulator."

**0:40-1:30 | Simulator + master workflow (Airflow).** Show `pharma_realtime_simulator` running. "Seven producer
threads, one per source, stream the first quarter of 2026 in event-time order into the landing zone. When all
seven finish, the coordinator publishes the files." Then `sdi_dwh_pipeline` -> **Graph**: "This is one master
workflow. Each mart has a sensor: IER waits for SDI's dimensions, EET waits for IER, and the AI group waits for all
three marts to finish the same batch. Failed tasks retry with exponential back-off, and sla_monitoring checks every
component against its time target."

**1:30-2:15 | After R1 (AI 1, then AI 2, Ctrl + R).** AI 1: "Batch R1, stock as of 31 March 2026. Lines at risk
dropped from 34 to 13." Point at weekly supply vs demand: "Grey is inbound, blue is demand: deliveries come in
large batches while demand is steady." AI 2: "The Action Centre turns this into decisions: how much to reorder, what
to move between warehouses instead of buying, what is waiting for QA, and where to pause replenishment."

**2:15-2:25 | Trigger R2 (simulator command).**

**2:25-3:30 | While R2 runs: AI 3 and DE 5.** AI 3 (pick a medicine, e.g. Atorvastatin): "One medicine end to end:
production releases, shipments in, pharmacy sales, hospital forecast vs consumption, and its position per
warehouse." DE 5: "Pipeline observability: freshness of every mart, SLA status per component, durations per batch,
the slowest steps, ingestion throughput, the seven simulator threads with rows and rows per second, and a table of
failures, retries and rows rejected by validation."

**3:30-4:20 | After R2 (Ctrl + R on AI 1, AI 2, DE 5).** "Batch R2, stock as of 30 June 2026, lines at risk now 25,
reorder volume up to about 209 thousand packs. DE 5 shows three successful runs out of three, 100 percent SLA
compliance, and the simulator streamed the second quarter with seven threads."

**4:20-4:45 | Performance (DE 5 or just say it).** "The AI widgets join four facts. From the raw facts they take 85
to 320 milliseconds; from the materialized views they take under 5 milliseconds."

**4:45-5:00 | Close.** "So the whole constellation was loaded, refreshed twice through the real-time simulator, and
the 360 dashboards changed with every refresh."

---

## D. If something goes wrong

| Symptom | Fix |
|---|---|
| `--init` gives a connection error | Postgres was not ready. Wait 30 s, run it again. |
| No `sdi_dwh_pipeline` run after publishing | `docker compose exec airflow airflow dags trigger sdi_dwh_pipeline` |
| File-watcher log says `callback failed: Connection refused` | Airflow was still starting. Trigger `sdi_dwh_pipeline` as above (or wait: the 10-minute schedule also picks the files up). |
| A column shows pink boxes | Normal: a scheduled check found no new files. |
| A box turns red | Click it -> Logs, screenshot, send to Mustafa. Do not start over yet. |
| Dashboard shows old numbers | Ctrl + R. Grafana caches. |
| Laptop restarted mid-run | The data is lost. Start again from B1. |
| Simulator took ~5 min instead of ~2 | Normal when another load is still running. |

---

## E. After recording (the only thing you push)

1. Export each video (<= 5:00) with the exact file names from the table at the top.
2. Upload all three to our shared Google Drive folder.
3. Add the three file names / links to `github_link.txt`, then:
   ```powershell
   git pull
   git add github_link.txt
   git commit -m "Milestone 3, 4 and 5 video links"
   git push
   ```
   Push only `github_link.txt`. If `git status` shows anything else as changed (for example files in `docs/` or
   `data/`), do not add them.
