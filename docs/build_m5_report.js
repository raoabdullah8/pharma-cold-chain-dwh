// Builds docs/Milestone.5.Report.docx (then converted to Milestone.5.Report.pdf).
// node docs/build_m5_report.js docs/m5_user.json docs/m5_reference.json
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, ImageRun, HeadingLevel,
  AlignmentType, WidthType, ShadingType, BorderStyle, LevelFormat, Footer, PageNumber,
} = require("docx");

const U = JSON.parse(fs.readFileSync(process.argv[2]));
const R = JSON.parse(fs.readFileSync(process.argv[3]));
const ROOT = path.resolve(__dirname, "..");
const FONT = "Calibri";
const W = 10512;

const p = (text, opts = {}) => new Paragraph({
  spacing: { after: 70 }, ...opts,
  children: (Array.isArray(text) ? text : [text]).map((t) => typeof t === "string" ? new TextRun(t) : t),
});
const b = (t) => new TextRun({ text: t, bold: true });
const h1 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(t)] });
const h2 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(t)] });
const bullet = (parts) => new Paragraph({
  numbering: { reference: "bul", level: 0 }, spacing: { after: 30 },
  children: (Array.isArray(parts) ? parts : [parts]).map((t) => typeof t === "string" ? new TextRun(t) : t),
});
const border = { style: BorderStyle.SINGLE, size: 4, color: "BFBFBF" };
const borders = { top: border, bottom: border, left: border, right: border };
function table(widths, header, rows) {
  const cell = (t, i, head) => new TableCell({
    borders, width: { size: widths[i], type: WidthType.DXA },
    shading: head ? { fill: "1F3A5F", type: ShadingType.CLEAR, color: "auto" } : undefined,
    margins: { top: 30, bottom: 30, left: 70, right: 70 },
    children: [new Paragraph({ spacing: { after: 0 }, children: [new TextRun({ text: String(t), bold: head, color: head ? "FFFFFF" : undefined, size: 18 })] })],
  });
  return new Table({
    width: { size: widths.reduce((a, c) => a + c, 0), type: WidthType.DXA }, columnWidths: widths,
    rows: [new TableRow({ tableHeader: true, children: header.map((t, i) => cell(t, i, true)) }),
      ...rows.map((r) => new TableRow({ children: r.map((t, i) => cell(t, i, false)) }))],
  });
}
function figure(file, w, h, caption, width = 690) {
  const height = Math.round(width * h / w);
  return [
    new Paragraph({ alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 60, after: 30 },
      children: [new ImageRun({ type: "png", data: fs.readFileSync(path.join(ROOT, "docs", "ai_png", file)),
        transformation: { width, height }, altText: { title: caption, description: caption, name: file } })] }),
    new Paragraph({ spacing: { after: 90 }, children: [new TextRun({ text: caption, italics: true, size: 17, color: "595959" })] }),
  ];
}

const sla = (bt, c) => U.sla.find((r) => r[0] === bt && r[1] === c);
const simRows = (bt) => U.sim.filter((r) => r[0] === bt);
const simTotal = (bt) => simRows(bt).reduce((a, r) => a + r[2], 0);
const bench = {};
R.bench.forEach(([w, v, ms]) => { (bench[w] = bench[w] || {})[v] = ms; });
const n = (v) => Math.round(v).toLocaleString("en-US");

const children = [
  new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 40 }, children: [new TextRun({ text: "Milestone 5 (Bonus): All Integrated (AI) Data Mart and BI Dashboards", bold: true, size: 32, color: "1F3A5F" })] }),
  new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 40 }, children: [new TextRun({ text: "Enterprise Fact Constellation for inventory management - Pharma Cold Chain DWH + BI", size: 22 })] }),
  new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 140 }, children: [new TextRun({ text: "Intelligent Data Architectures, Fall 2026  |  Rao Abdullah (29006), Mustafa Ghani (29281)  |  github.com/raoabdullah8/pharma-cold-chain-dwh", size: 18, color: "595959" })] }),

  h1("1. What we built"),
  p("The AI layer joins every process of our three marts - SDI (sales, hospital demand), IER (stock, production, replenishment) and EET (cold-chain telemetry, traceability) - into one decision view: for every warehouse and medicine, is supply keeping up with demand, how much stock is at risk, and what should the planner do today."),
  table([2500, 8012], ["Component", "Implementation"], [
    ["AI DWH", "fact_inventory_360_daily (day x warehouse x medicine: demand, inbound, on hand, near-expiry, cold-chain-exposed stock), built by drill-across of 4 process facts over the conformed Date, Medicine and Warehouse dimensions; 3 materialized views: mv_ai_position_latest (position + recommended action and quantity), mv_ai_weekly_flow, mv_ai_monthly_balance."],
    ["Master orchestration", "One workflow (sdi_dwh_pipeline, 31 tasks, 5 task groups): cross-mart dependency sensors (IER waits for SDI's conformed dimensions, EET for IER, AI for all three marts of the same batch), 2 retries with exponential back-off (1 -> max 10 min), sla_monitoring task writing MET/BREACHED per component to ops.sla_status, plus an Airflow task SLA on end_run."],
    ["24/7 real-time simulation", "DAG pharma_realtime_simulator: 7 producer threads (master, manufacturing releases, shipments, warehouse snapshots, sales, hospital demand, IoT) replay a quarter in event-time order in 30 chunks on an accelerated clock (~60 s per quarter); a coordinator publishes the files and the manifest last, so the file-watcher never ingests a half-written stream. Each thread logs rows, rows/s and its event-time range to ops.simulator_log."],
    ["AI BI + unified DE dashboard", "Grafana folder AI Enterprise 360 & Observability: AI 1 360-Degree Inventory Intelligence, AI 2 Inventory Action Centre, AI 3 Medicine 360 Deep-dive, and DE 5 Pipeline Observability across all components."],
  ]),
  p([b("Assumptions. "), "(1) Demand = pharmacy and e-commerce packs sold from a warehouse; hospital demand is shown separately (monthly grain). (2) Average daily demand uses the last 28 days. (3) Target cover = safety-stock days + manufacturing lead time + review cycle; Overstock = cover above 4 x safety stock. (4) A donor warehouse may give only its excess above that limit. (5) Stock of batches in EET 'Review' status is not sellable (QA hold). (6) Exposed stock = lots stored in a zone on a day that zone had a temperature excursion. (7) SLA targets: ingestion 900 s, SDI 600 s, IER 300 s, EET 420 s, AI 180 s, end-to-end 1800 s. (8) The simulator compresses one quarter into ~60 s; event-time order, not wall-clock time, is what is preserved."], { spacing: { before: 80, after: 70 } }),

  h1("2. (a) Analysis of the dashboards"),
  h2("DE 5 - Pipeline Observability (the unified data-engineering dashboard)"),
  ...figure("de5_R2.png", 1765, 751, "Figure 1 - DE 5 after R2: 3/3 runs, 100 % SLA compliance, per-mart freshness, durations per batch, slowest steps, ingestion throughput and the 7 simulator threads."),
  p([b("Story. "), "DE 5 answers 'can I trust the numbers on the business dashboards right now?'. The top strip gives the verdict (runs, SLA compliance, failed steps, simulator throughput); the freshness table shows that all four marts and the telemetry stream are on the same batch; the rest explains where time goes."]),
  table([2300, 1500, 1500, 1500, 3712], ["Component (s / target)", "R0", "R1", "R2", "Reading"], [
    ["Ingestion", `${sla("R0_BASE","ingestion")[2]} / 900`, `${sla("R1_2026Q1","ingestion")[2]} / 900`, `${sla("R2_2026Q2","ingestion")[2]} / 900`, "R0 loads 3 years at once; refreshes are 10x smaller"],
    ["SDI / IER / EET marts", `${sla("R0_BASE","sdi_mart")[2]} / ${sla("R0_BASE","ier_mart")[2]} / ${sla("R0_BASE","eet_mart")[2]}`, `${sla("R1_2026Q1","sdi_mart")[2]} / ${sla("R1_2026Q1","ier_mart")[2]} / ${sla("R1_2026Q1","eet_mart")[2]}`, `${sla("R2_2026Q2","sdi_mart")[2]} / ${sla("R2_2026Q2","ier_mart")[2]} / ${sla("R2_2026Q2","eet_mart")[2]}`, "All far below 600 / 300 / 420 s targets"],
    ["AI layer", `${sla("R0_BASE","ai_mart")[2]} / 180`, `${sla("R1_2026Q1","ai_mart")[2]} / 180`, `${sla("R2_2026Q2","ai_mart")[2]} / 180`, "Drill-across + 3 concurrent view refreshes"],
    ["End-to-end", `${sla("R0_BASE","end_to_end")[2]} / 1800`, `${sla("R1_2026Q1","end_to_end")[2]} / 1800`, `${sla("R2_2026Q2","end_to_end")[2]} / 1800`, "28 %, 18 %, 17 % of the SLA"],
  ]),
  p([b("Findings. "), `(1) Every component met its SLA in all three refreshes, and no task failed or retried. (2) The slowest steps are view refreshes (mv_ier_stock_position_daily, mv_eet_zone_exposure_daily) and fact_sales - this is where tuning would pay off first. (3) The simulator streamed ${n(simTotal("R1_2026Q1"))} rows for R1 and ${n(simTotal("R2_2026Q2"))} for R2 with 7 threads in ~60-78 s each; sales and IoT dominate the volume. (4) The "Failures, retries and rejected rows" table shows the dirty records the simulator replays (for example 473 of 118,028 R1 sales rows and invalid dates such as 2026-02-30); validation rejects them without stopping the load.`], { spacing: { before: 80, after: 70 } }),

  h2("AI 1 - 360-Degree Inventory Intelligence"),
  ...figure("ai1_R2.png", 1761, 537, "Figure 2 - AI 1 after R2 (stock as of 30 Jun 2026, 4/4 marts on R2_2026Q2)."),
  p([b("Story: is supply keeping up with demand, and where is the risk? "), "Inbound arrives in waves of 100-200K packs in single weeks while weekly demand stays below ~10K, so stock value swings between $1M and $2.3M. Lines at risk of stockout went 34 -> 13 -> 25 across R0, R1, R2, and packs on QA hold rose from 38.1K to 47.3K. Cold-chain-exposed stock peaked at ~60K pack-days in the week of 20 Apr 2026."]),
  h2("AI 2 - Inventory Action Centre"),
  ...figure("ai2_R2.png", 1759, 535, "Figure 3 - AI 2 after R2: 22 lines to reorder, 3 rebalancing lines, 7 in QA review, 34 to pause."),
  p([b("Story: what should the planner do today, and how much? "), "The network is short and overstocked at the same time: after R2, 209K packs must be reordered while 163K packs are excess. Before buying, the dashboard proposes moving surplus between warehouses (8.5K packs from Midwest). Reorder volume moved 188K -> 92K -> 209K and rebalancing 16.5K -> 687 -> 8.5K across the refreshes."]),
  h2("AI 3 - Medicine 360 Deep-dive"),
  ...figure("ai3_R2.png", 1765, 525, "Figure 4 - AI 3 for Atorvastatin after R2."),
  p([b("Story: one medicine end to end. "), "Atorvastatin is stocked only at the Southern warehouse and is in stockout (0 on hand, reorder 12,780 packs) while hospitals keep forecasting and consuming 3-4K packs a month. Production releases and inbound deliveries arrive in a few large lots, which explains the saw-tooth month-end stock. Insight: critical chronic medicines need safety stock in at least two warehouses."]),
  p([b("Refreshed twice. "), "AI 1 showed R0_BASE / 31 Dec 2025, then R1_2026Q1 / 31 Mar 2026, then R2_2026Q2 / 30 Jun 2026, and DE 5 went 1/0 -> 2/0 -> 3/0 runs; the full before/after table is in the BI workbook (Refresh_Changes)."]),

  h1("3. (b) Implementation problems and solutions"),
  table([1400, 4056, 5056], ["Area", "Problem", "Solution"], [
    ["AI DWH", "Drill-across with USING joins failed with 'column medicine_id is ambiguous'; joining on medicine_sk double-counted medicines that have several SCD2 versions.", "Explicit ON joins everywhere; every fact is first rolled up to the natural key medicine_id (stable across SCD2 versions), then the three key sets are UNIONed."],
    ["AI DWH", "Incremental load: one statement with a DELETE CTE and an INSERT could see stale rows and was hard to rerun.", "A temp table holds the earliest date the batch touches; DELETE >= that date, then INSERT. Reruns of the same batch are idempotent."],
    ["AI DWH", "The latest month is partial (the refresh ends mid-month or has no hospital data), so monthly charts dropped sharply at the end.", "Monthly views/widgets keep only complete months (up to the last month with a hospital forecast)."],
    ["AI DWH", "Race between marts: the AI layer could join SDI data of batch N with IER data of batch N-1.", "Cross-mart PythonSensors on ops.etl_watermark / ops.transform_log; the DE 5 'Marts integrated 4/4' tile proves consistency."],
    ["Orchestration", "On a cold start the file-watcher called the Airflow API before the webserver was up ('Connection refused'), so R0 did not start.", "The master DAG also runs every 10 min and its first sensor finds the manifest; documented a manual trigger. Scheduled runs with no files are skipped (pink)."],
    ["Simulator", "Dirty source timestamps (e.g. 2026-02-30, hour 25) sort before valid ones when ordering by event time.", "Producers order as text and keep every row (we must not 'clean' the stream); ingestion validation rejects them and DE 5 lists them."],
    ["Environment", "A laptop shutdown during a run wiped the Postgres volume, losing the loaded marts.", "The whole stack is rebuilt by 2 commands + init + publish (R0 in ~8.5 min); procedure written into the video guide."],
    ["AI BI", "AI 3 showed errors for every panel: a single-select Grafana variable is inserted without quotes, so IN ($medicine) became invalid SQL.", "Single-select variable compared as generic_name = '$medicine'."],
    ["AI BI", "The DE 5 failure panel always said 'No data', which looks like a broken widget.", "Panel now unions failed steps, rows rejected by validation and SLA breaches, and shows an explicit 'no failures' message when empty."],
    ["AI BI", "The stock-status mix omitted the 'Critical' status, so line counts did not add up.", "Critical and Below safety stock merged into one at-risk category used by both the chart and the KPI."],
    ["Performance", "Dashboard queries that drill across 3-4 large facts took 72-499 ms each.", "Pre-joined materialized views with unique indexes, refreshed CONCURRENTLY: 0.4-4.9 ms (see below)."],
  ]),
  p([b("Query optimization (avg of 5 runs, reference run). "), Object.entries(bench).map(([w, v]) => `${w.split("_")[0]}: ${v.base} -> ${v.optimized} ms`).join("; ") + "."], { spacing: { before: 80 } }),

  h1("4. (c) Problem-solving approach"),
  h2("AI DWH"),
  bullet([b("Start from the decision, not the data: "), "the planner's question 'reorder, move, release or pause - and how much?' defined the grain (day x warehouse x medicine) and the measures."]),
  bullet([b("Reuse, don't copy: "), "conformed dimensions from the bus matrix made the integration a drill-across; no source file is re-read and no mart is duplicated."]),
  bullet([b("Prove correctness with reconciliation: "), "5 quality checks after every refresh (demand and supply in the 360 fact equal fact_sales and fact_replenishment exactly; no unknown warehouses, null actions or negative quantities)."]),
  bullet([b("Make it observable and safe to rerun: "), "every step is logged with duration and rows, loads are idempotent per batch, and SLA results are stored, so a failure can be diagnosed from the dashboard."]),
  bullet([b("Test before the live run: "), "the full R0 -> R1 -> R2 cycle ran end to end on a reference Postgres first, every dashboard query was executed against it, and only then was the recorded Docker run done."]),
  h2("AI BI"),
  bullet([b("One question per dashboard: "), "AI 1 diagnoses, AI 2 decides, AI 3 explains one medicine, DE 5 tells whether the data can be trusted."]),
  bullet([b("Same visual language as the earlier marts: "), "freshness strip first, red = act now, grey = excess / reference, violet = cold chain."]),
  bullet([b("Verify on the real screens: "), "screenshots after each refresh were checked against expected values; problems seen there (AI 3 errors, empty failure panel, missing status) were fixed and re-checked."]),
  ...figure("airflow_master_graph.png", 1520, 140, "Figure 5 - Master workflow: ingestion -> transform -> IER -> EET -> AI -> benchmark / storage metrics -> SLA monitoring -> end_run."),
];

const doc = new Document({
  styles: {
    default: { document: { run: { font: FONT, size: 20 } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 26, bold: true, color: "1F3A5F" }, paragraph: { spacing: { before: 160, after: 70 }, keepNext: true, outlineLevel: 0 } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 22, bold: true, color: "1F3A5F" }, paragraph: { spacing: { before: 100, after: 50 }, keepNext: true, outlineLevel: 1 } },
    ],
  },
  numbering: { config: [{ reference: "bul", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
    style: { paragraph: { indent: { left: 360, hanging: 220 } } } }] }] },
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 697, bottom: 697, left: 697, right: 697 } } },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.RIGHT, children: [
      new TextRun({ text: "Milestone 5 - AI Data Mart & BI  |  page ", size: 16, color: "808080" }),
      new TextRun({ children: [PageNumber.CURRENT], size: 16, color: "808080" })] })] }) },
    children,
  }],
});
Packer.toBuffer(doc).then((buf) => {
  fs.writeFileSync(path.join(ROOT, "docs", "Milestone.5.Report.docx"), buf);
  console.log("wrote docs/Milestone.5.Report.docx");
});
