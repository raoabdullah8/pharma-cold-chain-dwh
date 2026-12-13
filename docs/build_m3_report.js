// Builds docs/Milestone.3.Report.docx (then converted to Milestone.3.Report.pdf).
// node docs/build_m3_report.js /tmp/m3.json
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, ImageRun, HeadingLevel,
  AlignmentType, WidthType, ShadingType, BorderStyle, LevelFormat, Footer, PageNumber,
} = require("docx");

const J = JSON.parse(fs.readFileSync(process.argv[2]));
const ev = J.ev;
const bq = Object.fromEntries(J.bench.map((r) => [r[0], r]));
const tq = Object.fromEntries(J.ier_transform_s.map((r) => [r[0], r[1]]));
const U = {
  bench: { R0: Math.round(+bq.R0_BASE[1]), R1: Math.round(+bq.R1_2026Q1[1]), R2: Math.round(+bq.R2_2026Q2[1]) },
  opt: { R0: (+bq.R0_BASE[2]).toFixed(1), R1: (+bq.R1_2026Q1[2]).toFixed(1), R2: (+bq.R2_2026Q2[2]).toFixed(1) },
  tl: { R0: Math.round(+tq.R0_BASE), R1: Math.round(+tq.R1_2026Q1), R2: Math.round(+tq.R2_2026Q2) },
};
const R0 = ev.R0_BASE, R1 = ev.R1_2026Q1, R2 = ev.R2_2026Q2;
const ROOT = path.resolve(__dirname, "..");
const FONT = "Calibri";
const W = 10512; // content width (DXA): A4 11906 - 2 x 697 margins

const k = (v) => "$" + Math.round(v / 1000).toLocaleString("en-US") + "K";
const n = (v) => Math.round(v).toLocaleString("en-US");

const p = (text, opts = {}) => new Paragraph({
  spacing: { after: 80 }, ...opts,
  children: (Array.isArray(text) ? text : [text]).map((t) => typeof t === "string" ? new TextRun(t) : t),
});
const b = (t) => new TextRun({ text: t, bold: true });
const h1 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(t)] });
const h2 = (t) => new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(t)] });
const bullet = (parts) => new Paragraph({
  numbering: { reference: "bul", level: 0 }, spacing: { after: 40 },
  children: (Array.isArray(parts) ? parts : [parts]).map((t) => typeof t === "string" ? new TextRun(t) : t),
});

const border = { style: BorderStyle.SINGLE, size: 4, color: "BFBFBF" };
const borders = { top: border, bottom: border, left: border, right: border };
function table(widths, header, rows) {
  const cell = (t, i, head) => new TableCell({
    borders, width: { size: widths[i], type: WidthType.DXA },
    shading: head ? { fill: "1F3A5F", type: ShadingType.CLEAR, color: "auto" } : undefined,
    margins: { top: 40, bottom: 40, left: 80, right: 80 },
    children: [new Paragraph({ spacing: { after: 0 }, children: [new TextRun({ text: String(t), bold: head, color: head ? "FFFFFF" : undefined, size: 19 })] })],
  });
  return new Table({
    width: { size: widths.reduce((a, c) => a + c, 0), type: WidthType.DXA }, columnWidths: widths,
    rows: [new TableRow({ tableHeader: true, children: header.map((t, i) => cell(t, i, true)) }),
      ...rows.map((r) => new TableRow({ children: r.map((t, i) => cell(t, i, false)) }))],
  });
}
function figure(file, w, h, caption) {
  const width = 690, height = Math.round(690 * h / w);
  return [
    new Paragraph({ alignment: AlignmentType.CENTER, spacing: { before: 80, after: 40 },
      children: [new ImageRun({ type: "png", data: fs.readFileSync(path.join(ROOT, "docs", "ier_png", file)),
        transformation: { width, height }, altText: { title: caption, description: caption, name: file } })] }),
    new Paragraph({ spacing: { after: 120 }, children: [new TextRun({ text: caption, italics: true, size: 18, color: "595959" })] }),
  ];
}

function grid(items) {
  // items: [[file, w, h, caption], ...] two per row, no borders
  const none = { style: BorderStyle.NONE, size: 0, color: "FFFFFF" };
  const nb = { top: none, bottom: none, left: none, right: none };
  const rows = [];
  for (let i = 0; i < items.length; i += 2) {
    rows.push(new TableRow({ children: [0, 1].map((j) => {
      const it = items[i + j];
      const kids = it ? [
        new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 20 }, children: [new ImageRun({ type: "png",
          data: fs.readFileSync(path.join(ROOT, "docs", "ier_png", it[0])),
          transformation: { width: 340, height: Math.round(340 * it[2] / it[1]) },
          altText: { title: it[3], description: it[3], name: it[0] } })] }),
        new Paragraph({ spacing: { after: 60 }, children: [new TextRun({ text: it[3], italics: true, size: 16, color: "595959" })] }),
      ] : [new Paragraph("")];
      return new TableCell({ borders: nb, width: { size: W / 2, type: WidthType.DXA }, children: kids });
    }) }));
  }
  return new Table({ width: { size: W, type: WidthType.DXA }, columnWidths: [W / 2, W / 2], rows });
}

const children = [
  new Paragraph({ spacing: { after: 40 }, children: [new TextRun({ text: "Milestone 3 - Inventory, Expiry & Replenishment (IER) Data Mart and BI", bold: true, size: 32, color: "1F3A5F" })] }),
  p([new TextRun({ text: "Intelligent Data Architectures, Fall 2026 | Group: Rao Abdullah (29006), Mustafa Ghani (29281) | GitHub: github.com/raoabdullah8/pharma-cold-chain-dwh", size: 19, color: "595959" })]),
  p(["We built Phase 2 of the project plan: an IER star schema that shares the medicine, warehouse and date dimensions with the SDI mart from Milestones 1-2, an Airflow task group that loads it on every refresh plus a daily snapshot DAG, four materialized views that compute the inventory metrics, and four Grafana dashboards. We loaded the 2023-2025 history (R0) and refreshed the warehouse and the dashboards twice (R1 = 2026-Q1, R2 = 2026-Q2). Every number and screenshot below comes from that run."]),

  h1("1. Brief analysis of the data engineering dashboards"),
  p(["The four data-engineering dashboards from Milestone 1 (folder ", b("Pharma DWH - Data Engineering"), ") needed no change: the IER steps write to the same ops tables, so the new mart is monitored from the first run. Figure 1 shows them after R2; Figure 2 shows where IER sits in the Airflow DAG."]),
  bullet([b("Batch ingestion. "), `100 % batch success over 19 files and 1.10M rows. R0 loaded ${n(934448)} rows from the 7 provided files with zero rejects; R1 read 130,922 rows and quarantined 530 (0.4 %), R2 read 35,745 and quarantined 149: exactly the deliberately injected bad rows (for the IER files: duplicate keys, invalid snapshot dates, non-numeric quantities). The same panel exposed our biggest problem (section 2): a first run where 100 % of the sales file was rejected while every Airflow task was green.`]),
  bullet([b("Streaming ingestion. "), "IoT telemetry streamed at 1.10K events/s with 220 ms average end-to-end latency; 43,261 events committed and 176 malformed events dropped over the two refreshes. IER does not use telemetry yet (Phase 3), but it streams in parallel with the IER loads."]),
  bullet([b("Storage. "), "943 MB database, 674,585 rows in the star schemas, and the coverage check shows every fact and staging table complete for all 42 months (2023-01 to 2026-06). The IER snapshot fact is small (about 1.5 MB per monthly partition); its two largest objects are the materialized views (stock position, expiry risk), the price of millisecond dashboards."]),
  bullet([b("Query performance. "), `The six IER widgets average ${U.bench.R0} / ${U.bench.R1} / ${U.bench.R2} ms as plain star joins (the stock-status ones need a 28-day window over the snapshot fact) and ${U.opt.R0} / ${U.opt.R1} / ${U.opt.R2} ms on the materialized views: about 100x faster, with 0 failed IER queries in the three refreshes. The 6.26 % error rate on the dashboard comes from the very first ier_daily_snapshot run on the empty database (35 SDI queries before R0); we fixed that DAG to benchmark only IER widgets and to skip while the mart is empty. All IER steps took ${U.tl.R0} s for R0 and ${U.tl.R1} / ${U.tl.R2} s per refresh on the Docker laptop.`]),
  grid([
    ["de1_batch_ingestion_R2.png", 1917, 526, "Figure 1a - Batch ingestion after R2"],
    ["de2_streaming_R2.png", 1911, 555, "Figure 1b - Streaming ingestion (IoT)"],
    ["de3_storage_R2.png", 1914, 592, "Figure 1c - Storage & staging: 42/42 months complete"],
    ["de4_query_performance_R2.png", 1915, 528, "Figure 1d - Query performance: base vs optimized per widget"],
  ]),
  ...figure("airflow_sdi_dwh_pipeline_graph.png", 1160, 145, "Figure 2 - Airflow sdi_dwh_pipeline: the ier_mart task group runs after the shared transform, in parallel with the SDI materialized views."),

  h1("2. Implementation problems in IER DWH and IER BI, and our solutions"),
  table([2900, 3800, 3812], ["Problem", "Root cause", "Solution"], [
    ["All 500,000 sales rows rejected; SDI dashboards empty although every Airflow task was green.",
      "The raw 05_pharmacy_sales_data.csv had been opened and saved in Excel: ISO dates became DD/MM/YYYY and the 13/14-digit GLN/GTIN codes became 9.506E+11.",
      "scripts/repair_excel_csv.py restores the file exactly: dates parsed as DD/MM and verified against each row's UTC timestamp (500,000/500,000 match), GTIN from master data, GLN rebuilt from the GS1 rule and verified on all 60 pharmacies. Result: 500,000 loaded, 0 rejected. A row-count check is now part of the run guide."],
    ["Stockouts were almost invisible in the snapshot.", "A lot that reaches zero usually disappears from the WMS snapshot the next day, so a zero-stock flag undercounts risk.",
      "Aggregate lots to warehouse x medicine per day and classify by days of cover against the medicine's safety stock (Stockout / Critical / Below safety stock / Healthy / Overstock), plus a continuous Stockout Risk %."],
    ["Our first FEFO rule flagged 15 % of picks; the WMS flag 4 %.", "Several lots of one medicine are picked on the same day when the first lot is not enough, which a strict 'earliest lot only' rule counts as a violation.",
      "KPI = WMS audit flag (the operational definition). Our own check became 'skip-lot': a later lot picked while an earlier-expiring sellable lot was left untouched (21 cases in 2026)."],
    ["Partition by SnapshotDate, but future months are unknown.", "Range partitions must exist before rows arrive; a DEFAULT partition would block creating them later.",
      "Load step ensure_snapshot_partitions creates one partition per month present in the batch (36 for R0, +3 per refresh); a quality check fails the run if any row lands outside a partition."],
    ["FEFO check took over 2 minutes.", "Correlated EXISTS over 112K lot-days without an index.", "Index on staging (warehouse, medicine, snapshot date): 0.1 s."],
    ["Warehouse lots referenced batches with no manufacturing record.", "Batches produced before the period of a refresh file (late-arriving dimension).",
      "dim_batch gets a WMS stub (expiry only) that the MES record overwrites when it arrives (SCD1), so no fact row is dropped."],
    ["Replenishment policy needed on dim_medicine (SCD2).", "Adding columns to the SCD2 hash would create fake history versions.",
      "Safety stock, review cycle, lead time, minimum shelf life are Type-1 columns, updated on every version and excluded from the hash."],
    ["The daily DAG changed the 'latest batch' tile.", "It wrote its own row to ops.pipeline_run.", "The daily refresh logs only to transform/query logs; pipeline_run keeps real data batches."],
  ]),

  h1("3. Problem-solving approach for IER DWH and IER BI"),
  h2("IER DWH"),
  bullet([b("Start from the decision. "), "Phase 2's goal is no stockouts, no overstock and no expiry waste, so each design choice had to support one of three questions: what is at risk of running out, what is excess, what will expire."]),
  bullet([b("Profile before modelling. "), "We profiled the three files: 112K lot-day snapshots (6 warehouses, 63 medicines), 561 manufacturing orders, 999 shipment lines; checked flag distributions (FEFO, stockout, near-expiry) and found the vanishing-lot and multi-lot-pick behaviour that shaped the metrics."]),
  bullet([b("Bus matrix first, conformed dimensions. "), "Date, medicine and warehouse are reused from SDI; batch, plant and carrier are new and will be reused by the Phase 3 traceability mart, so the final fact constellation joins on shared keys."]),
  bullet([b("Declare the grain of each fact. "), "Inventory = periodic snapshot (lot x day), production = one row per manufacturing order, replenishment = one row per shipment line. Degenerate keys (lot, order, shipment) keep drill-through to the source."]),
  bullet([b("Compute metrics in the warehouse, not in the BI tool. "), "Days remaining shelf life, expiry bucket, value at risk and FEFO flags are computed at load; days of cover and Stockout Risk % in the materialized views, so every dashboard and future consumer uses one definition."]),
  bullet([b("Make it safe to re-run. "), "Every load is idempotent (ON CONFLICT on natural keys), unknown members (-1) instead of dropped rows, five post-load quality checks that fail the Airflow task, and an append-only history."]),
  h2("IER BI"),
  bullet([b("One brief per dashboard (Lecture 11). "), "IER 1 Executive (COO: is inventory healthy?), IER 2 Regional stockout vs overstock monitor (planner: what to replenish today?), IER 3 Near-expiry risk matrix (warehouse/finance: what to move before it expires?), IER 4 FEFO and replenishment (operations: are we picking right, is supply reliable?). The three dashboards suggested in the project plan are IER 2-4; IER 1 ties them together."]),
  bullet([b("KPI contracts before charts. "), "Each KPI has a definition, SQL, unit, time rule and threshold in the BI Excel file (e.g. FEFO target 98 %, red below 95 %)."]),
  bullet([b("Form follows the question. "), "KPI cards for headline numbers, a stacked bar per warehouse for the stock-status mix, a warehouse x expiry-bucket matrix (only cells with money at risk are coloured), lines for trends and sortable tables for the follow-up list."]),
  bullet([b("One colour per status everywhere: "), "red stockout, orange critical, amber below safety stock, green healthy, violet overstock (deliberately outside the red-amber risk scale). Values are always printed, so colour is never the only signal."]),
  bullet([b("Trust. "), "Every dashboard opens with a freshness strip: last refresh, latest batch, snapshot date and number of partitions, which is what visibly changes in the demo."]),

  ...figure("ier1_executive_R2.png", 1911, 571, "Figure 3 - IER 1 Executive overview after refresh R2 (R2_2026Q2, snapshot through 30 Jun 2026, 42 partitions)."),

  h2("What each dashboard tells the user (after the recorded run)"),
  bullet([b("IER 1 - Executive overview. "), `Stock on hand ${k(R2.stock_value)} at cost after R2. Overstock, not stockout, is the larger money problem: ${n(R2.n_Overstock)} of ${n(R2.lines)} warehouse x medicine lines hold ${k(R2.overstock_value)} (${Math.round(100 * R2.overstock_value / R2.stock_value)} % of stock value). The 'Where to act today' table lists the lines with the highest stockout risk.`]),
  bullet([b("IER 2 - Stockout vs overstock monitor. "), `Critical + stockout lines move with the season: ${n(R0.n_Critical + R0.n_Stockout)} (R0) -> ${n(R1.n_Critical + R1.n_Stockout)} (R1) -> ${n(R2.n_Critical + R2.n_Stockout)} (R2); average stockout risk ${R0.avg_risk} % -> ${R1.avg_risk} % -> ${R2.avg_risk} %. The capacity chart shows how much warehouse space excess stock occupies.`]),
  bullet([b("IER 3 - Near-expiry risk matrix. "), `Expiry exposure comes in waves (late 2024, late 2025). The bigger hidden risk is shelf-life compliance: ${n(R2.below_min_packs)} packs are already below the medicine's minimum remaining shelf life after R2.`]),
  bullet([b("IER 4 - FEFO and replenishment. "), `FEFO compliance (last 30 days) ${R0.fefo30} % -> ${R1.fefo30} % -> ${R2.fefo30} %, below the 98 % target in most warehouses. Inbound replenishment takes about ${Math.round(R2.cycle_q)} days from order to receipt with ${R2.otif_q} % OTIF in the latest quarter, so safety stock should be sized on that real cycle.`]),

  h2("Refresh evidence: the DWH and the dashboards refreshed twice"),
  table([3600, 2304, 2304, 2304], ["Shown on the dashboards", "After R0", "After R1", "After R2"], [
    ["Latest batch / snapshot through", "R0_BASE / 31 Dec 2025", "R1_2026Q1 / 31 Mar 2026", "R2_2026Q2 / 30 Jun 2026"],
    ["Snapshot partitions (months)", n(R0.partitions), n(R1.partitions), n(R2.partitions)],
    ["fact_inventory_snapshot rows", n(R0.rows_snap), n(R1.rows_snap), n(R2.rows_snap)],
    ["Stock on hand (cost)", k(R0.stock_value), k(R1.stock_value), k(R2.stock_value)],
    ["Stockout + critical / below safety stock lines", `${n(R0.n_Stockout + R0.n_Critical)} / ${n(R0["n_Below safety stock"])}`, `${n(R1.n_Stockout + R1.n_Critical)} / ${n(R1["n_Below safety stock"])}`, `${n(R2.n_Stockout + R2.n_Critical)} / ${n(R2["n_Below safety stock"])}`],
    ["Overstock value", k(R0.overstock_value), k(R1.overstock_value), k(R2.overstock_value)],
    ["Value expiring within 90 days", k(R0["exp_0-30 days"] + R0["exp_31-60 days"] + R0["exp_61-90 days"]), k(R1["exp_0-30 days"] + R1["exp_31-60 days"] + R1["exp_61-90 days"]), k(R2["exp_0-30 days"] + R2["exp_31-60 days"] + R2["exp_61-90 days"])],
    ["FEFO compliance, last 30 days", R0.fefo30 + " %", R1.fefo30 + " %", R2.fefo30 + " %"],
  ]),

  h2("Assumptions"),
  bullet("Stock is valued at unit manufacturing cost (SCD2 version valid on the snapshot day), not at selling price."),
  bullet("Average daily demand = packs shipped out of the warehouse, averaged over the trailing 28 snapshot days."),
  bullet("Stock status thresholds: Critical below 0.5 x safety-stock days of cover, Below safety stock below 1 x, Overstock above 4 x (or no demand at all); Stockout Risk % uses safety stock + manufacturing lead time as the horizon."),
  bullet("Days remaining shelf life is recomputed from the expiry and snapshot dates instead of trusting the file's DaysToExpiry; minimum remaining shelf life (180-270 days) comes from master data."),
  bullet("FEFO Compliance % uses the WMS audit flag on lots picked that day; the skip-lot check is our additional, stricter signal."),
  bullet("A shipment's order-to-receipt time starts at the manufacturing order date of its batch."),
  bullet("Oversampled refreshes R1/R2 follow Milestone 1's rules (same quarter last year x 1.06 growth, 0.4 % deliberately malformed rows)."),
  ...figure("ier2_stock_monitor_R2.png", 1914, 684, "Figure 4 - IER 2 Regional stockout vs overstock monitor after R2: stock status per warehouse, average stockout risk, 7-day risk trend, capacity in overstock, days of cover vs thresholds."),
  ...figure("ier3_expiry_matrix_R2.png", 1917, 712, "Figure 5 - IER 3 Near-expiry risk matrix after R2: value at risk per warehouse x 30/60/90-day bucket, three expiry waves (late 2024, late 2025, early 2026), lots to act on."),
  ...figure("ier4_fefo_replenishment_R2.png", 1918, 738, "Figure 6 - IER 4 FEFO compliance & replenishment after R2: FEFO score vs 98 % target, scorecard, OTIF by plant, order-to-receipt cycle, production by plant."),
  ...figure("ier1_executive_R1.png", 1905, 819, "Figure 7 - IER 1 after refresh R1 (R1_2026Q1, 31 Mar 2026, 39 partitions): compare with Figure 3 to see the refresh."),
];

const doc = new Document({
  styles: {
    default: { document: { run: { font: FONT, size: 21 } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 26, bold: true, color: "1F3A5F" }, paragraph: { spacing: { before: 200, after: 80 }, keepNext: true, outlineLevel: 0 } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 22, bold: true, color: "1F3A5F" }, paragraph: { spacing: { before: 140, after: 60 }, keepNext: true, outlineLevel: 1 } },
    ],
  },
  numbering: { config: [{ reference: "bul", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
    style: { paragraph: { indent: { left: 360, hanging: 240 } } } }] }] },
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 720, bottom: 720, left: 697, right: 697 } } },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.RIGHT, children: [
      new TextRun({ text: "Milestone 3 - IER | page ", size: 16, color: "808080" }), new TextRun({ children: [PageNumber.CURRENT], size: 16, color: "808080" })] })] }) },
    children,
  }],
});
Packer.toBuffer(doc).then((buf) => { fs.writeFileSync(path.join(ROOT, "docs", "Milestone.3.Report.docx"), buf); console.log("ok"); });
