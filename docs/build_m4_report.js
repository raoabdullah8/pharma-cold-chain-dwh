// Builds docs/Milestone.4.Report.docx (then converted to Milestone.4.Report.pdf).
// node docs/build_m4_report.js docs/m4_metrics.json docs/m4_tiles.json
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, ImageRun, HeadingLevel,
  AlignmentType, WidthType, ShadingType, BorderStyle, LevelFormat, Footer, PageNumber,
} = require("docx");

const J = JSON.parse(fs.readFileSync(process.argv[2]));
const T = JSON.parse(fs.readFileSync(process.argv[3]));
const E0 = J.ev.R0_BASE, E1 = J.ev.R1_2026Q1, E2 = J.ev.R2_2026Q2, F = J.final;
const row = (arr, key) => Object.fromEntries(arr.map((r) => [r[0], r]));
const bq = row(F.bench), tq = row(F.eet_transform_s), mb = row(F.microbatch_runs), tr = Object.fromEntries(F.trace);
const sev = Object.fromEntries(F.severity);
const car = row(F.carriers);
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
    new Paragraph({ alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 80, after: 40 },
      children: [new ImageRun({ type: "png", data: fs.readFileSync(path.join(ROOT, "docs", "eet_png", file)),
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
          data: fs.readFileSync(path.join(ROOT, "docs", "eet_png", it[0])),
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
  new Paragraph({ spacing: { after: 40 }, children: [new TextRun({ text: "Milestone 4 - End-to-End Traceability (EET) Data Mart and BI", bold: true, size: 32, color: "1F3A5F" })] }),
  p([new TextRun({ text: "Intelligent Data Architectures, Fall 2026 | Group: Rao Abdullah (29006), Mustafa Ghani (29281) | GitHub: github.com/raoabdullah8/pharma-cold-chain-dwh", size: 19, color: "595959" })]),
  p(["We built Phase 3 of the project plan: an EET star schema for cold-chain compliance and batch traceability that reuses the SDI and IER dimensions (date, warehouse, medicine, batch, plant, carrier), an Airflow task group that loads it on every refresh plus a micro-batch DAG that processes the sensor stream every 2 minutes, and four Grafana dashboards. We loaded the 2023-2025 history (R0) and refreshed the warehouse and the dashboards twice (R1 = 2026-Q1, R2 = 2026-Q2). Every number and screenshot below comes from that run."]),

  h1("1. Brief analysis of the data engineering dashboards"),
  p(["The four Milestone 1 data-engineering dashboards needed no change: EET writes to the same ops tables. Figure 1 shows them after R2; Figure 2 shows where EET sits in the pipeline and how the micro-batch DAG behaves."]),
  bullet([b("Batch ingestion. "), `100 % batch success over 19 files. R0 loaded ${n(934448)} rows with zero rejects; R1 quarantined 530 of 130,922 rows (0.4 %) and R2 149 of 35,745: exactly the injected bad rows. The sales file repaired in Milestone 3 loaded all 500,000 rows.`]),
  bullet([b("Streaming ingestion. "), `IoT telemetry streamed at about 1,000 events/s with ~240 ms average end-to-end latency; 43,261 events committed and 176 malformed events dropped in the two refreshes. This stream is now the main EET input: ${n(E2.readings_cum)} readings in fact_telemetry_reading after R2.`]),
  bullet([b("Micro-batch processing. "), `eet_telemetry_microbatch runs every 2 minutes. Only the runs right after a load do work (R0: ${Math.round(+mb.EET_STREAM__R0_BASE[2])} s for 293K readings; R1 ${(+mb.EET_STREAM__R1_2026Q1[2]).toFixed(1)} s; R2 ${(+mb.EET_STREAM__R2_2026Q2[2]).toFixed(1)} s); every other run finds no rows after its watermark and skips in about 2 s (pink in Figure 2b).`]),
  bullet([b("Storage. "), "The database grew to 1.14 GB; coverage is complete for all 42 months. The telemetry fact is split into 42 monthly partitions, so a refresh only touches the three new months."]),
  bullet([b("Query performance. "), `0 % error rate on 627 queries. The six EET widgets average ${Math.round(+bq.R0_BASE[1])} / ${Math.round(+bq.R1_2026Q1[1])} / ${Math.round(+bq.R2_2026Q2[1])} ms as star joins (the alert list re-detects excursions with window functions) and ${(+bq.R0_BASE[2]).toFixed(1)} / ${(+bq.R1_2026Q1[2]).toFixed(1)} / ${(+bq.R2_2026Q2[2]).toFixed(1)} ms on the materialized views, about 40x faster. All EET steps took ${Math.round(+tq.R0_BASE[1])} s for R0 and ${Math.round(+tq.R1_2026Q1[1])} / ${Math.round(+tq.R2_2026Q2[1])} s per refresh on the Docker laptop.`]),
  grid([
    ["de1_batch_ingestion_R2.png", 1689, 789, "Figure 1a - Batch ingestion after R2"],
    ["de2_streaming_R2.png", 1693, 714, "Figure 1b - Streaming ingestion (IoT)"],
    ["de3_storage_R2.png", 1692, 778, "Figure 1c - Storage: 42/42 months complete"],
    ["de4_query_performance_R2.png", 1690, 766, "Figure 1d - Query performance: 0 % errors, base vs optimized"],
  ]),
  ...figure("airflow_sdi_dwh_pipeline_graph.png", 1405, 140, "Figure 2a - sdi_dwh_pipeline: eet_mart runs after ier_mart because it reuses the batch, plant and carrier dimensions."),
  ...figure("airflow_eet_microbatch_grid.png", 960, 230, "Figure 2b - eet_telemetry_microbatch every 2 minutes: green = processed new telemetry (R0 at 17:36, R1 at 17:56), pink = nothing new, skipped."),

  h1("2. Implementation problems in EET DWH and EET BI, and our solutions"),
  table([2900, 3800, 3812], ["Problem", "Root cause", "Solution"], [
    ["Excursion time was 6x too low for warehouse zones.", "We first assumed every logger reads every 30 minutes; profiling showed zone loggers read every 3 hours and transit loggers every 30 minutes.",
      "Reading interval stored per device in dim_device (180 / 30 min); excursion minutes = out-of-range readings x interval; event duration = end - start + one interval."],
    ["One excursion produced dozens of alerts.", "Each out-of-range reading was treated as a separate incident.",
      "Gaps-and-islands with two ROW_NUMBERs groups consecutive out-of-range readings of a device into one event with start, end, peak and severity; one alert per event."],
    ["The device's own breach flag was not trustworthy as the compliance rule.", "It is a device setting, and the allowed range depends on the goods (2-8 C or 15-25 C).",
      "Dynamic range validation in the load: deviation from the range carried by each reading, severity Minor / Major / Critical; the device flag is kept only to reconcile."],
    ["Stream and batch could double-load readings.", "The micro-batch DAG and the eet_mart group both process telemetry, and streamed rows arrive while a refresh is still running.",
      "Every step is idempotent (ON CONFLICT on reading id + partition key; hourly and event tables are upserted); the micro-batch uses a watermark on staging _ingested_at."],
    ["Late or out-of-order readings changed hours already aggregated.", "Telemetry arrives with up to minutes of latency (5,260 late readings).",
      "The hourly step recomputes every device-hour touched by the batch, not only new hours."],
    ["Shipments could arrive before their delivery record and vice versa.", "Telemetry and the delivery file are different sources and can land in different batches.",
      "Telemetry-only shipments get a minimal dim_shipment member; the accumulating snapshot is re-updated whenever either side arrives."],
    ["Batch exposure in storage was unknown.", "Inventory tells where a batch is (zone, day); telemetry tells what a zone went through; nothing joined them.",
      "mv_eet_batch_traceability joins lot-days to zone-days with excursions; it also revealed that only 14 of 84 zones have a logger."],
    ["Dashboard charts were unreadable.", "The 60-day temperature lines sat on a 2023-2026 axis; one chart mixed USD/pack with %; dates showed 05:00 times.",
      "EET 2 opens on the last 12 months with the 2 / 8 C limits as dashed lines; freight shown only as % of value (USD in the scorecard); dates formatted as text."],
  ]),

  h1("3. Problem-solving approach for EET DWH and EET BI"),
  h2("EET DWH"),
  bullet([b("Start from the regulatory question. "), "Phase 3 asks whether every batch stayed within its range from plant to warehouse and whether we can alert in time. That gave the three grains: reading, excursion event, shipment, plus the batch trace."]),
  bullet([b("Profile the stream before modelling. "), "336K readings from 24 zone loggers and 960 transit loggers, reading intervals, range per reading, 912 out-of-range readings (none in transit), 5,260 late arrivals."]),
  bullet([b("Complete the fact constellation. "), "Reuse every conformed dimension (date, warehouse, medicine from SDI; batch, plant, carrier from IER); add only device and shipment (the vehicle / container). The bus matrix in the DWH Excel shows all nine facts."]),
  bullet([b("Compute compliance in the warehouse. "), "Deviation, severity, excursion minutes, Mean Kinetic Temperature (USP <1079>, dH/R = 10,000 K) and events are calculated at load, so dashboards, alerts and the trace all use one definition."]),
  bullet([b("Two paths, one SQL. "), "Event-driven refresh (eet_mart) and a 2-minute micro-batch DAG run the same idempotent steps; partitions per month keep both fast; six quality checks fail the task on any inconsistency."]),
  h2("EET BI"),
  bullet([b("One brief per dashboard (Lecture 11). "), "EET 1 compliance overview (QA: what must be reviewed?), EET 2 live heatmaps (facilities: which zone fails, when?), EET 3 carrier OTIF and freight (logistics: which carriers?), EET 4 batch traceability (QA / regulatory: release, quarantine or recall?). EET 2 and 3 are the two dashboards the project plan asks for."]),
  bullet([b("Heatmaps as matrices. "), "Zone x day and zone x time-of-day tables where only cells with an excursion are coloured, on one ordered amber-orange-red scale; empty cells stay blank so the eye goes to the problems."]),
  bullet([b("Consistent encoding. "), "Cold chain violet, ambient blue in every chart; limits drawn as dashed reference lines; status shown as coloured text plus its label."]),
  ...figure("eet1_compliance_R2.png", 1693, 837, "Figure 3 - EET 1 Cold-chain compliance overview after R2 (R2_2026Q2, telemetry through 30 Jun 2026, 42 partitions)."),

  h2("What each dashboard tells the user (after the recorded run)"),
  bullet([b("EET 1 - Compliance overview. "), `${T.R2.in_range} % of readings were in range in the last 30 days, but that still means ${T.R2.events} excursion events (${T.R2.hours} h). ${T.R2.alerts} alerts are open from the two refreshes, and ${T.R2.review} of ${n(F.batches_traced)} batches need QA review.`]),
  bullet([b("EET 2 - Excursion heatmaps. "), `All ${n(E2.events_total)} excursion events happened in warehouse zones; no in-transit reading left its range. Cold-chain zones produce ${Math.round(100 * E2.events_cold_total / E2.events_total)} % of events, led by ${F.top_zones[0][0]} (${F.top_zones[0][2]} events), and the time-of-day matrix shows excursions spread across all times of day rather than one shift.`]),
  bullet([b("EET 3 - Carrier OTIF & freight. "), `Air (MedExpress) is the most reliable at ${car["MedExpress Air Cargo"][3]} % OTIF but costs ${car["MedExpress Air Cargo"][5]} % of the goods' value in freight; road carriers cost 7.5-9.3 % at 86-89 % OTIF.`]),
  bullet([b("EET 4 - Batch traceability. "), `${tr["Compliant"]} batches are compliant end to end, ${tr["Review: excursion exposure"]} need review and ${tr["Gap: no transit telemetry"]} have no transit telemetry. Only ${F.monitored_zones} of ${F.zones_total} storage zones have a logger, the largest compliance gap.`]),

  h2("Refresh evidence: the DWH and the dashboards refreshed twice"),
  table([3600, 2304, 2304, 2304], ["Shown on the dashboards", "After R0", "After R1", "After R2"], [
    ["Latest batch / telemetry through", "R0_BASE / 31 Dec 2025", "R1_2026Q1 / 31 Mar 2026", "R2_2026Q2 / 30 Jun 2026"],
    ["Telemetry partitions (months)", n(E0.partitions), n(E1.partitions), n(E2.partitions)],
    ["Readings in fact_telemetry_reading", n(E0.readings_cum), n(E1.readings_cum), n(E2.readings_cum)],
    ["Readings in range, last 30 days", T.R0.in_range + " %", T.R1.in_range + " %", T.R2.in_range + " %"],
    ["Excursion events / hours, last 30 days", `${T.R0.events} / ${T.R0.hours} h`, `${T.R1.events} / ${T.R1.hours} h`, `${T.R2.events} / ${T.R2.hours} h`],
    ["Open excursion alerts", String(T.R0.alerts), String(T.R1.alerts), String(T.R2.alerts)],
    ["Batches needing QA review", String(T.R0.review), String(T.R1.review), String(T.R2.review)],
    ["Carrier OTIF, latest quarter", T.R0.otif + " %", T.R1.otif + " %", T.R2.otif + " %"],
  ]),
  h2("Assumptions"),
  bullet("The allowed range of a reading is the one the logger reports for the goods it monitors (2-8 C cold chain, 15-25 C ambient); humidity limit 65-75 %."),
  bullet("Excursion time = out-of-range readings x the logger's reading interval (zone 3 h, transit 30 min), profiled from the data."),
  bullet("Severity by deviation from the range: Minor <= 2 C, Major <= 5 C, Critical > 5 C. Excursions found in the base load are 'Historical' alerts; from refreshes they are 'Open'."),
  bullet("MKT uses the USP default activation energy (dH/R = 10,000 K)."),
  bullet("A batch is exposed in storage if it sat in a monitored zone on a day that zone had an excursion; exposure in the 70 unmonitored zones is unknown."),
  bullet("Shipment value is shipped packs at unit manufacturing cost; a shipment is OTIF only if all its lines are."),
  ...figure("eet2_heatmaps_R2.png", 1764, 688, "Figure 4 - EET 2 Live temperature & humidity excursion heatmaps after R2: zone x day, zone x time of day, transit by carrier, cold-chain temperature vs the 2-8 C limits."),
  ...figure("eet3_carrier_otif_R2.png", 1768, 621, "Figure 5 - EET 3 Carrier OTIF & freight cost efficiency after R2."),
  ...figure("eet4_traceability_R2.png", 1765, 588, "Figure 6 - EET 4 End-to-end batch traceability after R2: plant -> shipment -> carrier -> warehouse -> storage zones."),
  ...figure("eet1_compliance_R1.png", 1692, 840, "Figure 7 - EET 1 after refresh R1 (R1_2026Q1, 31 Mar 2026, 39 partitions, 74 open alerts): compare with Figure 3."),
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
      new TextRun({ text: "Milestone 4 - EET | page ", size: 16, color: "808080" }), new TextRun({ children: [PageNumber.CURRENT], size: 16, color: "808080" })] })] }) },
    children,
  }],
});
Packer.toBuffer(doc).then((buf) => { fs.writeFileSync(path.join(ROOT, "docs", "Milestone.4.Report.docx"), buf); console.log("ok"); });
