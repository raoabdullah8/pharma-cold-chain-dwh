"""Static PNG renders of the 4 data-engineering dashboards (same SQL logic as the Grafana
panels), used in the report. Run after the pipeline: python dashboards/render_png.py"""
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.pipeline.db import Database  # noqa: E402

OUT = Path(__file__).parent / "png"
SURFACE, INK, INK2, GRID = "#fcfcfb", "#0b0b0b", "#52514e", "#e6e5e1"
S1, S2, S3 = "#2a78d6", "#eb6834", "#1baf7a"   # validated categorical slots 1-3, fixed order
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "axes.edgecolor": GRID, "axes.labelcolor": INK2,
                     "xtick.color": INK2, "ytick.color": INK2, "axes.titlesize": 10, "axes.titleweight": "bold",
                     "axes.titlecolor": INK, "figure.facecolor": SURFACE, "axes.facecolor": SURFACE})
db = Database()
BATCHES = ["R0_BASE", "R1_2026Q1", "R2_2026Q2"]
LABEL = {"R0_BASE": "R0 base\n(2023-25)", "R1_2026Q1": "R1\n2026-Q1", "R2_2026Q2": "R2\n2026-Q2"}


def rows(sql):
    return db.query(sql)


def style(ax, grid_axis="y"):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.grid(axis=grid_axis, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def tiles(fig, items, top=0.86):
    n = len(items)
    for i, (label, value) in enumerate(items):
        x = 0.04 + i * (0.92 / n)
        fig.text(x, top, value, fontsize=19, fontweight="bold", color=INK)
        fig.text(x, top - 0.035, label, fontsize=8.5, color=INK2)


def frame(title, subtitle):
    fig = plt.figure(figsize=(12, 6.6))
    fig.text(0.04, 0.95, title, fontsize=15, fontweight="bold", color=INK)
    fig.text(0.04, 0.915, subtitle, fontsize=9, color=INK2)
    return fig


def hbar(ax, labels, values, color, unit=""):
    y = range(len(labels))
    ax.barh(list(y), values, color=color, height=0.6)
    ax.set_yticks(list(y), labels)
    ax.invert_yaxis()
    for i, v in enumerate(values):
        ax.text(v, i, f"  {v:,.2f}{unit}" if v < 100 else f"  {v:,.0f}{unit}", va="center", fontsize=8, color=INK2)
    style(ax, "x")


def grouped(ax, cats, series, colors, names, ylabel=""):
    import numpy as np
    x = np.arange(len(cats))
    w = 0.8 / len(series)
    for i, (vals, c, n) in enumerate(zip(series, colors, names)):
        ax.bar(x + (i - (len(series) - 1) / 2) * w, vals, width=w * 0.92, color=c, label=n)
    ax.set_xticks(x, cats)
    ax.set_ylabel(ylabel)
    ax.set_ylim(0, max(max(v) for v in series) * 1.3)
    ax.legend(frameon=False, fontsize=8, loc="upper right")
    style(ax)


# ------------------------------------------------------------------ 1 batch ingestion
def batch_dashboard():
    total, ok = map(int, rows("SELECT COUNT(*), SUM((status='SUCCESS')::int) FROM ops.batch_load_log")[0])
    loaded, rej = map(int, rows("SELECT SUM(rows_loaded), SUM(rows_rejected) FROM ops.batch_load_log")[0])
    fig = frame("1. Batch Ingestion", "File-watcher -> validation -> COPY into Postgres staging. Source: ops.batch_load_log")
    tiles(fig, [("Batch success rate", f"{100 * ok / total:.0f}%"), ("Files loaded", f"{total}"),
                ("Rows loaded", f"{loaded:,}"), ("Rows rejected by validation", f"{rej:,}")])
    ax1 = fig.add_axes([0.13, 0.08, 0.36, 0.62])
    r = rows("SELECT source_domain, duration_s FROM ops.batch_load_log WHERE batch_id='R0_BASE' ORDER BY duration_s DESC")
    hbar(ax1, [a for a, _ in r], [float(b) for _, b in r], S1, " s")
    ax1.set_title("Load duration per source file (s), base load", loc="left")
    ax2 = fig.add_axes([0.58, 0.08, 0.38, 0.62])
    r = {b: (int(x), int(y)) for b, x, y in rows("SELECT batch_id, SUM(rows_read), SUM(rows_rejected) FROM ops.batch_load_log "
                                                 "WHERE source_key <> '07_iot_streaming_data' OR batch_id='R0_BASE' GROUP BY batch_id")}
    ax2.bar([LABEL[b] for b in BATCHES], [r[b][0] for b in BATCHES], color=S1, width=0.55)
    for i, b in enumerate(BATCHES):
        ax2.text(i, r[b][0], f"{r[b][0]:,}\n({r[b][1]} rejected)", ha="center", va="bottom", fontsize=8, color=INK2)
    ax2.set_title("Rows processed per batch (batch path)", loc="left")
    ax2.set_ylim(0, max(v[0] for v in r.values()) * 1.2)
    ax2.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v / 1000:.0f}k"))
    style(ax2)
    fig.savefig(OUT / "01_batch_ingestion.png", dpi=160)


# ------------------------------------------------------------------ 2 streaming
def stream_dashboard():
    eps, lat, p95, mal, ev = rows("""SELECT ROUND(SUM(events_committed)/SUM(EXTRACT(EPOCH FROM window_end-window_start)),0),
        ROUND(AVG(avg_latency_s)*1000,0), ROUND(AVG(p95_latency_s)*1000,0), SUM(malformed_dropped), SUM(events_committed)
        FROM ops.stream_metrics""")[0]
    fig = frame("2. Streaming Ingestion - IoT telemetry", "Producer replays sensor events, consumer validates and commits "
                "micro-batches of 500. Source: ops.stream_metrics")
    tiles(fig, [("Avg throughput (events/s)", f"{float(eps):,.0f}"), ("Avg end-to-end latency", f"{float(lat):.0f} ms"),
                ("Malformed / dropped", f"{int(mal):,}"), ("Events committed", f"{int(ev):,}")])
    ax1 = fig.add_axes([0.06, 0.08, 0.55, 0.62])
    for b, c in (("R1_2026Q1", S1), ("R2_2026Q2", S2)):
        r = rows(f"SELECT throughput_eps FROM ops.stream_metrics WHERE batch_id='{b}' ORDER BY micro_batch_id")
        ax1.plot(range(1, len(r) + 1), [float(x[0]) for x in r], color=c, linewidth=2, label=b.replace("_", " "))
    ax1.set_title("Stream throughput (events/s) per micro-batch", loc="left")
    ax1.set_xlabel("micro-batch #")
    ax1.legend(frameon=False, fontsize=8)
    style(ax1)
    ax2 = fig.add_axes([0.69, 0.08, 0.28, 0.62])
    r = rows("SELECT batch_id, ROUND(AVG(avg_latency_s)*1000,1), ROUND(AVG(p95_latency_s)*1000,1) FROM ops.stream_metrics GROUP BY 1 ORDER BY 1")
    grouped(ax2, [LABEL[b] for b, _, _ in r], [[float(a) for _, a, _ in r], [float(p) for _, _, p in r]], [S1, S2],
            ["average", "p95"], "ms")
    ax2.set_title("Latency: DB insert - event creation", loc="left")
    fig.savefig(OUT / "02_streaming_ingestion.png", dpi=160)


# ------------------------------------------------------------------ 3 storage
def storage_dashboard():
    dbmb, ddmb = rows("SELECT database_mb, data_dir_mb FROM ops.database_footprint ORDER BY taken_at DESC LIMIT 1")[0]
    star = rows("SELECT SUM(row_count) FROM ops.storage_snapshot WHERE batch_id='R2_2026Q2' AND layer='dwh' AND table_name NOT LIKE 'dwh.mv_%'")[0][0]
    cov = rows("SELECT min_date, max_date, distinct_months, expected_months FROM ops.storage_snapshot WHERE batch_id='R2_2026Q2' AND table_name='dwh.fact_sales'")[0]
    fig = frame("3. Storage & Staging", "Postgres staging (ODS) + DWH after the second refresh. Source: ops.storage_snapshot, ops.database_footprint")
    tiles(fig, [("Database size (pg_database_size)", f"{float(dbmb):,.0f} MB"), ("Data directory (os.path.getsize)", f"{float(ddmb):,.0f} MB"),
                ("Rows in star schema", f"{int(star):,}"), ("Sales fact date coverage", f"{cov[0][:7]} - {cov[1][:7]}")])
    ax1 = fig.add_axes([0.13, 0.13, 0.33, 0.57])
    r = rows("SELECT source_domain, row_count FROM ops.storage_snapshot WHERE batch_id='R2_2026Q2' AND layer='staging' "
             "AND source_domain<>'rejected' ORDER BY row_count DESC")
    tot = sum(int(b) for _, b in r)
    hbar(ax1, [a for a, _ in r], [100 * int(b) / tot for _, b in r], S1, "%")
    ax1.set_title("Share of staging rows by source domain (%)", loc="left")
    ax2 = fig.add_axes([0.56, 0.13, 0.40, 0.57])
    r = {b: (int(s), int(f)) for b, s, f in rows("""SELECT batch_id, SUM(row_count) FILTER (WHERE layer='staging'),
          SUM(row_count) FILTER (WHERE table_name LIKE 'dwh.fact%') FROM ops.storage_snapshot GROUP BY batch_id""")}
    grouped(ax2, [LABEL[b] for b in BATCHES], [[r[b][0] for b in BATCHES], [r[b][1] for b in BATCHES]], [S1, S2],
            ["staging rows", "fact rows"])
    ax2.set_title("Cumulative rows after each refresh (history kept)", loc="left")
    ax2.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v / 1000:.0f}k"))
    fig.text(0.56, 0.015, f"Coverage check: sales fact has {cov[2]} distinct months of {cov[3]} expected.", fontsize=8, color=INK2)
    fig.savefig(OUT / "03_storage.png", dpi=160)


# ------------------------------------------------------------------ 4 query
def query_dashboard():
    n, err = rows("SELECT COUNT(*), ROUND(100.0*SUM((NOT success)::int)/COUNT(*),2) FROM ops.query_log")[0]
    b, o = rows("SELECT ROUND(AVG(duration_ms) FILTER (WHERE variant='base'),1), ROUND(AVG(duration_ms) FILTER (WHERE variant='optimized'),1) "
                "FROM ops.query_log WHERE batch_id='R2_2026Q2'")[0]
    fig = frame("4. Query Performance", "7 dashboard widgets x (base star-join, optimized MV) x 5 runs per refresh. Source: ops.query_log")
    tiles(fig, [("Queries executed", f"{int(n):,}"), ("Query error rate", f"{float(err):.1f}%"),
                ("Avg base query (latest)", f"{float(b):.0f} ms"), ("Avg optimized query (latest)", f"{float(o):.1f} ms")])
    ax1 = fig.add_axes([0.06, 0.13, 0.58, 0.57])
    r = rows("""SELECT widget, ROUND(AVG(duration_ms) FILTER (WHERE variant='base'),1), ROUND(AVG(duration_ms) FILTER (WHERE variant='optimized'),1)
                FROM ops.query_log WHERE batch_id='R2_2026Q2' AND caller='benchmark' GROUP BY 1 ORDER BY 1""")
    grouped(ax1, [w.split("_")[0] for w, _, _ in r], [[float(x) for _, x, _ in r], [float(y) for _, _, y in r]], [S1, S2],
            ["base (star joins)", "optimized (materialized views)"], "ms")
    ax1.set_title("Average execution time per dashboard widget (ms), after refresh 2", loc="left")
    names = {"W1": "channel KPIs", "W2": "revenue trend", "W3": "fast movers", "W4": "slow movers",
             "W5": "forecast vs actual", "W6": "unfulfilled demand", "W7": "sales vs consumption"}
    fig.text(0.06, 0.02, "   ".join(f"{k} {v}" for k, v in names.items()), fontsize=7.5, color=INK2)
    ax2 = fig.add_axes([0.72, 0.13, 0.25, 0.57])
    r = {b: (float(x), float(y)) for b, x, y in rows("""SELECT batch_id, AVG(duration_ms) FILTER (WHERE variant='base'),
          AVG(duration_ms) FILTER (WHERE variant='optimized') FROM ops.query_log GROUP BY 1""")}
    grouped(ax2, [LABEL[b] for b in BATCHES], [[r[b][0] for b in BATCHES], [r[b][1] for b in BATCHES]], [S1, S2],
            ["base", "optimized"], "ms")
    ax2.set_title("Avg query time per refresh", loc="left")
    fig.savefig(OUT / "04_query_performance.png", dpi=160)


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for f in (batch_dashboard, stream_dashboard, storage_dashboard, query_dashboard):
        f()
        print("rendered", f.__name__)
