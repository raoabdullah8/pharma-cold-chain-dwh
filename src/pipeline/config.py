"""Central configuration. Every value can be overridden with an environment variable so the
same code runs on a laptop, inside the Airflow containers, or in CI."""
import os
from pathlib import Path

PROJECT_ROOT = Path(os.getenv("PROJECT_ROOT", Path(__file__).resolve().parents[2]))
DATA_DIR = Path(os.getenv("DATA_DIR", PROJECT_ROOT / "data"))

RAW_DIR = DATA_DIR / "raw"                # the 7 provided source CSVs (not committed to git)
LANDING_DIR = DATA_DIR / "landing"        # file-watcher drop zone (bronze)
ARCHIVE_DIR = DATA_DIR / "archive"        # files moved here after a successful load
OVERSAMPLED_DIR = DATA_DIR / "oversampled"  # generator output, one sub-folder per refresh
SQL_DIR = PROJECT_ROOT / "sql"
METRICS_DIR = PROJECT_ROOT / "dashboards" / "metrics"

PG = {
    "host": os.getenv("PGHOST", "localhost"),
    "port": int(os.getenv("PGPORT", "5432")),
    "dbname": os.getenv("PGDATABASE", "pharma_dwh"),
    "user": os.getenv("PGUSER", "postgres"),
    "password": os.getenv("PGPASSWORD", "postgres"),
}
# Directory of the Postgres cluster, used for the OS-level storage footprint metric.
PGDATA = os.getenv("PGDATA_DIR", "")

# Refresh calendar for the oversampling layer. R0 is the provided history (2023-2025).
REFRESHES = {
    "R1": {"label": "R1_2026Q1", "start": "2026-01-01", "end": "2026-03-31", "seed": 2026_1},
    "R2": {"label": "R2_2026Q2", "start": "2026-04-01", "end": "2026-06-30", "seed": 2026_2},
}
GROWTH_YOY = float(os.getenv("GROWTH_YOY", "1.06"))      # 6% year-on-year demand growth
DIRTY_RATE = float(os.getenv("DIRTY_RATE", "0.004"))      # 0.4% deliberately malformed rows

# Streaming simulator settings
STREAM_MICRO_BATCH = int(os.getenv("STREAM_MICRO_BATCH", "500"))
STREAM_TARGET_EPS = int(os.getenv("STREAM_TARGET_EPS", "1500"))   # pacing cap, events / second

# Query benchmark: how many times each dashboard widget query is executed per refresh
BENCH_REPEATS = int(os.getenv("BENCH_REPEATS", "5"))
