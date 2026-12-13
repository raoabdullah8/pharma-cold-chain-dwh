"""Analytical query layer: executes every dashboard widget query and logs its performance.

For each widget in sql/queries there is a `base` version (star-schema joins on the facts) and
an `optimized` version (materialized views / pre-aggregates). Each is run BENCH_REPEATS times
per refresh; ops.query_log keeps execution time (ms), rows returned, success/failure, so the
query dashboard can show average execution time per widget, query counts and error rate.
"""
import time
from pathlib import Path

from src.pipeline import config
from src.pipeline.db import Database, q

QUERY_DIR = config.SQL_DIR / "queries"


def widgets():
    out = {}
    for f in sorted(QUERY_DIR.glob("*.sql")):
        widget, variant, _ = f.name.split(".")
        out.setdefault(widget, {})[variant] = f.read_text()
    return out


def log_query(db, run_id, batch_id, widget, variant, ms, rows, ok, err=None, caller="benchmark"):
    db.execute(f"""INSERT INTO ops.query_log (run_id, batch_id, widget, variant, duration_ms, rows_returned, success,
        error_message, caller) VALUES ({q(run_id)}, {q(batch_id)}, {q(widget)}, {q(variant)},
        {round(ms, 3) if ms == ms else 'NULL'}, {rows if rows is not None else 'NULL'}, {str(ok).upper()},
        {q(err)}, {q(caller)});""")


def run_benchmark(batch_id, run_id=None, db=None, repeats=None, variants=("base", "optimized"), prefix=""):
    """prefix limits the run to one mart's widgets, e.g. prefix="I" for the IER widgets."""
    db = db or Database()
    repeats = repeats or config.BENCH_REPEATS
    summary = {}
    for widget, sqls in widgets().items():
        if not widget.startswith(prefix):
            continue
        for variant in variants:
            sql = sqls.get(variant)
            if not sql:
                continue
            times = []
            for _ in range(repeats):
                try:
                    rows, ms = db.timed_query(sql)
                    log_query(db, run_id, batch_id, widget, variant, ms, rows, True)
                    times.append(ms)
                except Exception as exc:
                    log_query(db, run_id, batch_id, widget, variant, float("nan"), None, False, str(exc)[:500])
            summary[(widget, variant)] = round(sum(times) / len(times), 2) if times else None
    return summary


def dashboard_refresh(batch_id, run_id=None, db=None):
    """What a BI tool does on refresh: run each optimized widget query once (counted as active queries)."""
    db = db or Database()
    for widget, sqls in widgets().items():
        try:
            rows, ms = db.timed_query(sqls["optimized"])
            log_query(db, run_id, batch_id, widget, "optimized", ms, rows, True, caller="dashboard_refresh")
        except Exception as exc:
            log_query(db, run_id, batch_id, widget, "optimized", float("nan"), None, False, str(exc)[:500],
                      caller="dashboard_refresh")
