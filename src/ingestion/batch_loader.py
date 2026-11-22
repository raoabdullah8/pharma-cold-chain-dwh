"""Batch ingestion API: landed CSV -> validated -> Postgres staging (ODS).

    load_file(path, batch_id, run_id) -> dict of metrics

Metrics recorded per file in ops.batch_load_log:
    duration_s      = Timestamp_end - Timestamp_start (read + parse + validate + insert)
    rows_read       = len(df) after loading the pandas dataframe
    rows_loaded / rows_rejected, rows_per_second, status SUCCESS/FAILED (feeds success rate %)
"""
import json
import os
import tempfile
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.ingestion.validate import validate
from src.pipeline.db import Database, q
from src.pipeline.schemas import SOURCES, columns, snake, source_for_file


def _now():
    return datetime.now(timezone.utc)


def clear_previous_load(db, key, batch_id, file_name):
    """Make a re-run of the same file in the same batch idempotent: remove the rows (and rejects)
    a previous attempt left in staging before loading again, so a retry never duplicates data."""
    db.execute(f"DELETE FROM {SOURCES[key]['staging_table']} WHERE _batch_id = {q(batch_id)} "
               f"AND _source_file = {q(file_name)};")
    db.execute(f"DELETE FROM staging.rejected_records WHERE _batch_id = {q(batch_id)} "
               f"AND source_file = {q(file_name)};")


def known_medicines(db: Database):
    rows = db.query("SELECT DISTINCT medicine_id FROM staging.stg_master_data")
    return {r[0] for r in rows}


def write_rejects(db, rejects: pd.DataFrame, key, batch_id, file_name):
    if rejects.empty:
        return
    pk = SOURCES[key]["primary_key"]
    out = pd.DataFrame({
        "_batch_id": batch_id,
        "source_key": key,
        "source_file": file_name,
        "row_number": rejects["_row_number"].values,
        "record_key": rejects[pk].fillna("").astype(str).agg("|".join, axis=1).values,
        "reason": rejects["_reason"].values,
        "raw_record": [json.dumps({k: (None if pd.isna(v) else v) for k, v in r.items()})
                       for r in rejects.drop(columns=["_reason", "_row_number"]).to_dict("records")],
    })
    with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as tmp:
        out.to_csv(tmp.name, index=False)
    try:
        db.copy_csv("staging.rejected_records", tmp.name, list(out.columns))
    finally:
        os.unlink(tmp.name)


def copy_to_staging(db, df: pd.DataFrame, key, batch_id, file_name, extra=None):
    src = SOURCES[key]
    out = df[columns(key)].copy()
    out.columns = [snake(c) for c in out.columns]
    out["_batch_id"] = batch_id
    out["_source_file"] = file_name
    for k, v in (extra or {}).items():
        out[k] = v
    with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as tmp:
        out.to_csv(tmp.name, index=False)
    try:
        db.copy_csv(src["staging_table"], tmp.name, list(out.columns))
    finally:
        os.unlink(tmp.name)


def log_load(db, m):
    cols = ["run_id", "batch_id", "source_key", "source_domain", "file_name", "file_size_mb", "started_at",
            "ended_at", "duration_s", "read_s", "validate_s", "insert_s", "rows_read", "rows_loaded",
            "rows_rejected", "rows_per_second", "status", "error_message"]
    vals = ", ".join(q(m.get(c)) if not isinstance(m.get(c), datetime) else q(m[c].isoformat()) for c in cols)
    db.execute(f"INSERT INTO ops.batch_load_log ({', '.join(cols)}) VALUES ({vals});")


def load_file(path, batch_id, run_id=None, db=None):
    db = db or Database()
    path = Path(path)
    key = source_for_file(path.name)
    if key is None:
        raise ValueError(f"Unrecognised source file: {path.name}")
    m = {"run_id": run_id, "batch_id": batch_id, "source_key": key, "source_domain": SOURCES[key]["domain"],
         "file_name": path.name, "file_size_mb": round(path.stat().st_size / 1e6, 3), "started_at": _now()}
    t0 = time.perf_counter()
    try:
        df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
        m["rows_read"] = len(df)
        t1 = time.perf_counter()
        meds = None if key == "01_master_data" else known_medicines(db)
        clean, rejects = validate(df, key, meds)
        t2 = time.perf_counter()
        clear_previous_load(db, key, batch_id, path.name)
        copy_to_staging(db, clean, key, batch_id, path.name)
        write_rejects(db, rejects, key, batch_id, path.name)
        t3 = time.perf_counter()
        m.update(read_s=round(t1 - t0, 3), validate_s=round(t2 - t1, 3), insert_s=round(t3 - t2, 3),
                 rows_loaded=len(clean), rows_rejected=len(rejects), status="SUCCESS")
    except Exception as exc:  # recorded, then re-raised so Airflow marks the task failed
        m.update(status="FAILED", error_message=f"{type(exc).__name__}: {exc}"[:1000])
        m["ended_at"] = _now()
        m["duration_s"] = round(time.perf_counter() - t0, 3)
        log_load(db, m)
        traceback.print_exc()
        raise
    m["ended_at"] = _now()
    m["duration_s"] = round(time.perf_counter() - t0, 3)
    m["rows_per_second"] = round(m["rows_read"] / m["duration_s"], 2) if m["duration_s"] else None
    log_load(db, m)
    return m
