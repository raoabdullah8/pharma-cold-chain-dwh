"""Streaming ingestion for IoT telemetry (07_iot_streaming_data).

A producer replays the new sensor readings as a live event stream (bursty rate around
STREAM_TARGET_EPS events/second). A consumer validates each event inside try/except, buffers
it, and commits micro-batches of STREAM_MICRO_BATCH events into staging. For every micro-batch
ops.stream_metrics records:

    throughput_eps     = events committed / (window_end - window_start)
    latency            = Timestamp_db_insert - Timestamp_source_row_creation
                         (_ingested_at set by Postgres at insert  -  _emitted_at set by producer)
    malformed_dropped  = counter incremented in the except block of row validation
"""
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from src.ingestion.batch_loader import clear_previous_load, copy_to_staging, known_medicines, write_rejects
from src.ingestion.validate import validate_row
from src.pipeline import config
from src.pipeline.db import Database, q

KEY = "07_iot_streaming_data"


def _utc():
    return datetime.now(timezone.utc)


def stream_file(path, batch_id, run_id=None, db=None, micro_batch=None, target_eps=None, seed=7):
    db = db or Database()
    path = Path(path)
    micro_batch = micro_batch or config.STREAM_MICRO_BATCH
    target_eps = target_eps or config.STREAM_TARGET_EPS
    rng = np.random.default_rng(seed)
    df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
    meds = known_medicines(db)
    clear_previous_load(db, KEY, batch_id, path.name)   # a re-streamed file replaces, never duplicates
    mb_id = int(db.scalar("SELECT COALESCE(MAX(_micro_batch_id), 0) FROM staging.stg_iot_streaming_data") or 0)
    totals = {"events": 0, "committed": 0, "malformed": 0, "micro_batches": 0}
    seen_keys = set()
    records = df.to_dict("records")
    t_stream0 = time.perf_counter()
    for start in range(0, len(records), micro_batch):
        chunk = records[start:start + micro_batch]
        mb_id += 1
        rate = target_eps * rng.uniform(0.55, 1.25)       # bursty producer
        good, bad, emitted = [], [], []
        window_start = _utc()
        t_chunk = time.perf_counter()
        for i, row in enumerate(chunk):
            # producer pacing: event i of this micro-batch is created at t_chunk + i / rate
            delay = t_chunk + i / rate - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            created = _utc()
            try:
                validate_row(row, KEY, meds)
                k = row["SensorReadingID"]
                if k in seen_keys:
                    raise ValueError("duplicate SensorReadingID")
                seen_keys.add(k)
                good.append(row)
                emitted.append(created.isoformat())
            except Exception as exc:  # malformed / dropped record counter
                r = dict(row)
                r["_reason"] = f"STREAM {type(exc).__name__}: {exc}"[:300]
                r["_row_number"] = start + i + 2
                bad.append(r)
        if good:
            g = pd.DataFrame(good)
            copy_to_staging(db, g, KEY, batch_id, path.name,
                            extra={"_emitted_at": emitted, "_micro_batch_id": mb_id})
        if bad:
            write_rejects(db, pd.DataFrame(bad), KEY, batch_id, path.name)
        window_end = _utc()
        lat = db.query(f"""
            SELECT AVG(EXTRACT(EPOCH FROM _ingested_at - _emitted_at)),
                   PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM _ingested_at - _emitted_at)),
                   MAX(EXTRACT(EPOCH FROM _ingested_at - _emitted_at)),
                   AVG(data_latency_seconds), SUM(CASE WHEN late_arrival_flag = 'Y' THEN 1 ELSE 0 END)
            FROM staging.stg_iot_streaming_data WHERE _micro_batch_id = {mb_id}""")[0] if good else (None,) * 5
        dur = (window_end - window_start).total_seconds()
        db.execute(f"""INSERT INTO ops.stream_metrics (run_id, batch_id, stream_name, window_start, window_end,
            events_received, events_committed, malformed_dropped, throughput_eps, avg_latency_s, p95_latency_s,
            max_latency_s, avg_device_latency_s, late_arrivals) VALUES ({q(run_id)}, {q(batch_id)},
            'iot_telemetry', {q(window_start.isoformat())}, {q(window_end.isoformat())}, {len(chunk)}, {len(good)},
            {len(bad)}, {round(len(good) / dur, 2) if dur else 'NULL'}, {lat[0] or 'NULL'}, {lat[1] or 'NULL'},
            {lat[2] or 'NULL'}, {lat[3] or 'NULL'}, {lat[4] or 0});""")
        totals["events"] += len(chunk)
        totals["committed"] += len(good)
        totals["malformed"] += len(bad)
        totals["micro_batches"] += 1
    totals["duration_s"] = round(time.perf_counter() - t_stream0, 2)
    totals["throughput_eps"] = round(totals["committed"] / totals["duration_s"], 1)
    return totals
