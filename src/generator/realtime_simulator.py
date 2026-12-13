"""24/7 real-time operations simulator (Milestone 5 - Enterprise Fact Constellation).

A refresh used to be dropped in the landing zone as 7 finished files at once. Real operations are not
like that: manufacturing releases, shipments, warehouse snapshots, sales and IoT readings are produced
continuously and in parallel. This simulator replays one refresh as a 24/7 stream:

    * the Oversampler generates the next quarter (same generator as Milestones 1-4)
    * one PRODUCER THREAD per source stream (master, manufacturing, shipments, warehouse, sales,
      hospital demand, IoT) emits its records in event-time order, in small chunks, into
      data/landing/_incoming/<batch>/ on an accelerated clock (the whole quarter in `duration_s` seconds,
      i.e. ~90 days of operations compressed into about a minute by default)
    * each thread logs rows, chunks, throughput (rows/s) and the first / last event time it emitted
      to ops.simulator_log (shown on the DE 5 observability dashboard)
    * a COORDINATOR waits for all producers, then publishes the finished files and writes the manifest
      last, so the file-watcher -> master workflow never ingests a half-written stream

    python -m src.generator.realtime_simulator --refresh R1 --duration 60
    (Airflow: DAG pharma_realtime_simulator, conf {"refresh": "R1", "duration_s": 60})
"""
import argparse
import csv
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from src.pipeline import config

STREAMS = {   # source key -> (stream name, event-time column used to order the replay)
    "01_master_data": ("master", None),
    "02_manufacturing_data": ("manufacturing", "BatchReleaseDate"),
    "03_manufacturer_delivery_data": ("shipments", "ActualDeliveryDate"),
    "04_warehouse_data": ("warehouse", "SnapshotDate"),
    "05_pharmacy_sales_data": ("sales", "SalesTimestampUTC"),
    "06_hospital_demand_data": ("hospital", "DemandMonth"),
    "07_iot_streaming_data": ("iot", "EventTimestampUTC"),
}


class Producer(threading.Thread):
    """Replays one source file as a stream of chunks on an accelerated clock."""

    def __init__(self, src: Path, out_dir: Path, stream: str, time_col, duration_s: float, chunks: int):
        super().__init__(name=f"producer-{stream}", daemon=True)
        self.src, self.out, self.stream, self.time_col = src, out_dir / src.name, stream, time_col
        self.duration_s, self.n_chunks = duration_s, chunks
        self.metrics = {}
        self.error = None

    def run(self):
        try:
            started = datetime.now(timezone.utc)
            t0 = time.perf_counter()
            with open(self.src, newline="", encoding="utf-8") as f:
                reader = csv.reader(f)
                header = next(reader)
                rows = list(reader)
            if self.time_col and self.time_col in header:
                i = header.index(self.time_col)
                rows.sort(key=lambda r: r[i] if i < len(r) else "")
                first, last = (rows[0][i], rows[-1][i]) if rows else ("", "")
            else:
                first = last = ""
            n_chunks = max(1, min(self.n_chunks, len(rows)))
            size = -(-len(rows) // n_chunks) if rows else 0
            pause = self.duration_s / n_chunks
            emitted = 0
            with open(self.out, "w", newline="", encoding="utf-8") as out:
                w = csv.writer(out)
                w.writerow(header)
                for c in range(n_chunks):
                    chunk = rows[c * size:(c + 1) * size]
                    w.writerows(chunk)
                    out.flush()
                    emitted += len(chunk)
                    time.sleep(pause)          # wait for the next slice of (accelerated) operating time
            secs = time.perf_counter() - t0
            self.metrics = {"rows": emitted, "chunks": n_chunks, "seconds": round(secs, 2),
                            "rows_per_sec": round(emitted / secs, 1) if secs else 0, "first": first, "last": last,
                            "started": started, "ended": datetime.now(timezone.utc)}
        except Exception as exc:  # noqa: BLE001 - reported by the coordinator
            self.error = exc


def simulate(refresh_key="R1", duration_s=60.0, chunks=30, db=None):
    from src.ingestion.file_watcher import publish
    from src.pipeline import tasks
    from src.pipeline.db import Database, q

    db = db or Database()
    gen = tasks.generate_refresh(refresh_key)                       # next quarter, same generator as before
    batch_id = gen["batch_id"]
    files = [Path(f) for f in gen["files"]]
    incoming = config.LANDING_DIR / "_incoming" / batch_id
    incoming.mkdir(parents=True, exist_ok=True)
    sim_run = f"SIM__{batch_id}__{uuid.uuid4().hex[:6]}"

    producers = []
    for f in files:
        key = next((k for k in STREAMS if f.name.startswith(k)), None)
        if not key:
            continue
        stream, tcol = STREAMS[key]
        producers.append(Producer(f, incoming, stream, tcol, duration_s, 1 if stream == "master" else chunks))
    t0 = time.perf_counter()
    for p in producers:
        p.start()
    for p in producers:                                             # coordinator: wait for every stream
        p.join()
    errors = {p.stream: str(p.error) for p in producers if p.error}
    if errors:
        raise RuntimeError(f"producer threads failed: {errors}")
    for p in producers:
        m = p.metrics
        db.execute(f"""INSERT INTO ops.simulator_log (sim_run_id, batch_id, stream, thread_name, rows_emitted, chunks,
            seconds, rows_per_sec, first_event, last_event, started_at, ended_at) VALUES ({q(sim_run)}, {q(batch_id)},
            {q(p.stream)}, {q(p.name)}, {m['rows']}, {m['chunks']}, {m['seconds']}, {m['rows_per_sec']}, {q(m['first'])},
            {q(m['last'])}, {q(m['started'].isoformat())}, {q(m['ended'].isoformat())})
            ON CONFLICT (sim_run_id, stream) DO NOTHING;""")
    manifest = publish(batch_id, [incoming / f.name for f in files], copy=False)   # files first, manifest last
    try:
        incoming.rmdir()
    except OSError:
        pass
    return {"sim_run_id": sim_run, "batch_id": batch_id, "threads": len(producers),
            "wall_seconds": round(time.perf_counter() - t0, 1), "manifest": str(manifest),
            "streams": {p.stream: p.metrics["rows"] for p in producers}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--refresh", default="R1", choices=list(config.REFRESHES))
    ap.add_argument("--duration", type=float, default=60.0, help="seconds of wall time for one quarter of operations")
    ap.add_argument("--chunks", type=int, default=30)
    a = ap.parse_args()
    print(simulate(a.refresh, a.duration, a.chunks))


if __name__ == "__main__":
    main()
