"""Automated file-watcher for the landing zone (data/landing).

A refresh is published as a set of CSV files followed by a manifest `_READY__<batch>.json`
(the same idea as Hadoop's _SUCCESS marker). The watcher only reacts to the manifest, so it
never ingests a half-copied file set. For each manifest it:
    1. waits until every listed file has a stable size,
    2. ingests master data first (later files are validated against it),
    3. routes IoT telemetry to the streaming consumer and everything else to the batch loader,
    4. moves processed files to data/archive/<batch>/.

Two ways to run it:
    * as a daemon (watchdog observer):    python -m src.ingestion.file_watcher --daemon
      -> on each manifest it either ingests directly or triggers the Airflow DAG (--trigger-airflow)
    * inside Airflow: the LandingZoneSensor calls `pending_manifests()` in poke mode.
"""
import argparse
import json
import shutil
import threading
import time
from pathlib import Path

from src.pipeline import config
from src.pipeline.schemas import SOURCES, source_for_file

LOAD_ORDER = list(SOURCES.keys())  # 01_master first


def pending_manifests(landing=None):
    landing = Path(landing or config.LANDING_DIR)
    return sorted(landing.glob("_READY__*.json"))


def wait_until_stable(path: Path, checks=3, interval=0.5, timeout=300):
    last, same, t0 = -1, 0, time.time()
    while same < checks:
        size = path.stat().st_size if path.exists() else -1
        same = same + 1 if size == last and size >= 0 else 0
        last = size
        if time.time() - t0 > timeout:
            raise TimeoutError(f"{path} never became stable")
        time.sleep(interval)


def read_manifest(manifest: Path):
    m = json.loads(manifest.read_text())
    files = sorted((manifest.parent / f for f in m["files"]),
                   key=lambda p: LOAD_ORDER.index(source_for_file(p.name)))
    return m["batch_id"], files


def process_manifest(manifest: Path, run_id=None, db=None, archive=True):
    """Ingest every file listed in a manifest. Returns a list of per-file metric dicts."""
    from src.ingestion.batch_loader import load_file
    from src.ingestion.stream_simulator import stream_file

    batch_id, files = read_manifest(manifest)
    results = []
    for f in files:
        wait_until_stable(f)
        key = source_for_file(f.name)
        if SOURCES[key]["mode"] == "stream" and not batch_id.startswith("R0"):
            r = stream_file(f, batch_id, run_id, db)
            r.update(file_name=f.name, mode="stream")
        else:
            r = load_file(f, batch_id, run_id, db)
            r["mode"] = "batch"
        results.append(r)
    if archive:
        dest = config.ARCHIVE_DIR / batch_id
        dest.mkdir(parents=True, exist_ok=True)
        for f in files:
            shutil.move(str(f), dest / f.name)
        shutil.move(str(manifest), dest / manifest.name)
    return results


def publish(batch_id, files, landing=None, copy=True):
    """Drop files into the landing zone and write the manifest last."""
    landing = Path(landing or config.LANDING_DIR)
    landing.mkdir(parents=True, exist_ok=True)
    names = []
    for f in files:
        f = Path(f)
        target = landing / f.name
        (shutil.copy2 if copy else shutil.move)(str(f), target)
        names.append(f.name)
    manifest = landing / f"_READY__{batch_id}.json"
    manifest.write_text(json.dumps({"batch_id": batch_id, "files": names, "published_at": time.time()}))
    return manifest


class LandingZoneWatcher:
    """watchdog-based observer that calls `callback(manifest_path)` for each new manifest."""

    def __init__(self, callback, landing=None):
        from watchdog.events import FileSystemEventHandler
        import os

        # Docker Desktop on Windows does not forward inotify events across containers on a
        # bind mount, so inside Docker we poll the folder instead (WATCHER_POLLING=1).
        if os.getenv("WATCHER_POLLING", "0") == "1":
            from watchdog.observers.polling import PollingObserver as Observer
        else:
            from watchdog.observers import Observer

        self.landing = Path(landing or config.LANDING_DIR)
        self.landing.mkdir(parents=True, exist_ok=True)
        self.callback = callback
        self.seen = set()
        self.lock = threading.Lock()
        watcher = self

        class Handler(FileSystemEventHandler):
            def on_created(self, event):
                watcher._maybe(Path(event.src_path))

            def on_moved(self, event):
                watcher._maybe(Path(event.dest_path))

        self.observer = Observer()
        self.observer.schedule(Handler(), str(self.landing), recursive=False)

    def _maybe(self, p: Path):
        if p.name.startswith("_READY__") and p.suffix == ".json":
            with self.lock:
                if p in self.seen:
                    return
                self.seen.add(p)
            print(f"[file-watcher] manifest detected: {p.name}", flush=True)
            try:
                self.callback(p)
            except Exception as exc:  # keep watching; the DAG's own sensor will still pick the files up
                print(f"[file-watcher] callback failed: {exc}", flush=True)

    def start(self):
        for m in pending_manifests(self.landing):  # files that landed while we were down
            self._maybe(m)
        self.observer.start()
        return self

    def stop(self):
        self.observer.stop()
        self.observer.join()


def _trigger_airflow(manifest: Path):
    """Trigger the SDI pipeline DAG through the Airflow REST API (used in docker-compose)."""
    import base64
    import os
    import urllib.request

    url = os.getenv("AIRFLOW_API", "http://airflow-webserver:8080/api/v1") + "/dags/sdi_dwh_pipeline/dagRuns"
    body = json.dumps({"conf": {"manifest": str(manifest)}}).encode()
    auth = base64.b64encode(f"{os.getenv('AIRFLOW_USER', 'airflow')}:{os.getenv('AIRFLOW_PASSWORD', 'airflow')}".encode()).decode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", "Authorization": f"Basic {auth}"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        print(f"[file-watcher] triggered sdi_dwh_pipeline: HTTP {resp.status}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--daemon", action="store_true")
    ap.add_argument("--trigger-airflow", action="store_true", help="trigger the DAG instead of ingesting directly")
    a = ap.parse_args()
    cb = _trigger_airflow if a.trigger_airflow else (lambda m: print(process_manifest(m)))
    w = LandingZoneWatcher(cb).start()
    print(f"[file-watcher] watching {w.landing}", flush=True)
    try:
        while a.daemon:
            time.sleep(1)
    finally:
        w.stop()


if __name__ == "__main__":
    main()
