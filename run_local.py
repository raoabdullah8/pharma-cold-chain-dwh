"""Run the whole enterprise pipeline (SDI + IER + EET marts + AI constellation layer) without Airflow, in the same task order as the DAGs.

    python run_local.py --init          # create schemas (ops, staging, dwh)
    python run_local.py --batch R0      # initial historical load (provided 2023-2025 files)
    python run_local.py --batch R1      # oversample 2026-Q1, land it, file-watcher ingests, DWH refresh
    python run_local.py --batch R2      # same for 2026-Q2

The file-watcher (watchdog) is started for real: files are published to data/landing with a
manifest, the watcher detects the manifest and the ingestion + transformation chain runs.
"""
import argparse
import json
import queue
import time

from src.ingestion.file_watcher import LandingZoneWatcher
from src.pipeline import config, tasks


def run_refresh(batch_key, realtime=False):
    if batch_key == "R0":
        batch_id = tasks.BASE_BATCH
    else:
        batch_id = config.REFRESHES[batch_key]["label"]
    run_id = tasks.new_run_id(batch_id)
    tasks.start_run(batch_id, run_id, triggered_by="file_watcher")
    detected = queue.Queue()
    watcher = LandingZoneWatcher(lambda m: detected.put(m)).start()
    try:
        t0 = time.time()
        if batch_key == "R0":
            print("[oversampling] base load: publishing the provided 2023-2025 files", flush=True)
            tasks.publish_base_history()
        else:
            if realtime:
                from src.generator.realtime_simulator import simulate
                print(f"[simulator] streaming {batch_id} with one producer thread per source", flush=True)
                print(simulate(batch_key, duration_s=20), flush=True)
            else:
                print(f"[oversampling] generating {batch_id}", flush=True)
                gen = tasks.generate_refresh(batch_key)
                print(json.dumps({k: v["rows_written"] for k, v in gen["stats"]["files"].items()}), flush=True)
                tasks.publish_files(batch_id, gen["files"])
        manifest = detected.get(timeout=120)
        print(f"[ingestion] {manifest.name}", flush=True)
        for r in tasks.ingest_manifest(manifest, run_id):
            if r.get("mode") == "stream":
                print(f"   stream {r['file_name']}: {r['committed']} events, {r['malformed']} malformed, "
                      f"{r['throughput_eps']} ev/s", flush=True)
            else:
                print(f"   batch  {r['file_name']}: {r['rows_loaded']} loaded, {r['rows_rejected']} rejected, "
                      f"{r['duration_s']} s", flush=True)
        print("[transform] dimensions", tasks.transform_dimensions(batch_id, run_id), flush=True)
        print("[transform] facts", tasks.transform_facts(batch_id, run_id), flush=True)
        print("[optimize] materialized views", tasks.optimize(batch_id, run_id), flush=True)
        print("[ier] dimensions", tasks.ier_dimensions(batch_id, run_id), flush=True)
        print("[ier] facts", tasks.ier_facts(batch_id, run_id), flush=True)
        print("[ier] daily snapshot layer", tasks.ier_daily_snapshot(batch_id, run_id), flush=True)
        print("[ier] quality checks", tasks.ier_quality_checks(batch_id, run_id), flush=True)
        print("[eet] dimensions", tasks.eet_dimensions(batch_id, run_id), flush=True)
        print("[eet] facts", tasks.eet_facts(batch_id, run_id), flush=True)
        print("[eet] views", tasks.eet_refresh_views(batch_id, run_id), flush=True)
        print("[eet] quality checks", tasks.eet_quality_checks(batch_id, run_id), flush=True)
        print("[ai] dependency check", tasks.marts_ready(batch_id, ["sdi_mart", "ier_mart", "eet_mart"]), flush=True)
        print("[ai] 360 fact", tasks.ai_facts(batch_id, run_id), flush=True)
        print("[ai] views", tasks.ai_refresh_views(batch_id, run_id), flush=True)
        print("[ai] quality checks", tasks.ai_quality_checks(batch_id, run_id), flush=True)
        print("[query] benchmark", tasks.benchmark_queries(batch_id, run_id), flush=True)
        print("[storage]", tasks.capture_storage(batch_id, run_id), flush=True)
        print("[sla]", tasks.sla_check(batch_id, run_id), flush=True)
        tasks.end_run(run_id, "SUCCESS")
        print(f"[done] {batch_id} in {time.time() - t0:.1f}s", flush=True)
    except Exception:
        tasks.end_run(run_id, "FAILED")
        raise
    finally:
        watcher.stop()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--init", action="store_true")
    ap.add_argument("--batch", choices=["R0", "R1", "R2"])
    ap.add_argument("--realtime", action="store_true", help="R1/R2: stream the refresh with the multi-threaded simulator")
    a = ap.parse_args()
    if a.init:
        tasks.init_database()
        print("schemas created")
    if a.batch:
        run_refresh(a.batch, a.realtime)


if __name__ == "__main__":
    main()
