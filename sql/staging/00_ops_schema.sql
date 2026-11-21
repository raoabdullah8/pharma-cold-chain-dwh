-- Observability (ops) schema: every pipeline layer writes its run metrics here.
-- The four data-engineering dashboards (batch ingestion, streaming, storage, query) read only
-- from these tables, so they refresh automatically after every pipeline run.
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.pipeline_run (
    run_id        TEXT PRIMARY KEY,
    batch_id      TEXT NOT NULL,             -- R0_BASE, R1_2026Q1, R2_2026Q2
    triggered_by  TEXT,                       -- airflow / file_watcher / manual
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at      TIMESTAMPTZ,
    status        TEXT NOT NULL DEFAULT 'RUNNING'
);

-- Batch ingestion dashboard
CREATE TABLE IF NOT EXISTS ops.batch_load_log (
    load_id          BIGSERIAL PRIMARY KEY,
    run_id           TEXT,
    batch_id         TEXT NOT NULL,
    source_key       TEXT NOT NULL,
    source_domain    TEXT,
    file_name        TEXT NOT NULL,
    file_size_mb     NUMERIC(12,3),
    started_at       TIMESTAMPTZ NOT NULL,
    ended_at         TIMESTAMPTZ,
    duration_s       NUMERIC(12,3),          -- Timestamp_end - Timestamp_start
    read_s           NUMERIC(12,3),          -- read + parse
    validate_s       NUMERIC(12,3),
    insert_s         NUMERIC(12,3),          -- COPY into staging
    rows_read        BIGINT,                 -- len(df)
    rows_loaded      BIGINT,
    rows_rejected    BIGINT,
    rows_per_second  NUMERIC(14,2),
    status           TEXT NOT NULL,          -- SUCCESS / FAILED
    error_message    TEXT
);

-- Streaming ingestion dashboard (one row per micro-batch)
CREATE TABLE IF NOT EXISTS ops.stream_metrics (
    micro_batch_id    BIGSERIAL PRIMARY KEY,
    run_id            TEXT,
    batch_id          TEXT NOT NULL,
    stream_name       TEXT NOT NULL,
    window_start      TIMESTAMPTZ NOT NULL,
    window_end        TIMESTAMPTZ NOT NULL,
    events_received   INT NOT NULL,
    events_committed  INT NOT NULL,
    malformed_dropped INT NOT NULL,          -- try/except counter during row validation
    throughput_eps    NUMERIC(12,2),         -- committed / window duration
    avg_latency_s     NUMERIC(12,4),         -- db insert ts - source row creation ts
    p95_latency_s     NUMERIC(12,4),
    max_latency_s     NUMERIC(12,4),
    avg_device_latency_s NUMERIC(12,2),      -- device -> gateway delay carried in the data
    late_arrivals     INT
);

-- Storage dashboard (snapshot after each run)
CREATE TABLE IF NOT EXISTS ops.storage_snapshot (
    snapshot_id      BIGSERIAL PRIMARY KEY,
    run_id           TEXT,
    batch_id         TEXT NOT NULL,
    taken_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    layer            TEXT NOT NULL,          -- staging / dwh
    table_name       TEXT NOT NULL,
    source_domain    TEXT,
    row_count        BIGINT,
    size_mb          NUMERIC(14,3),
    min_date         DATE,
    max_date         DATE,
    distinct_months  INT,
    expected_months  INT
);
CREATE TABLE IF NOT EXISTS ops.database_footprint (
    run_id           TEXT,
    batch_id         TEXT NOT NULL,
    taken_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    database_mb      NUMERIC(14,3),          -- pg_database_size
    data_dir_mb      NUMERIC(14,3),          -- os.path.getsize walk of the Postgres data dir
    landing_mb       NUMERIC(14,3)
);

-- Query performance dashboard
CREATE TABLE IF NOT EXISTS ops.query_log (
    query_log_id     BIGSERIAL PRIMARY KEY,
    run_id           TEXT,
    batch_id         TEXT NOT NULL,
    widget           TEXT NOT NULL,          -- dashboard widget / KPI card the query feeds
    variant          TEXT NOT NULL,          -- base (star join) / optimized (MV / aggregate)
    executed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    duration_ms      NUMERIC(12,3),
    rows_returned    INT,
    success          BOOLEAN NOT NULL,
    error_message    TEXT,
    caller           TEXT DEFAULT 'benchmark' -- benchmark / dashboard_refresh
);

-- Transformation layer
CREATE TABLE IF NOT EXISTS ops.etl_watermark (
    target_table     TEXT PRIMARY KEY,
    last_batch_id    TEXT,
    updated_at       TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.transform_log (
    transform_id     BIGSERIAL PRIMARY KEY,
    run_id           TEXT,
    batch_id         TEXT NOT NULL,
    step             TEXT NOT NULL,
    started_at       TIMESTAMPTZ NOT NULL,
    duration_s       NUMERIC(12,3),
    rows_affected    BIGINT,
    status           TEXT NOT NULL,
    error_message    TEXT
);
