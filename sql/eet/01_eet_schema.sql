-- =====================================================================================
-- EET (End-to-End Traceability & Cold-Chain Performance) data mart - gold layer.
--
-- Goal (project plan, Phase 3): strict regulatory compliance, batch cold-chain integrity and
-- excursion alerting. Sources: 03_manufacturer_delivery_data, 04_warehouse_data,
-- 07_iot_streaming_data (+ conformed dim_medicine, dim_warehouse, dim_batch, dim_plant, dim_carrier,
-- dim_date from the SDI and IER marts).
--
-- Facts
--   fact_telemetry_reading     transaction grain : 1 row = 1 sensor reading, RANGE-partitioned by month
--                              on event_date_key; carries the dynamic range validation result
--   fact_thermal_exposure_hourly periodic snapshot: 1 row = device x hour (min / max / avg temperature,
--                              Mean Kinetic Temperature, minutes outside the allowed range)
--   fact_excursion_event       event grain       : 1 row = one continuous temperature excursion
--                              (consecutive out-of-range readings of one device, gaps-and-islands)
--   fact_shipment_traceability accumulating snapshot: 1 row = 1 shipment (SSCC) from dispatch to receipt,
--                              with OTIF, freight cost and in-transit thermal exposure
-- Dimensions (new)
--   dim_device   SCD1 - IoT logger; warehouse-zone logger or in-transit (shipment) logger
--   dim_shipment SCD1 - the in-transit container / vehicle: SSCC, transport mode, carrier, lane
-- =====================================================================================

-- ---------------------------------------------------------------- dim_device (SCD Type 1)
CREATE TABLE IF NOT EXISTS dwh.dim_device (
    device_sk          SERIAL PRIMARY KEY,
    device_id          TEXT NOT NULL UNIQUE,
    device_type        TEXT,
    asset_type         TEXT,           -- WarehouseZone / Shipment
    location_type      TEXT,           -- 'Warehouse zone' / 'In transit'
    warehouse_id       TEXT,           -- zone loggers
    storage_zone_id    TEXT,           -- zone loggers
    storage_condition  TEXT,           -- '2-8 C' (cold chain) / '15-25 C' (ambient)
    shipment_id        TEXT,           -- transit loggers
    min_temp_c         NUMERIC(5,1),   -- allowed range of the goods it monitors
    max_temp_c         NUMERIC(5,1),
    max_humidity_pct   NUMERIC(5,1),
    reading_interval_min INT,          -- 180 for zone loggers, 30 for transit loggers (profiled)
    first_seen_utc     TIMESTAMPTZ,
    last_seen_utc      TIMESTAMPTZ,
    updated_batch_id   TEXT
);

-- ---------------------------------------------------------------- dim_shipment (SCD Type 1) = vehicle / container
CREATE TABLE IF NOT EXISTS dwh.dim_shipment (
    shipment_sk          SERIAL PRIMARY KEY,
    shipment_id          TEXT NOT NULL UNIQUE,
    sscc18               TEXT,
    transport_mode       TEXT,
    cold_chain_required  TEXT,
    carrier_id           TEXT,
    carrier_name         TEXT,
    origin_plant_id      TEXT,
    destination_warehouse_id TEXT,
    lane                 TEXT,          -- 'PLT02 -> WH003'
    seal_number          TEXT,
    distance_miles       INT,
    updated_batch_id     TEXT
);

INSERT INTO dwh.dim_device (device_sk, device_id, location_type) VALUES (-1, 'UNKNOWN', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO dwh.dim_shipment (shipment_sk, shipment_id, lane) VALUES (-1, 'NONE', 'n/a') ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------- fact_telemetry_reading (transaction, partitioned)
CREATE TABLE IF NOT EXISTS dwh.fact_telemetry_reading (
    sensor_reading_id     TEXT NOT NULL,      -- degenerate
    event_date_key        INT  NOT NULL,      -- partition key
    event_ts_utc          TIMESTAMPTZ NOT NULL,
    event_hour_utc        TIMESTAMPTZ NOT NULL,
    device_sk             INT NOT NULL,
    warehouse_sk          INT NOT NULL,       -- -1 for in-transit readings
    shipment_sk           INT NOT NULL,       -- -1 for warehouse readings
    temperature_c         NUMERIC(6,2),
    humidity_pct          NUMERIC(6,2),
    min_temp_c            NUMERIC(5,1),
    max_temp_c            NUMERIC(5,1),
    max_humidity_pct      NUMERIC(5,1),
    -- dynamic range validation (computed, not taken from the device flag)
    temp_deviation_c      NUMERIC(6,2),       -- degrees outside the allowed range (0 = inside)
    temp_excursion        SMALLINT,           -- 1 = temperature outside the allowed range
    humidity_excursion    SMALLINT,
    excursion_severity    TEXT,               -- None / Minor (<= 2 C) / Major (<= 5 C) / Critical (> 5 C)
    device_breach_flag    SMALLINT,           -- the device's own threshold flag, kept for reconciliation
    door_open             SMALLINT,
    shock_g               NUMERIC(6,2),
    battery_pct           NUMERIC(5,1),
    latency_s             INT,
    late_arrival          SMALLINT,
    reading_quality       TEXT,
    source_batch_id       TEXT,
    PRIMARY KEY (sensor_reading_id, event_date_key)
) PARTITION BY RANGE (event_date_key);
CREATE INDEX IF NOT EXISTS ix_ftr_device_ts ON dwh.fact_telemetry_reading (device_sk, event_ts_utc);
CREATE INDEX IF NOT EXISTS ix_ftr_hour ON dwh.fact_telemetry_reading (event_hour_utc);

-- ---------------------------------------------------------------- fact_thermal_exposure_hourly
CREATE TABLE IF NOT EXISTS dwh.fact_thermal_exposure_hourly (
    device_sk              INT NOT NULL,
    hour_utc               TIMESTAMPTZ NOT NULL,
    date_key               INT NOT NULL,
    hour_of_day            SMALLINT,
    warehouse_sk           INT NOT NULL,
    shipment_sk            INT NOT NULL,
    readings               INT,
    min_temp_c             NUMERIC(6,2),
    max_temp_c             NUMERIC(6,2),
    avg_temp_c             NUMERIC(6,2),
    mkt_c                  NUMERIC(6,2),       -- Mean Kinetic Temperature of the hour (dH/R = 10,000 K)
    avg_humidity_pct       NUMERIC(6,2),
    excursion_readings     INT,
    excursion_minutes      INT,                -- readings out of range x 30-minute reading interval
    max_deviation_c        NUMERIC(6,2),
    door_open_readings     INT,
    PRIMARY KEY (device_sk, hour_utc)
);
CREATE INDEX IF NOT EXISTS ix_fteh_date ON dwh.fact_thermal_exposure_hourly (date_key);

-- ---------------------------------------------------------------- fact_excursion_event
CREATE TABLE IF NOT EXISTS dwh.fact_excursion_event (
    excursion_id           TEXT PRIMARY KEY,   -- device_id + start timestamp
    device_sk              INT NOT NULL,
    warehouse_sk           INT NOT NULL,
    shipment_sk            INT NOT NULL,
    start_date_key         INT NOT NULL,
    start_ts_utc           TIMESTAMPTZ NOT NULL,
    end_ts_utc             TIMESTAMPTZ NOT NULL,
    readings               INT,
    duration_minutes       INT,
    peak_temp_c            NUMERIC(6,2),
    peak_deviation_c       NUMERIC(6,2),
    direction              TEXT,               -- 'Too warm' / 'Too cold'
    severity               TEXT,               -- worst reading severity in the event
    door_open_readings     INT,
    detected_batch_id      TEXT
);
CREATE INDEX IF NOT EXISTS ix_fee_start ON dwh.fact_excursion_event (start_ts_utc);

-- ---------------------------------------------------------------- fact_shipment_traceability (accumulating snapshot)
CREATE TABLE IF NOT EXISTS dwh.fact_shipment_traceability (
    shipment_sk             INT PRIMARY KEY,
    dispatch_date_key       INT NOT NULL,
    promised_date_key       INT NOT NULL,
    delivery_date_key       INT NOT NULL,
    plant_sk                INT NOT NULL,
    warehouse_sk            INT NOT NULL,
    carrier_sk              INT NOT NULL,
    lines                   INT,               -- batches on the shipment
    shipped_qty             BIGINT,
    received_qty            BIGINT,
    damaged_qty             BIGINT,
    short_qty               BIGINT,
    shipment_value_usd      NUMERIC(14,2),     -- shipped packs x unit manufacturing cost
    freight_cost_usd        NUMERIC(12,2),
    freight_cost_per_pack   NUMERIC(10,4),
    transit_hours           INT,
    delivery_delay_days     INT,
    on_time_flag            SMALLINT,
    in_full_flag            SMALLINT,
    otif_flag               SMALLINT,
    -- in-transit cold chain (filled from telemetry, updated when telemetry arrives)
    telemetry_readings      INT,
    transit_min_temp_c      NUMERIC(6,2),
    transit_max_temp_c      NUMERIC(6,2),
    transit_mkt_c           NUMERIC(6,2),
    excursion_minutes       INT,
    excursion_events        INT,
    cold_chain_status       TEXT,              -- Compliant / Excursion / No telemetry
    source_batch_id         TEXT
);

-- ---------------------------------------------------------------- excursion alerts (ops)
-- one row per excursion event, raised by the load / micro-batch DAG; Grafana lists the open ones
CREATE TABLE IF NOT EXISTS ops.eet_alert (
    excursion_id     TEXT PRIMARY KEY,
    raised_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    raised_by        TEXT,                -- batch / micro-batch that detected it
    location         TEXT,
    storage_condition TEXT,
    start_ts_utc     TIMESTAMPTZ,
    duration_minutes INT,
    peak_temp_c      NUMERIC(6,2),
    severity         TEXT,
    status           TEXT                 -- 'Open' (detected in a refresh / stream) or 'Historical' (base load)
);
