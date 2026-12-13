-- EET fact loads for one staging batch. Every step is idempotent, so the same SQL is run by the
-- event-driven pipeline (whole refresh) and by the high-frequency micro-batch DAG (rows streamed so far).

-- @step ensure_telemetry_partitions
DO $$
DECLARE m DATE;
BEGIN
    FOR m IN SELECT DISTINCT DATE_TRUNC('month', event_timestamp_utc AT TIME ZONE 'UTC')::date
             FROM staging.stg_iot_streaming_data
             WHERE _batch_id = ':batch_id' AND event_timestamp_utc IS NOT NULL
    LOOP
        EXECUTE format('CREATE TABLE IF NOT EXISTS dwh.fact_telemetry_reading_%s PARTITION OF dwh.fact_telemetry_reading '
                       'FOR VALUES FROM (%s) TO (%s)',
                       TO_CHAR(m, 'YYYYMM'), TO_CHAR(m, 'YYYYMMDD'), TO_CHAR((m + INTERVAL '1 month')::date, 'YYYYMMDD'));
    END LOOP;
END $$;

-- @step fact_telemetry_reading
-- dynamic range validation: each reading is checked against the allowed range of the goods it monitors
INSERT INTO dwh.fact_telemetry_reading (sensor_reading_id, event_date_key, event_ts_utc, event_hour_utc, device_sk,
    warehouse_sk, shipment_sk, temperature_c, humidity_pct, min_temp_c, max_temp_c, max_humidity_pct,
    temp_deviation_c, temp_excursion, humidity_excursion, excursion_severity, device_breach_flag, door_open,
    shock_g, battery_pct, latency_s, late_arrival, reading_quality, source_batch_id)
SELECT r.sensor_reading_id,
       CAST(TO_CHAR(r.event_timestamp_utc AT TIME ZONE 'UTC', 'YYYYMMDD') AS INT),
       r.event_timestamp_utc,
       DATE_TRUNC('hour', r.event_timestamp_utc),
       COALESCE(d.device_sk, -1), COALESCE(w.warehouse_sk, -1), COALESCE(s.shipment_sk, -1),
       r.temperature_c, r.relative_humidity_pct, r.storage_min_temp_c, r.storage_max_temp_c, r.max_humidity_pct,
       r.dev, CASE WHEN r.dev > 0 THEN 1 ELSE 0 END,
       CASE WHEN r.relative_humidity_pct > r.max_humidity_pct THEN 1 ELSE 0 END,
       CASE WHEN r.dev = 0 THEN 'None' WHEN r.dev <= 2 THEN 'Minor' WHEN r.dev <= 5 THEN 'Major' ELSE 'Critical' END,
       CASE WHEN r.threshold_breach_flag = 'Y' THEN 1 ELSE 0 END,
       CASE WHEN r.door_open_flag = 'Y' THEN 1 ELSE 0 END,
       r.shock_g, r.battery_level_pct, r.data_latency_seconds,
       CASE WHEN r.late_arrival_flag = 'Y' THEN 1 ELSE 0 END, r.reading_quality, r._batch_id
FROM (SELECT x.*, ROUND(GREATEST(x.storage_min_temp_c - x.temperature_c, x.temperature_c - x.storage_max_temp_c, 0)::numeric, 2) AS dev
      FROM staging.stg_iot_streaming_data x
      WHERE x._batch_id = ':batch_id' AND x.sensor_reading_id IS NOT NULL AND x.event_timestamp_utc IS NOT NULL
        AND x.temperature_c IS NOT NULL) r
LEFT JOIN dwh.dim_device d ON d.device_id = r.device_id
LEFT JOIN dwh.dim_warehouse w ON w.warehouse_id = r.warehouse_id
LEFT JOIN dwh.dim_shipment s ON s.shipment_id = r.shipment_id
ON CONFLICT (sensor_reading_id, event_date_key) DO NOTHING;

-- @step fact_thermal_exposure_hourly
-- recompute every device-hour touched by this batch (late readings update their hour);
-- excursion minutes = out-of-range readings x the logger's reading interval (zone 180 min, transit 30 min)
INSERT INTO dwh.fact_thermal_exposure_hourly (device_sk, hour_utc, date_key, hour_of_day, warehouse_sk, shipment_sk,
    readings, min_temp_c, max_temp_c, avg_temp_c, mkt_c, avg_humidity_pct, excursion_readings, excursion_minutes,
    max_deviation_c, door_open_readings)
SELECT f.device_sk, f.event_hour_utc,
       CAST(TO_CHAR(f.event_hour_utc AT TIME ZONE 'UTC', 'YYYYMMDD') AS INT),
       EXTRACT(HOUR FROM f.event_hour_utc AT TIME ZONE 'UTC')::smallint,
       MAX(f.warehouse_sk), MAX(f.shipment_sk), COUNT(*),
       MIN(f.temperature_c), MAX(f.temperature_c), ROUND(AVG(f.temperature_c), 2),
       -- Mean Kinetic Temperature (USP <1079>): dH/R = 10,000 K
       ROUND((10000.0 / -LN(AVG(EXP(-10000.0 / (f.temperature_c + 273.15)))) - 273.15)::numeric, 2),
       ROUND(AVG(f.humidity_pct), 2),
       SUM(f.temp_excursion), SUM(f.temp_excursion) * MAX(dv.reading_interval_min), MAX(f.temp_deviation_c), SUM(f.door_open)
FROM dwh.fact_telemetry_reading f
JOIN dwh.dim_device dv ON dv.device_sk = f.device_sk
WHERE (f.device_sk, f.event_hour_utc) IN (SELECT DISTINCT device_sk, event_hour_utc FROM dwh.fact_telemetry_reading
                                          WHERE source_batch_id = ':batch_id')
GROUP BY f.device_sk, f.event_hour_utc
ON CONFLICT (device_sk, hour_utc) DO UPDATE SET readings = EXCLUDED.readings, min_temp_c = EXCLUDED.min_temp_c,
    max_temp_c = EXCLUDED.max_temp_c, avg_temp_c = EXCLUDED.avg_temp_c, mkt_c = EXCLUDED.mkt_c,
    avg_humidity_pct = EXCLUDED.avg_humidity_pct, excursion_readings = EXCLUDED.excursion_readings,
    excursion_minutes = EXCLUDED.excursion_minutes, max_deviation_c = EXCLUDED.max_deviation_c,
    door_open_readings = EXCLUDED.door_open_readings;

-- @step fact_excursion_event
-- gaps-and-islands: consecutive out-of-range readings of one device form one excursion event
WITH dev AS (SELECT DISTINCT device_sk FROM dwh.fact_telemetry_reading WHERE source_batch_id = ':batch_id'),
seq AS (
    SELECT f.*, ROW_NUMBER() OVER (PARTITION BY f.device_sk ORDER BY f.event_ts_utc)
              - ROW_NUMBER() OVER (PARTITION BY f.device_sk, f.temp_excursion ORDER BY f.event_ts_utc) AS grp
    FROM dwh.fact_telemetry_reading f JOIN dev USING (device_sk)
), ev AS (
    SELECT device_sk, grp, MIN(event_ts_utc) AS start_ts, MAX(event_ts_utc) AS end_ts, COUNT(*) AS n,
           MAX(warehouse_sk) AS warehouse_sk, MAX(shipment_sk) AS shipment_sk,
           MAX(temp_deviation_c) AS peak_dev,
           CASE WHEN SUM(CASE WHEN temperature_c > max_temp_c THEN 1 ELSE 0 END) >= SUM(CASE WHEN temperature_c < min_temp_c THEN 1 ELSE 0 END)
                THEN 'Too warm' ELSE 'Too cold' END AS direction,
           (ARRAY_AGG(temperature_c ORDER BY temp_deviation_c DESC))[1] AS peak_temp,
           SUM(door_open) AS doors
    FROM seq WHERE temp_excursion = 1
    GROUP BY device_sk, grp
)
INSERT INTO dwh.fact_excursion_event (excursion_id, device_sk, warehouse_sk, shipment_sk, start_date_key, start_ts_utc,
    end_ts_utc, readings, duration_minutes, peak_temp_c, peak_deviation_c, direction, severity, door_open_readings,
    detected_batch_id)
SELECT d.device_id || '@' || TO_CHAR(ev.start_ts AT TIME ZONE 'UTC', 'YYYYMMDD"T"HH24MI'), ev.device_sk,
       ev.warehouse_sk, ev.shipment_sk, CAST(TO_CHAR(ev.start_ts AT TIME ZONE 'UTC', 'YYYYMMDD') AS INT),
       ev.start_ts, ev.end_ts, ev.n,
       (EXTRACT(EPOCH FROM ev.end_ts - ev.start_ts) / 60)::int + d.reading_interval_min, ev.peak_temp, ev.peak_dev, ev.direction,
       CASE WHEN ev.peak_dev <= 2 THEN 'Minor' WHEN ev.peak_dev <= 5 THEN 'Major' ELSE 'Critical' END,
       ev.doors, ':batch_id'
FROM ev JOIN dwh.dim_device d ON d.device_sk = ev.device_sk
ON CONFLICT (excursion_id) DO UPDATE SET end_ts_utc = EXCLUDED.end_ts_utc, readings = EXCLUDED.readings,
    duration_minutes = EXCLUDED.duration_minutes, peak_temp_c = EXCLUDED.peak_temp_c,
    peak_deviation_c = EXCLUDED.peak_deviation_c, direction = EXCLUDED.direction, severity = EXCLUDED.severity,
    door_open_readings = EXCLUDED.door_open_readings;

-- @step fact_shipment_traceability
-- 1) business side of the shipment (from the delivery file)
INSERT INTO dwh.fact_shipment_traceability (shipment_sk, dispatch_date_key, promised_date_key, delivery_date_key,
    plant_sk, warehouse_sk, carrier_sk, lines, shipped_qty, received_qty, damaged_qty, short_qty, shipment_value_usd,
    freight_cost_usd, freight_cost_per_pack, transit_hours, delivery_delay_days, on_time_flag, in_full_flag, otif_flag,
    cold_chain_status, source_batch_id)
SELECT s.shipment_sk,
       COALESCE(CAST(TO_CHAR(MIN(d.dispatch_date), 'YYYYMMDD') AS INT), -1),
       COALESCE(CAST(TO_CHAR(MIN(d.promised_delivery_date), 'YYYYMMDD') AS INT), -1),
       COALESCE(CAST(TO_CHAR(MAX(d.actual_delivery_date), 'YYYYMMDD') AS INT), -1),
       COALESCE(MAX(p.plant_sk), -1), COALESCE(MAX(w.warehouse_sk), -1), COALESCE(MAX(c.carrier_sk), -1),
       COUNT(*), SUM(d.shipped_quantity_packs), SUM(d.received_quantity_packs), SUM(d.damaged_quantity_packs),
       SUM(d.short_quantity_packs),
       ROUND(SUM(d.shipped_quantity_packs * COALESCE(m.unit_manufacturing_cost_usd, 0)), 2),
       SUM(d.freight_cost_usd), ROUND((SUM(d.freight_cost_usd) / NULLIF(SUM(d.shipped_quantity_packs), 0))::numeric, 4),
       MAX(d.transit_hours), GREATEST(MAX(d.actual_delivery_date) - MIN(d.promised_delivery_date), 0),
       MIN(CASE WHEN d.on_time_delivery_flag = 'Y' THEN 1 ELSE 0 END),
       MIN(CASE WHEN d.in_full_delivery_flag = 'Y' THEN 1 ELSE 0 END),
       MIN(CASE WHEN d.otif_flag = 'Y' THEN 1 ELSE 0 END),
       'No telemetry', ':batch_id'
FROM staging.stg_manufacturer_delivery_data d
JOIN dwh.dim_shipment s ON s.shipment_id = d.shipment_id
LEFT JOIN dwh.dim_plant p ON p.plant_id = d.origin_plant_id
LEFT JOIN dwh.dim_warehouse w ON w.warehouse_id = d.destination_warehouse_id
LEFT JOIN dwh.dim_carrier c ON c.carrier_id = d.carrier_id
LEFT JOIN dwh.dim_medicine m ON m.medicine_id = d.medicine_id AND m.is_current
WHERE d._batch_id = ':batch_id'
GROUP BY s.shipment_sk
ON CONFLICT (shipment_sk) DO NOTHING;

-- 2) cold-chain side: in-transit exposure for every shipment whose telemetry is in this batch
UPDATE dwh.fact_shipment_traceability t
SET telemetry_readings = x.readings, transit_min_temp_c = x.tmin, transit_max_temp_c = x.tmax, transit_mkt_c = x.mkt,
    excursion_minutes = x.exc_min, excursion_events = COALESCE(e.events, 0),
    cold_chain_status = CASE WHEN x.exc_min > 0 THEN 'Excursion' ELSE 'Compliant' END
FROM (SELECT shipment_sk, COUNT(*) AS readings, MIN(temperature_c) AS tmin, MAX(temperature_c) AS tmax,
             ROUND((10000.0 / -LN(AVG(EXP(-10000.0 / (temperature_c + 273.15)))) - 273.15)::numeric, 2) AS mkt,
             SUM(temp_excursion) * 30 AS exc_min  -- transit loggers read every 30 min
      FROM dwh.fact_telemetry_reading
      WHERE shipment_sk <> -1
        AND (shipment_sk IN (SELECT DISTINCT shipment_sk FROM dwh.fact_telemetry_reading WHERE source_batch_id = ':batch_id')
             OR shipment_sk IN (SELECT shipment_sk FROM dwh.fact_shipment_traceability WHERE source_batch_id = ':batch_id'))
      GROUP BY shipment_sk) x
LEFT JOIN (SELECT shipment_sk, COUNT(*) AS events FROM dwh.fact_excursion_event GROUP BY shipment_sk) e
       ON e.shipment_sk = x.shipment_sk
WHERE t.shipment_sk = x.shipment_sk;

-- @step raise_excursion_alerts
INSERT INTO ops.eet_alert (excursion_id, raised_by, location, storage_condition, start_ts_utc, duration_minutes,
    peak_temp_c, severity, status)
SELECT e.excursion_id, ':batch_id', COALESCE(d.storage_zone_id, 'In transit ' || COALESCE(d.shipment_id, '')),
       d.storage_condition, e.start_ts_utc, e.duration_minutes, e.peak_temp_c, e.severity,
       CASE WHEN ':batch_id' = 'R0_BASE' THEN 'Historical' ELSE 'Open' END
FROM dwh.fact_excursion_event e JOIN dwh.dim_device d ON d.device_sk = e.device_sk
WHERE e.detected_batch_id = ':batch_id'
ON CONFLICT (excursion_id) DO UPDATE SET duration_minutes = EXCLUDED.duration_minutes,
    peak_temp_c = EXCLUDED.peak_temp_c, severity = EXCLUDED.severity;
