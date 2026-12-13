-- EET widget 4 (base): detect the events on the fly from the readings (gaps-and-islands)
WITH seq AS (
    SELECT f.*, ROW_NUMBER() OVER (PARTITION BY f.device_sk ORDER BY f.event_ts_utc)
              - ROW_NUMBER() OVER (PARTITION BY f.device_sk, f.temp_excursion ORDER BY f.event_ts_utc) AS grp
    FROM dwh.fact_telemetry_reading f
)
SELECT MIN(seq.event_ts_utc) AS start_ts_utc, d.storage_zone_id, d.storage_condition,
       (EXTRACT(EPOCH FROM MAX(seq.event_ts_utc) - MIN(seq.event_ts_utc)) / 60)::int + MAX(d.reading_interval_min) AS duration_minutes,
       MAX(seq.temperature_c) AS peak_temp_c, MAX(seq.temp_deviation_c) AS peak_deviation_c
FROM seq JOIN dwh.dim_device d ON d.device_sk = seq.device_sk
WHERE seq.temp_excursion = 1
GROUP BY seq.device_sk, seq.grp, d.storage_zone_id, d.storage_condition
ORDER BY 1 DESC LIMIT 20;
