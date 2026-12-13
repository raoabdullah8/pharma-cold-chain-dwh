-- EET widget 4: latest excursion events (alert list)
SELECT e.start_ts_utc, d.storage_zone_id, d.storage_condition, e.duration_minutes, e.peak_temp_c, e.peak_deviation_c,
       e.direction, e.severity
FROM dwh.fact_excursion_event e JOIN dwh.dim_device d ON d.device_sk = e.device_sk
ORDER BY e.start_ts_utc DESC LIMIT 20;
