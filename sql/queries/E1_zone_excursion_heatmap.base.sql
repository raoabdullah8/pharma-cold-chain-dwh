-- EET widget 1 (base): from the reading fact
SELECT d.storage_zone_id AS location, dd.full_date AS reading_date,
       SUM(f.temp_excursion) * MAX(d.reading_interval_min) AS excursion_minutes, MAX(f.temperature_c) AS max_temp_c
FROM dwh.fact_telemetry_reading f
JOIN dwh.dim_device d ON d.device_sk = f.device_sk
JOIN dwh.dim_date dd ON dd.date_key = f.event_date_key
WHERE d.location_type = 'Warehouse zone'
  AND f.event_ts_utc > (SELECT MAX(event_ts_utc) FROM dwh.fact_telemetry_reading) - INTERVAL '30 days'
GROUP BY 1, 2 ORDER BY 1, 2;
