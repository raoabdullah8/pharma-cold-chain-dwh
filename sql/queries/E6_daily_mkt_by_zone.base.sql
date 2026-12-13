-- EET widget 6 (base)
SELECT dd.full_date AS reading_date, d.storage_zone_id AS location,
       ROUND((10000.0 / -LN(AVG(EXP(-10000.0 / (f.temperature_c + 273.15)))) - 273.15)::numeric, 2) AS mkt_c
FROM dwh.fact_telemetry_reading f JOIN dwh.dim_device d ON d.device_sk = f.device_sk
JOIN dwh.dim_date dd ON dd.date_key = f.event_date_key
WHERE d.location_type = 'Warehouse zone' AND d.storage_condition = '2-8 C'
  AND f.event_ts_utc > (SELECT MAX(event_ts_utc) FROM dwh.fact_telemetry_reading) - INTERVAL '90 days'
GROUP BY 1, 2 ORDER BY 1, 2;
