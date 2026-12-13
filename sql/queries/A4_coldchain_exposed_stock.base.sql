-- AI widget 4 (base): stock sitting in zones that had an excursion that day (inventory x telemetry at query time)
WITH bad AS (SELECT d.storage_zone_id, f.event_date_key AS k
             FROM dwh.fact_telemetry_reading f JOIN dwh.dim_device d ON d.device_sk = f.device_sk
             WHERE d.location_type = 'Warehouse zone' AND f.temp_excursion = 1 GROUP BY 1, 2)
SELECT DATE_TRUNC('week', dd.full_date)::date AS week_start, SUM(i.closing_qty) AS exposed_pack_days
FROM dwh.fact_inventory_snapshot i
JOIN bad ON bad.storage_zone_id = i.storage_zone_id AND bad.k = i.snapshot_date_key
JOIN dwh.dim_date dd ON dd.date_key = i.snapshot_date_key
GROUP BY 1 ORDER BY 1;
