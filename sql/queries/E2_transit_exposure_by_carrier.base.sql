-- EET widget 2 (base)
SELECT s.carrier_name, s.transport_mode, COUNT(*) AS readings, SUM(f.temp_excursion) * 30 AS excursion_minutes,
       MIN(f.temperature_c) AS min_temp_c, MAX(f.temperature_c) AS max_temp_c,
       ROUND((10000.0 / -LN(AVG(EXP(-10000.0 / (f.temperature_c + 273.15)))) - 273.15)::numeric, 2) AS mkt_c
FROM dwh.fact_telemetry_reading f JOIN dwh.dim_shipment s ON s.shipment_sk = f.shipment_sk
WHERE f.shipment_sk <> -1 GROUP BY 1, 2 ORDER BY 1, 2;
