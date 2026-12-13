-- EET widget 3: carrier OTIF % and freight cost efficiency
SELECT carrier_name, transport_mode, SUM(shipments) AS shipments,
       ROUND(100.0 * SUM(otif) / SUM(shipments), 1) AS otif_pct,
       ROUND(SUM(freight_cost_usd) / NULLIF(SUM(shipped_packs), 0), 4) AS freight_per_pack,
       ROUND(100.0 * SUM(freight_cost_usd) / NULLIF(SUM(shipment_value_usd), 0), 2) AS freight_pct_of_value,
       ROUND(SUM(freight_cost_usd) / NULLIF(SUM(distance_miles), 0), 3) AS freight_per_mile
FROM dwh.mv_eet_carrier_monthly GROUP BY 1, 2 ORDER BY 4 DESC;
