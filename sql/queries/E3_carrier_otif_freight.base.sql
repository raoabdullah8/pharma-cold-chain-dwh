-- EET widget 3 (base)
SELECT c.carrier_name, s.transport_mode, COUNT(*) AS shipments, ROUND(100.0 * SUM(t.otif_flag) / COUNT(*), 1) AS otif_pct,
       ROUND(SUM(t.freight_cost_usd) / NULLIF(SUM(t.shipped_qty), 0), 4) AS freight_per_pack,
       ROUND(100.0 * SUM(t.freight_cost_usd) / NULLIF(SUM(t.shipment_value_usd), 0), 2) AS freight_pct_of_value,
       ROUND(SUM(t.freight_cost_usd) / NULLIF(SUM(s.distance_miles), 0), 3) AS freight_per_mile
FROM dwh.fact_shipment_traceability t
JOIN dwh.dim_carrier c ON c.carrier_sk = t.carrier_sk JOIN dwh.dim_shipment s ON s.shipment_sk = t.shipment_sk
GROUP BY 1, 2 ORDER BY 4 DESC;
