-- IER widget 5 (base)
SELECT p.plant_name, COUNT(*) AS lines, ROUND(100.0 * SUM(r.otif_flag) / COUNT(*), 1) AS otif_pct,
       ROUND(AVG(r.delivery_delay_days), 2) AS avg_delay_days, ROUND(AVG(r.order_to_receipt_days), 1) AS avg_order_to_receipt_days
FROM dwh.fact_replenishment r JOIN dwh.dim_plant p ON p.plant_sk = r.plant_sk
GROUP BY 1 ORDER BY 3;
