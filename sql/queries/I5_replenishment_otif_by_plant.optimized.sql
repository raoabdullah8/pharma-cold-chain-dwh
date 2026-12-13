-- IER widget 5: replenishment reliability by plant (OTIF %, delay, order-to-receipt cycle)
SELECT plant_name, SUM(shipment_lines) AS lines,
       ROUND(100.0 * SUM(otif_lines) / SUM(shipment_lines), 1) AS otif_pct,
       ROUND(SUM(total_delay_days)::numeric / SUM(shipment_lines), 2) AS avg_delay_days,
       ROUND(SUM(total_order_to_receipt_days)::numeric / NULLIF(SUM(lines_with_cycle), 0), 1) AS avg_order_to_receipt_days
FROM dwh.mv_ier_replenishment_monthly GROUP BY 1 ORDER BY 3;
