-- IER widget 2 (base)
SELECT wh.warehouse_name, f.expiry_bucket, SUM(f.closing_qty) AS packs, SUM(f.stock_value_usd) AS value_at_risk_usd
FROM dwh.fact_inventory_snapshot f
JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = f.warehouse_sk
WHERE f.snapshot_date_key = (SELECT MAX(snapshot_date_key) FROM dwh.fact_inventory_snapshot)
  AND f.closing_qty > 0 AND f.expiry_bucket IN ('Expired', '0-30 days', '31-60 days', '61-90 days')
GROUP BY 1, 2 ORDER BY 1, 2;
