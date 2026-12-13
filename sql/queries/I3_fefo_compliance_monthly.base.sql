-- IER widget 3 (base)
SELECT dd.month_start, wh.warehouse_name,
       ROUND(100.0 * SUM(f.fefo_pick_compliant) / NULLIF(SUM(f.fefo_pick_flag), 0), 2) AS fefo_compliance_pct,
       SUM(f.fefo_skip_lot) AS skip_lot_picks
FROM dwh.fact_inventory_snapshot f
JOIN dwh.dim_date dd ON dd.date_key = f.snapshot_date_key
JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = f.warehouse_sk
GROUP BY 1, 2 ORDER BY 1, 2;
