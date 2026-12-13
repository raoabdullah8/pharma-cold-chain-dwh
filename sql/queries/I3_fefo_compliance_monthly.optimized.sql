-- IER widget 3: FEFO compliance % per warehouse per month
SELECT DATE_TRUNC('month', snapshot_date)::date AS month_start, warehouse_name,
       ROUND(100.0 * SUM(compliant_lines) / NULLIF(SUM(pick_lines), 0), 2) AS fefo_compliance_pct,
       SUM(skip_lot_lines) AS skip_lot_picks
FROM dwh.mv_ier_fefo_daily GROUP BY 1, 2 ORDER BY 1, 2;
