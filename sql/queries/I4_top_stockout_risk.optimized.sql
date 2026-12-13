-- IER widget 4: medicines most at risk of stocking out (latest day)
SELECT warehouse_name, generic_name, on_hand, avg_daily_demand_28d, days_of_cover, safety_stock_days, stockout_risk_pct
FROM dwh.mv_ier_stock_position_daily
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM dwh.mv_ier_stock_position_daily)
ORDER BY stockout_risk_pct DESC NULLS LAST, days_of_cover LIMIT 15;
