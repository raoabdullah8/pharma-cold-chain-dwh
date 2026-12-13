-- IER widget 1: latest stock status mix per warehouse (stockout vs overstock monitor)
SELECT warehouse_name, stock_status, COUNT(*) AS medicines, ROUND(AVG(stockout_risk_pct), 1) AS avg_stockout_risk_pct
FROM dwh.mv_ier_stock_position_daily
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM dwh.mv_ier_stock_position_daily)
GROUP BY 1, 2 ORDER BY 1, 2;
