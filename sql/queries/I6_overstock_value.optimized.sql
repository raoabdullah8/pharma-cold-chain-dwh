-- IER widget 6: capital tied up in overstock per warehouse (latest day)
SELECT warehouse_name, COUNT(*) AS overstocked_medicines, SUM(stock_value_usd) AS overstock_value_usd,
       ROUND(100.0 * SUM(on_hand) / MAX(total_capacity_packs), 1) AS overstock_pct_of_capacity
FROM dwh.mv_ier_stock_position_daily
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM dwh.mv_ier_stock_position_daily) AND stock_status = 'Overstock'
GROUP BY 1 ORDER BY 3 DESC;
