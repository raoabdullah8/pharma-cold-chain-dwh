-- Widget W3 (bar chart) - served from the monthly aggregate
WITH win AS (SELECT MAX(month_start) AS m1 FROM dwh.mv_sales_monthly)
SELECT medicine_id, generic_name, therapeutic_class, cold_chain_flag,
       SUM(units_sold) AS units_sold, SUM(net_sales_usd) AS net_revenue_usd
FROM dwh.mv_sales_monthly, win
WHERE month_start > win.m1 - INTERVAL '6 months'
GROUP BY medicine_id, generic_name, therapeutic_class, cold_chain_flag
ORDER BY units_sold DESC
LIMIT 10;
