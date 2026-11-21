-- Widget W2 (line chart) - served from the monthly aggregate
SELECT year_month, business_channel,
       SUM(net_sales_usd) AS net_revenue_usd,
       ROUND(100 * SUM(gross_margin_usd) / NULLIF(SUM(net_sales_usd), 0), 2) AS gross_margin_pct
FROM dwh.mv_sales_monthly
GROUP BY year_month, business_channel
ORDER BY year_month, business_channel;
