-- Widget W1 (KPI cards) - served from the monthly aggregate
SELECT business_channel,
       SUM(transactions)                                    AS transactions,
       SUM(net_sales_usd)                                   AS net_revenue_usd,
       SUM(gross_margin_usd)                                AS gross_margin_usd,
       ROUND(100 * SUM(gross_margin_usd) / NULLIF(SUM(net_sales_usd), 0), 2) AS gross_margin_pct,
       ROUND(100 * SUM(net_sales_usd) / SUM(SUM(net_sales_usd)) OVER (), 2)  AS revenue_share_pct
FROM dwh.mv_sales_monthly
GROUP BY business_channel
ORDER BY net_revenue_usd DESC;
