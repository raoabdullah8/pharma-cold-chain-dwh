-- Widget W1 (KPI cards): revenue split and gross margin by channel - Retail vs Hospital vs E-commerce
SELECT c.business_channel,
       COUNT(*)                                             AS transactions,
       SUM(f.net_sales_usd)                                 AS net_revenue_usd,
       SUM(f.gross_margin_usd)                              AS gross_margin_usd,
       ROUND(100 * SUM(f.gross_margin_usd) / NULLIF(SUM(f.net_sales_usd), 0), 2) AS gross_margin_pct,
       ROUND(100 * SUM(f.net_sales_usd) / SUM(SUM(f.net_sales_usd)) OVER (), 2)  AS revenue_share_pct
FROM dwh.fact_sales f
JOIN dwh.dim_channel c ON c.channel_key = f.channel_key
GROUP BY c.business_channel
ORDER BY net_revenue_usd DESC;
