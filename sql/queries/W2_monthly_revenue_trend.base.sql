-- Widget W2 (line chart): monthly net revenue and margin % per channel
SELECT d.year_month, c.business_channel,
       SUM(f.net_sales_usd) AS net_revenue_usd,
       ROUND(100 * SUM(f.gross_margin_usd) / NULLIF(SUM(f.net_sales_usd), 0), 2) AS gross_margin_pct
FROM dwh.fact_sales f
JOIN dwh.dim_date d    ON d.date_key = f.sale_date_key
JOIN dwh.dim_channel c ON c.channel_key = f.channel_key
GROUP BY d.year_month, c.business_channel
ORDER BY d.year_month, c.business_channel;
