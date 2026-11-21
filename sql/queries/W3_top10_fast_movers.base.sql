-- Widget W3 (bar chart): top 10 fast-moving medicines (units, last 6 months of data) with therapeutic class
WITH lastd AS (SELECT MAX(sale_date_key) AS k FROM dwh.fact_sales),
     win AS (SELECT CAST(TO_CHAR(TO_DATE(CAST(k AS TEXT), 'YYYYMMDD') - INTERVAL '6 months', 'YYYYMMDD') AS INT) AS k0, k FROM lastd)
SELECT m.medicine_id, m.generic_name, m.therapeutic_class, m.cold_chain_flag,
       SUM(f.quantity_sold_packs) AS units_sold, SUM(f.net_sales_usd) AS net_revenue_usd
FROM dwh.fact_sales f
JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
CROSS JOIN win
WHERE f.sale_date_key > win.k0 AND f.sale_date_key <= win.k
GROUP BY m.medicine_id, m.generic_name, m.therapeutic_class, m.cold_chain_flag
ORDER BY units_sold DESC
LIMIT 10;
