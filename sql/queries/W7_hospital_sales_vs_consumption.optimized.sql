-- Widget W7 (combo chart, multi-fact) - served from the drill-across materialized view
SELECT month_start, disease_category, SUM(forecast_packs) AS forecast_packs, SUM(consumed_packs) AS consumed_packs,
       SUM(pharmacy_units_sold) AS pharmacy_units_sold
FROM dwh.mv_hospital_sales_vs_demand
GROUP BY month_start, disease_category
ORDER BY month_start, disease_category;
