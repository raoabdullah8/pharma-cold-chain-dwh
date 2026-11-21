-- Widget W7 (combo chart, multi-fact drill-across): hospital-pharmacy sales vs hospital consumption per month
WITH s AS (
    SELECT d.month_start, m.disease_category, SUM(f.quantity_sold_packs) AS pharmacy_units_sold
    FROM dwh.fact_sales f
    JOIN dwh.dim_date d ON d.date_key = f.sale_date_key
    JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
    WHERE f.hospital_sk <> -1
    GROUP BY d.month_start, m.disease_category),
dmd AS (
    SELECT d.month_start, m.disease_category, SUM(f.consumed_qty_packs) AS consumed_packs,
           SUM(f.forecast_demand_packs) AS forecast_packs
    FROM dwh.fact_hospital_demand f
    JOIN dwh.dim_date d ON d.date_key = f.month_date_key
    JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
    GROUP BY d.month_start, m.disease_category)
SELECT dmd.month_start, dmd.disease_category, dmd.forecast_packs, dmd.consumed_packs,
       COALESCE(s.pharmacy_units_sold, 0) AS pharmacy_units_sold
FROM dmd LEFT JOIN s ON s.month_start = dmd.month_start AND s.disease_category = dmd.disease_category
ORDER BY dmd.month_start, dmd.disease_category;
