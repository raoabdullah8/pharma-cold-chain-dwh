-- AI widget 3 (base): monthly sales vs inbound vs hospital demand per medicine, drill-across at query time
WITH s AS (SELECT DATE_TRUNC('month', dd.full_date)::date AS mo, m.medicine_id, SUM(f.quantity_sold_packs) AS sales
           FROM dwh.fact_sales f JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
           JOIN dwh.dim_date dd ON dd.date_key = f.sale_date_key GROUP BY 1, 2),
     r AS (SELECT DATE_TRUNC('month', dd.full_date)::date AS mo, m.medicine_id, SUM(f.received_qty) AS inbound
           FROM dwh.fact_replenishment f JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
           JOIN dwh.dim_date dd ON dd.date_key = f.delivery_date_key GROUP BY 1, 2)
SELECT COALESCE(s.mo, r.mo) AS month_start, COALESCE(s.medicine_id, r.medicine_id) AS medicine_id,
       COALESCE(r.inbound, 0) AS inbound, COALESCE(s.sales, 0) AS sales
FROM s FULL JOIN r ON r.mo = s.mo AND r.medicine_id = s.medicine_id ORDER BY 1, 2;
