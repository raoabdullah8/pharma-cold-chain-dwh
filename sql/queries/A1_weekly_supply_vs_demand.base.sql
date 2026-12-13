-- AI widget 1 (base): drill-across of two process facts at query time (sales + replenishment), per week
WITH d AS (SELECT DATE_TRUNC('week', dd.full_date)::date AS wk, SUM(s.quantity_sold_packs) AS demand
           FROM dwh.fact_sales s JOIN dwh.dim_date dd ON dd.date_key = s.sale_date_key
           WHERE s.warehouse_sk <> -1 GROUP BY 1),
     r AS (SELECT DATE_TRUNC('week', dd.full_date)::date AS wk, SUM(f.received_qty) AS inbound
           FROM dwh.fact_replenishment f JOIN dwh.dim_date dd ON dd.date_key = f.delivery_date_key GROUP BY 1)
SELECT COALESCE(d.wk, r.wk) AS week_start, COALESCE(r.inbound, 0) AS inbound, COALESCE(d.demand, 0) AS demand
FROM d FULL JOIN r ON r.wk = d.wk ORDER BY 1;
