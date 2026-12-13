-- AI widget 2 (base): latest stock joined with 28-day demand and inbound, three facts at query time
WITH last AS (SELECT MAX(snapshot_date_key) AS k FROM dwh.fact_inventory_snapshot),
st AS (SELECT i.warehouse_sk, m.medicine_id, SUM(i.closing_qty) AS on_hand, SUM(i.stock_value_usd) AS val
       FROM dwh.fact_inventory_snapshot i JOIN dwh.dim_medicine m ON m.medicine_sk = i.medicine_sk
       WHERE i.snapshot_date_key = (SELECT k FROM last) GROUP BY 1, 2),
dm AS (SELECT s.warehouse_sk, m.medicine_id, SUM(s.quantity_sold_packs) AS sales_28d
       FROM dwh.fact_sales s JOIN dwh.dim_medicine m ON m.medicine_sk = s.medicine_sk JOIN dwh.dim_date dd ON dd.date_key = s.sale_date_key
       WHERE dd.full_date > TO_DATE((SELECT k FROM last)::text, 'YYYYMMDD') - 28 GROUP BY 1, 2),
sp AS (SELECT r.warehouse_sk, m.medicine_id, SUM(r.received_qty) AS inbound_28d
       FROM dwh.fact_replenishment r JOIN dwh.dim_medicine m ON m.medicine_sk = r.medicine_sk JOIN dwh.dim_date dd ON dd.date_key = r.delivery_date_key
       WHERE dd.full_date > TO_DATE((SELECT k FROM last)::text, 'YYYYMMDD') - 28 GROUP BY 1, 2)
SELECT w.warehouse_name, st.medicine_id, st.on_hand, st.val, COALESCE(dm.sales_28d, 0) AS sales_28d,
       COALESCE(sp.inbound_28d, 0) AS inbound_28d,
       ROUND(st.on_hand / NULLIF(COALESCE(dm.sales_28d, 0) / 28.0, 0), 0) AS days_of_cover
FROM st JOIN dwh.dim_warehouse w ON w.warehouse_sk = st.warehouse_sk
LEFT JOIN dm ON dm.warehouse_sk = st.warehouse_sk AND dm.medicine_id = st.medicine_id
LEFT JOIN sp ON sp.warehouse_sk = st.warehouse_sk AND sp.medicine_id = st.medicine_id
ORDER BY days_of_cover NULLS LAST;
