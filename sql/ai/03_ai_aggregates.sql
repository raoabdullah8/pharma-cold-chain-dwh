-- AI decision and trend layer (refreshed after the SDI, IER and EET views of the same batch).

-- @step mv_ai_position_latest
-- 360-degree position per warehouse x medicine on the latest snapshot day + recommended action.
--   target cover  = safety stock + manufacturing lead time + review cycle (days)
--   reorder qty   = max(0, avg daily outflow x target cover - on hand)
--   donor         = another warehouse holding the same medicine in Overstock; its excess above 4 x safety stock
--   action        = Rebalance from donor (if a donor can cover the need) / Reorder now / QA review before release /
--                   Move near-expiry stock / Pause replenishment (overstock) / No action
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_ai_position_latest AS
WITH pos AS (
    SELECT p.*, m.reorder_review_cycle_days
    FROM dwh.mv_ier_stock_position_daily p
    JOIN dwh.dim_medicine m ON m.medicine_id = p.medicine_id AND m.is_current
    WHERE p.snapshot_date = (SELECT MAX(snapshot_date) FROM dwh.mv_ier_stock_position_daily)
), flow AS (
    SELECT w.warehouse_id, f.medicine_id, SUM(f.demand_packs) AS sales_28d, SUM(f.inbound_packs) AS inbound_28d,
           SUM(f.net_sales_usd) AS net_sales_28d, SUM(f.exposed_packs) FILTER (WHERE f.exposed_packs > 0) AS exposed_pack_days_28d
    FROM dwh.fact_inventory_360_daily f JOIN dwh.dim_warehouse w ON w.warehouse_sk = f.warehouse_sk
    WHERE f.date_key > CAST(TO_CHAR((SELECT MAX(snapshot_date) FROM dwh.mv_ier_stock_position_daily) - 28, 'YYYYMMDD') AS INT)
    GROUP BY 1, 2
), latest AS (
    SELECT w.warehouse_id, f.medicine_id, f.near_expiry_90_packs, f.near_expiry_90_value, f.below_min_shelf_packs, f.exposed_packs
    FROM dwh.fact_inventory_360_daily f JOIN dwh.dim_warehouse w ON w.warehouse_sk = f.warehouse_sk
    WHERE f.date_key = CAST(TO_CHAR((SELECT MAX(snapshot_date) FROM dwh.mv_ier_stock_position_daily), 'YYYYMMDD') AS INT)
), qa AS (                -- stock still on hand from batches the EET trace flags for review
    SELECT t.warehouse_name, b.medicine_id, SUM(t.on_hand_latest) AS qa_hold_packs, COUNT(DISTINCT t.production_batch_id) AS qa_batches
    FROM dwh.mv_eet_batch_traceability t JOIN dwh.dim_batch b ON b.production_batch_id = t.production_batch_id
    WHERE t.trace_status LIKE 'Review%' AND t.on_hand_latest > 0
    GROUP BY 1, 2
), calc AS (
    SELECT pos.*, COALESCE(fl.sales_28d, 0) AS sales_28d, COALESCE(fl.inbound_28d, 0) AS inbound_28d,
           COALESCE(fl.net_sales_28d, 0) AS net_sales_28d,
           COALESCE(l.near_expiry_90_packs, 0) AS near_expiry_90_packs, COALESCE(l.near_expiry_90_value, 0) AS near_expiry_90_value,
           COALESCE(l.below_min_shelf_packs, 0) AS below_min_shelf_packs, COALESCE(l.exposed_packs, 0) AS exposed_packs_today,
           COALESCE(qa.qa_hold_packs, 0) AS qa_hold_packs, COALESCE(qa.qa_batches, 0) AS qa_batches,
           pos.safety_stock_days + pos.manufacturing_lead_time_days + COALESCE(pos.reorder_review_cycle_days, 7) AS target_cover_days,
           GREATEST(0, CEIL(COALESCE(pos.avg_daily_demand_28d, 0)
                    * (pos.safety_stock_days + pos.manufacturing_lead_time_days + COALESCE(pos.reorder_review_cycle_days, 7))
                    - pos.on_hand)) AS reorder_qty,
           CASE WHEN pos.stock_status = 'Overstock'
                THEN GREATEST(0, pos.on_hand - CEIL(COALESCE(pos.avg_daily_demand_28d, 0) * 4 * pos.safety_stock_days)) ELSE 0 END AS excess_qty
    FROM pos
    LEFT JOIN flow fl ON fl.warehouse_id = pos.warehouse_id AND fl.medicine_id = pos.medicine_id
    LEFT JOIN latest l ON l.warehouse_id = pos.warehouse_id AND l.medicine_id = pos.medicine_id
    LEFT JOIN qa ON qa.warehouse_name = pos.warehouse_name AND qa.medicine_id = pos.medicine_id
), donor AS (
    SELECT DISTINCT ON (need.warehouse_id, need.medicine_id) need.warehouse_id, need.medicine_id,
           d.warehouse_name AS donor_warehouse, d.excess_qty AS donor_excess
    FROM calc need JOIN calc d ON d.medicine_id = need.medicine_id AND d.warehouse_id <> need.warehouse_id AND d.excess_qty > 0
    WHERE need.stock_status IN ('Stockout', 'Critical', 'Below safety stock')
    ORDER BY need.warehouse_id, need.medicine_id, d.excess_qty DESC
)
SELECT c.snapshot_date, c.warehouse_id, c.warehouse_name, c.state, c.medicine_id, c.generic_name, c.disease_category,
       c.cold_chain_flag, c.stock_status, c.on_hand, c.stock_value_usd, c.avg_daily_demand_28d, c.days_of_cover,
       c.safety_stock_days, c.manufacturing_lead_time_days, c.target_cover_days, c.stockout_risk_pct,
       c.sales_28d, c.inbound_28d, c.net_sales_28d, c.near_expiry_90_packs, c.near_expiry_90_value,
       c.below_min_shelf_packs, c.exposed_packs_today, c.qa_hold_packs, c.qa_batches, c.reorder_qty, c.excess_qty,
       dn.donor_warehouse, dn.donor_excess,
       CASE WHEN c.stock_status IN ('Stockout', 'Critical', 'Below safety stock') AND dn.donor_excess >= c.reorder_qty AND c.reorder_qty > 0
                THEN 'Rebalance from ' || dn.donor_warehouse
            WHEN c.stock_status IN ('Stockout', 'Critical', 'Below safety stock') THEN 'Reorder now'
            WHEN c.qa_hold_packs > 0 THEN 'QA review before release'
            WHEN c.near_expiry_90_packs > 0 THEN 'Move near-expiry stock'
            WHEN c.stock_status = 'Overstock' THEN 'Pause replenishment'
            ELSE 'No action' END AS recommended_action,
       CASE WHEN c.stock_status IN ('Stockout', 'Critical', 'Below safety stock') THEN
                CASE WHEN dn.donor_excess >= c.reorder_qty AND c.reorder_qty > 0 THEN c.reorder_qty
                     ELSE c.reorder_qty END
            WHEN c.qa_hold_packs > 0 THEN c.qa_hold_packs
            WHEN c.near_expiry_90_packs > 0 THEN c.near_expiry_90_packs
            WHEN c.stock_status = 'Overstock' THEN c.excess_qty ELSE 0 END AS action_qty,
       CASE WHEN c.stock_status IN ('Stockout', 'Critical') THEN 1 WHEN c.stock_status = 'Below safety stock' THEN 2
            WHEN c.qa_hold_packs > 0 THEN 3 WHEN c.near_expiry_90_packs > 0 THEN 4
            WHEN c.stock_status = 'Overstock' THEN 5 ELSE 6 END AS priority
FROM calc c
LEFT JOIN donor dn ON dn.warehouse_id = c.warehouse_id AND dn.medicine_id = c.medicine_id
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_ai_pos ON dwh.mv_ai_position_latest (warehouse_id, medicine_id);

-- @step mv_ai_weekly_flow
-- supply vs demand vs stock per week, warehouse and medicine (trend layer)
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_ai_weekly_flow AS
SELECT DATE_TRUNC('week', dd.full_date)::date AS week_start, w.warehouse_name, f.medicine_id,
       MAX(m.generic_name) AS generic_name, MAX(m.disease_category) AS disease_category, MAX(m.cold_chain_flag) AS cold_chain_flag,
       SUM(f.demand_packs) AS demand_packs, SUM(f.inbound_packs) AS inbound_packs, SUM(f.net_sales_usd) AS net_sales_usd,
       ROUND(AVG(f.on_hand_packs)) AS avg_on_hand_packs, ROUND(AVG(f.stock_value_usd), 2) AS avg_stock_value_usd,
       MAX(f.near_expiry_90_value) AS max_near_expiry_value, SUM(f.exposed_packs) AS exposed_pack_days
FROM dwh.fact_inventory_360_daily f
JOIN dwh.dim_date dd ON dd.date_key = f.date_key
JOIN dwh.dim_warehouse w ON w.warehouse_sk = f.warehouse_sk
JOIN dwh.dim_medicine m ON m.medicine_id = f.medicine_id AND m.is_current
GROUP BY 1, 2, 3
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_ai_wf ON dwh.mv_ai_weekly_flow (week_start, warehouse_name, medicine_id);

-- @step mv_ai_monthly_balance
-- end-to-end balance per month and medicine: plant release -> inbound to warehouses -> pharmacy sales,
-- next to hospital forecast and unfulfilled hospital demand (all marts, drilled across on month x medicine)
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_ai_monthly_balance AS
WITH prod AS (
    SELECT dd.month_start, m.medicine_id, SUM(b.released_qty) AS released_packs
    FROM dwh.fact_batch_production b JOIN dwh.dim_date dd ON dd.date_key = b.release_date_key
    JOIN dwh.dim_medicine m ON m.medicine_sk = b.medicine_sk GROUP BY 1, 2
), flow AS (
    SELECT dd.month_start, f.medicine_id, SUM(f.inbound_packs) AS inbound_packs, SUM(f.demand_packs) AS sales_packs,
           SUM(f.net_sales_usd) AS net_sales_usd
    FROM dwh.fact_inventory_360_daily f JOIN dwh.dim_date dd ON dd.date_key = f.date_key GROUP BY 1, 2
), stock AS (
    SELECT dd.month_start, f.medicine_id, SUM(f.on_hand_packs) AS month_end_on_hand
    FROM dwh.fact_inventory_360_daily f JOIN dwh.dim_date dd ON dd.date_key = f.date_key
    WHERE dd.is_month_end GROUP BY 1, 2
), hosp AS (
    SELECT dd.month_start, m.medicine_id, SUM(h.forecast_demand_packs) AS hospital_forecast_packs,
           SUM(h.consumed_qty_packs) AS hospital_consumed_packs, SUM(h.unfulfilled_demand_packs) AS hospital_unfulfilled_packs
    FROM dwh.fact_hospital_demand h JOIN dwh.dim_date dd ON dd.date_key = h.month_date_key
    JOIN dwh.dim_medicine m ON m.medicine_sk = h.medicine_sk GROUP BY 1, 2
), k AS (
    SELECT month_start, medicine_id FROM prod UNION SELECT month_start, medicine_id FROM flow
    UNION SELECT month_start, medicine_id FROM hosp
)
SELECT k.month_start, k.medicine_id, cm.generic_name, cm.disease_category, cm.cold_chain_flag,
       COALESCE(p.released_packs, 0) AS released_packs, COALESCE(f.inbound_packs, 0) AS inbound_packs,
       COALESCE(f.sales_packs, 0) AS sales_packs, COALESCE(f.net_sales_usd, 0) AS net_sales_usd,
       s.month_end_on_hand, COALESCE(h.hospital_forecast_packs, 0) AS hospital_forecast_packs,
       COALESCE(h.hospital_consumed_packs, 0) AS hospital_consumed_packs,
       COALESCE(h.hospital_unfulfilled_packs, 0) AS hospital_unfulfilled_packs
FROM k
LEFT JOIN prod p ON p.month_start = k.month_start AND p.medicine_id = k.medicine_id
LEFT JOIN flow f ON f.month_start = k.month_start AND f.medicine_id = k.medicine_id
LEFT JOIN stock s ON s.month_start = k.month_start AND s.medicine_id = k.medicine_id
LEFT JOIN hosp h ON h.month_start = k.month_start AND h.medicine_id = k.medicine_id
JOIN dwh.dim_medicine cm ON cm.medicine_id = k.medicine_id AND cm.is_current
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_ai_mb ON dwh.mv_ai_monthly_balance (month_start, medicine_id);
