-- IER query layer: materialized views refreshed after every load (the "daily snapshot" layer).
-- Every BI widget reads these, so dashboards stay fast as the snapshot fact grows.
-- Each MV has a UNIQUE index so it can be refreshed CONCURRENTLY while Grafana is reading it.

-- @step mv_ier_stock_position_daily
-- warehouse x medicine x day stock position with the dynamic metrics:
--   avg_daily_demand_28d  trailing 28-day average of packs shipped out of the warehouse
--   days_of_cover         on hand / avg daily demand
--   stockout_risk_pct     0-100: how far cover is below (safety stock + manufacturing lead time);
--                         100 = already out of stock, 0 = cover is at or above that horizon
--   stock_status          Stockout / Critical (<50% of safety stock) / Below safety stock / Healthy /
--                         Overstock (cover > 4x safety stock days)
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_ier_stock_position_daily AS
WITH d AS (
    SELECT f.snapshot_date_key, f.warehouse_sk, m.medicine_id,
           SUM(f.closing_qty) AS on_hand, SUM(f.available_qty) AS available, SUM(f.quarantine_qty) AS quarantine,
           SUM(f.shipped_qty) AS shipped, SUM(f.received_qty) AS received, SUM(f.expired_qty) AS expired,
           SUM(f.damaged_qty) AS damaged, SUM(f.stock_value_usd) AS stock_value_usd,
           SUM(CASE WHEN f.days_remaining_shelf_life <= 90 THEN f.closing_qty ELSE 0 END) AS near_expiry_90d
    FROM dwh.fact_inventory_snapshot f
    JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
    GROUP BY 1, 2, 3
), w AS (
    SELECT d.*,
           AVG(shipped) OVER (PARTITION BY warehouse_sk, medicine_id ORDER BY snapshot_date_key
                              ROWS BETWEEN 27 PRECEDING AND CURRENT ROW) AS avg_daily_demand_28d
    FROM d
)
SELECT dd.full_date AS snapshot_date, wh.warehouse_id, wh.warehouse_name, wh.state, wh.total_capacity_packs,
       w.medicine_id, cm.generic_name, cm.disease_category, cm.cold_chain_flag,
       cm.safety_stock_days, cm.manufacturing_lead_time_days,
       w.on_hand, w.available, w.quarantine, w.shipped, w.received, w.expired, w.damaged, w.stock_value_usd,
       w.near_expiry_90d,
       ROUND(w.avg_daily_demand_28d, 2) AS avg_daily_demand_28d,
       ROUND(w.on_hand / NULLIF(w.avg_daily_demand_28d, 0), 1) AS days_of_cover,
       ROUND(100 * GREATEST(0, LEAST(1, 1 - (w.on_hand / NULLIF(w.avg_daily_demand_28d, 0))
             / NULLIF(cm.safety_stock_days + cm.manufacturing_lead_time_days, 0))), 1) AS stockout_risk_pct,
       CASE WHEN w.on_hand = 0 THEN 'Stockout'
            WHEN w.avg_daily_demand_28d IS NULL OR w.avg_daily_demand_28d = 0 THEN 'Overstock'
            WHEN w.on_hand / w.avg_daily_demand_28d < 0.5 * cm.safety_stock_days THEN 'Critical'
            WHEN w.on_hand / w.avg_daily_demand_28d < cm.safety_stock_days THEN 'Below safety stock'
            WHEN w.on_hand / w.avg_daily_demand_28d > 4 * cm.safety_stock_days THEN 'Overstock'
            ELSE 'Healthy' END AS stock_status
FROM w
JOIN dwh.dim_date dd ON dd.date_key = w.snapshot_date_key
JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = w.warehouse_sk
JOIN dwh.dim_medicine cm ON cm.medicine_id = w.medicine_id AND cm.is_current
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_ier_spd ON dwh.mv_ier_stock_position_daily (snapshot_date, warehouse_id, medicine_id);
CREATE INDEX IF NOT EXISTS ix_mv_ier_spd_status ON dwh.mv_ier_stock_position_daily (snapshot_date, stock_status);

-- @step mv_ier_expiry_risk
-- stock still on hand by expiry bucket and its financial value at risk (cost basis), per day
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_ier_expiry_risk AS
SELECT dd.full_date AS snapshot_date, wh.warehouse_id, wh.warehouse_name, m.medicine_id,
       MAX(m.generic_name) AS generic_name, MAX(m.disease_category) AS disease_category,
       MAX(m.cold_chain_flag) AS cold_chain_flag, f.expiry_bucket,
       COUNT(*) AS lots, SUM(f.closing_qty) AS qty_packs, SUM(f.stock_value_usd) AS value_at_risk_usd,
       SUM(CASE WHEN f.below_min_shelf_life = 1 THEN f.closing_qty ELSE 0 END) AS below_min_shelf_life_packs,
       MIN(f.days_remaining_shelf_life) AS min_days_to_expiry
FROM dwh.fact_inventory_snapshot f
JOIN dwh.dim_date dd ON dd.date_key = f.snapshot_date_key
JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = f.warehouse_sk
JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
WHERE f.closing_qty > 0
GROUP BY dd.full_date, wh.warehouse_id, wh.warehouse_name, m.medicine_id, f.expiry_bucket
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_ier_er ON dwh.mv_ier_expiry_risk (snapshot_date, warehouse_id, medicine_id, expiry_bucket);

-- @step mv_ier_fefo_daily
-- FEFO Compliance % per warehouse and day (WMS audit) + our skip-lot check + write-offs
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_ier_fefo_daily AS
SELECT dd.full_date AS snapshot_date, wh.warehouse_id, wh.warehouse_name,
       SUM(f.fefo_pick_flag) AS pick_lines,
       SUM(f.fefo_pick_compliant) AS compliant_lines,
       SUM(f.fefo_skip_lot) AS skip_lot_lines,
       SUM(f.picked_qty) AS picked_packs,
       SUM(CASE WHEN f.fefo_pick_compliant = 1 THEN f.picked_qty ELSE 0 END) AS compliant_packs,
       SUM(f.expired_qty) AS expired_packs, SUM(f.damaged_qty) AS damaged_packs,
       SUM(f.expired_qty * COALESCE(f.unit_cost_usd, 0)) AS expired_value_usd,
       ROUND(AVG(f.picking_accuracy_pct), 2) AS avg_picking_accuracy_pct,
       ROUND(AVG(f.dock_to_stock_hours), 1) AS avg_dock_to_stock_hours
FROM dwh.fact_inventory_snapshot f
JOIN dwh.dim_date dd ON dd.date_key = f.snapshot_date_key
JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = f.warehouse_sk
GROUP BY dd.full_date, wh.warehouse_id, wh.warehouse_name
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_ier_fefo ON dwh.mv_ier_fefo_daily (snapshot_date, warehouse_id);

-- @step mv_ier_replenishment_monthly
-- inbound replenishment performance per delivery month, warehouse and plant
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_ier_replenishment_monthly AS
SELECT dd.month_start, wh.warehouse_id, wh.warehouse_name, p.plant_id, p.plant_name,
       COUNT(*) AS shipment_lines, SUM(r.shipped_qty) AS shipped_packs, SUM(r.received_qty) AS received_packs,
       SUM(r.damaged_qty) AS damaged_packs, SUM(r.short_qty) AS short_packs,
       SUM(r.on_time_flag) AS on_time_lines, SUM(r.in_full_flag) AS in_full_lines, SUM(r.otif_flag) AS otif_lines,
       SUM(r.delivery_delay_days) AS total_delay_days, SUM(r.order_to_receipt_days) AS total_order_to_receipt_days,
       COUNT(r.order_to_receipt_days) AS lines_with_cycle, SUM(r.transit_hours) AS total_transit_hours,
       SUM(r.freight_cost_usd) AS freight_cost_usd
FROM dwh.fact_replenishment r
JOIN dwh.dim_date dd ON dd.date_key = r.delivery_date_key
JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = r.warehouse_sk
JOIN dwh.dim_plant p ON p.plant_sk = r.plant_sk
GROUP BY dd.month_start, wh.warehouse_id, wh.warehouse_name, p.plant_id, p.plant_name
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_ier_rm ON dwh.mv_ier_replenishment_monthly (month_start, warehouse_id, plant_id);
