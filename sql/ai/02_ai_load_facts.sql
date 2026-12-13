-- AI layer load for one batch: recompute the consolidated fact for every day the batch can affect
-- (from the earliest event date in the batch onwards), so late facts are always reflected.

-- @step fact_inventory_360_daily
DROP TABLE IF EXISTS ai_win;
CREATE TEMP TABLE ai_win AS            -- earliest date this batch touches, across the three source processes
    SELECT LEAST(
        (SELECT MIN(CAST(TO_CHAR(snapshot_date, 'YYYYMMDD') AS INT)) FROM staging.stg_warehouse_data WHERE _batch_id = ':batch_id'),
        (SELECT MIN(CAST(TO_CHAR(sales_date, 'YYYYMMDD') AS INT)) FROM staging.stg_pharmacy_sales_data WHERE _batch_id = ':batch_id'),
        (SELECT MIN(CAST(TO_CHAR(actual_delivery_date, 'YYYYMMDD') AS INT)) FROM staging.stg_manufacturer_delivery_data WHERE _batch_id = ':batch_id')
    ) AS from_key;
DELETE FROM dwh.fact_inventory_360_daily WHERE date_key >= (SELECT from_key FROM ai_win);
WITH demand AS (
    SELECT s.sale_date_key AS date_key, s.warehouse_sk, m.medicine_id,
           SUM(s.quantity_sold_packs) AS demand_packs, SUM(s.net_sales_usd) AS net_sales_usd,
           SUM(s.returned_quantity_packs) AS returned_packs
    FROM dwh.fact_sales s JOIN dwh.dim_medicine m ON m.medicine_sk = s.medicine_sk
    WHERE s.sale_date_key >= (SELECT from_key FROM ai_win) AND s.warehouse_sk <> -1
    GROUP BY 1, 2, 3
), supply AS (
    SELECT r.delivery_date_key AS date_key, r.warehouse_sk, m.medicine_id,
           SUM(r.received_qty) AS inbound_packs, COUNT(DISTINCT r.shipment_id) AS inbound_shipments
    FROM dwh.fact_replenishment r JOIN dwh.dim_medicine m ON m.medicine_sk = r.medicine_sk
    WHERE r.delivery_date_key >= (SELECT from_key FROM ai_win)
    GROUP BY 1, 2, 3
), zone_bad AS (         -- monitored zone x day with an excursion (EET)
    SELECT d.storage_zone_id, f.event_date_key AS date_key, SUM(f.temp_excursion) * MAX(d.reading_interval_min) AS exc_min
    FROM dwh.fact_telemetry_reading f JOIN dwh.dim_device d ON d.device_sk = f.device_sk
    WHERE d.location_type = 'Warehouse zone' AND f.temp_excursion = 1 AND f.event_date_key >= (SELECT from_key FROM ai_win)
    GROUP BY 1, 2
), stock AS (
    SELECT i.snapshot_date_key AS date_key, i.warehouse_sk, m.medicine_id,
           SUM(i.closing_qty) AS on_hand_packs, SUM(i.stock_value_usd) AS stock_value_usd,
           SUM(CASE WHEN i.days_remaining_shelf_life <= 90 THEN i.closing_qty ELSE 0 END) AS near_expiry_90_packs,
           SUM(CASE WHEN i.days_remaining_shelf_life <= 90 THEN i.stock_value_usd ELSE 0 END) AS near_expiry_90_value,
           SUM(CASE WHEN i.below_min_shelf_life = 1 THEN i.closing_qty ELSE 0 END) AS below_min_shelf_packs,
           SUM(CASE WHEN z.exc_min > 0 THEN i.closing_qty ELSE 0 END) AS exposed_packs,
           MAX(COALESCE(z.exc_min, 0)) AS zone_excursion_minutes
    FROM dwh.fact_inventory_snapshot i
    JOIN dwh.dim_medicine m ON m.medicine_sk = i.medicine_sk
    LEFT JOIN zone_bad z ON z.storage_zone_id = i.storage_zone_id AND z.date_key = i.snapshot_date_key
    WHERE i.snapshot_date_key >= (SELECT from_key FROM ai_win)
    GROUP BY 1, 2, 3
), keys AS (
    SELECT date_key, warehouse_sk, medicine_id FROM demand UNION
    SELECT date_key, warehouse_sk, medicine_id FROM supply UNION
    SELECT date_key, warehouse_sk, medicine_id FROM stock
)
INSERT INTO dwh.fact_inventory_360_daily (date_key, warehouse_sk, medicine_id, demand_packs, net_sales_usd,
    returned_packs, inbound_packs, inbound_shipments, on_hand_packs, stock_value_usd, near_expiry_90_packs,
    near_expiry_90_value, below_min_shelf_packs, exposed_packs, zone_excursion_minutes, source_batch_id)
SELECT k.date_key, k.warehouse_sk, k.medicine_id,
       COALESCE(d.demand_packs, 0), COALESCE(d.net_sales_usd, 0), COALESCE(d.returned_packs, 0),
       COALESCE(s.inbound_packs, 0), COALESCE(s.inbound_shipments, 0),
       st.on_hand_packs, st.stock_value_usd, st.near_expiry_90_packs, st.near_expiry_90_value,
       st.below_min_shelf_packs, st.exposed_packs, st.zone_excursion_minutes, ':batch_id'
FROM keys k
LEFT JOIN demand d ON d.date_key = k.date_key AND d.warehouse_sk = k.warehouse_sk AND d.medicine_id = k.medicine_id
LEFT JOIN supply s ON s.date_key = k.date_key AND s.warehouse_sk = k.warehouse_sk AND s.medicine_id = k.medicine_id
LEFT JOIN stock st ON st.date_key = k.date_key AND st.warehouse_sk = k.warehouse_sk AND st.medicine_id = k.medicine_id;
