-- IER fact loads for one staging batch (incremental append, idempotent on the natural keys).
-- Dimension lookups resolve to the unknown member (-1) instead of dropping a fact row.

-- @step ensure_snapshot_partitions
-- one monthly partition of fact_inventory_snapshot for every month the batch brings (partition by SnapshotDate)
DO $$
DECLARE m DATE;
BEGIN
    FOR m IN SELECT DISTINCT DATE_TRUNC('month', snapshot_date)::date
             FROM staging.stg_warehouse_data
             WHERE _batch_id = ':batch_id' AND snapshot_date IS NOT NULL
    LOOP
        EXECUTE format('CREATE TABLE IF NOT EXISTS dwh.fact_inventory_snapshot_%s PARTITION OF dwh.fact_inventory_snapshot '
                       'FOR VALUES FROM (%s) TO (%s)',
                       TO_CHAR(m, 'YYYYMM'), TO_CHAR(m, 'YYYYMMDD'), TO_CHAR((m + INTERVAL '1 month')::date, 'YYYYMMDD'));
    END LOOP;
END $$;

-- @step fact_inventory_snapshot
INSERT INTO dwh.fact_inventory_snapshot (inventory_snapshot_id, snapshot_date_key, expiry_date_key, medicine_sk,
    warehouse_sk, batch_sk, inventory_profile_key, warehouse_lot_id, storage_zone_id, opening_qty, received_qty,
    quarantine_qty, available_qty, reserved_qty, picked_qty, shipped_qty, transfer_in_qty, transfer_out_qty,
    damaged_qty, expired_qty, adjustment_qty, closing_qty, cycle_count_variance_packs, dock_to_stock_hours,
    picking_accuracy_pct, allocated_bin_capacity, days_remaining_shelf_life, pct_shelf_life_remaining,
    below_min_shelf_life, expiry_bucket, unit_cost_usd, stock_value_usd, fefo_pick_flag, fefo_pick_compliant,
    fefo_skip_lot, source_batch_id)
SELECT w.inventory_snapshot_id,
       CAST(TO_CHAR(w.snapshot_date, 'YYYYMMDD') AS INT),
       COALESCE(CAST(TO_CHAR(w.batch_expiry_date, 'YYYYMMDD') AS INT), -1),
       COALESCE(m.medicine_sk, -1),
       COALESCE(wh.warehouse_sk, -1),
       COALESCE(b.batch_sk, -1),
       ip.inventory_profile_key,
       w.warehouse_lot_id, w.storage_zone_id,
       w.opening_quantity_packs, w.received_quantity_packs, w.quarantine_quantity_packs, w.available_quantity_packs,
       w.reserved_quantity_packs, w.picked_quantity_packs, w.shipped_quantity_packs, w.transfer_in_quantity_packs,
       w.transfer_out_quantity_packs, w.damaged_quantity_packs, w.expired_quantity_packs,
       w.adjustment_quantity_packs, w.closing_quantity_packs, w.cycle_count_variance_packs, w.dock_to_stock_hours,
       w.order_picking_accuracy_pct, w.allocated_bin_capacity_packs,
       -- Days Remaining Shelf Life (recomputed from dates, not trusted from the file)
       w.batch_expiry_date - w.snapshot_date,
       ROUND(100.0 * (w.batch_expiry_date - w.snapshot_date)
             / NULLIF(COALESCE(b.shelf_life_days, m.shelf_life_months * 30), 0), 2),
       CASE WHEN w.batch_expiry_date - w.snapshot_date < COALESCE(m.min_remaining_shelf_life_days, 0) THEN 1 ELSE 0 END,
       CASE WHEN w.batch_expiry_date - w.snapshot_date < 0 THEN 'Expired'
            WHEN w.batch_expiry_date - w.snapshot_date <= 30 THEN '0-30 days'
            WHEN w.batch_expiry_date - w.snapshot_date <= 60 THEN '31-60 days'
            WHEN w.batch_expiry_date - w.snapshot_date <= 90 THEN '61-90 days'
            WHEN w.batch_expiry_date - w.snapshot_date <= 180 THEN '91-180 days'
            ELSE '180+ days' END,
       m.unit_manufacturing_cost_usd,
       ROUND(w.closing_quantity_packs * COALESCE(m.unit_manufacturing_cost_usd, 0), 2),
       CASE WHEN w.picked_quantity_packs > 0 THEN 1 ELSE 0 END,
       -- FEFO Compliance: the WMS audit flag, counted on lots that were picked that day
       CASE WHEN w.picked_quantity_packs > 0 THEN CASE WHEN w.fefo_compliance_flag = 'N' THEN 0 ELSE 1 END END,
       -- FEFO skip-lot check (our own rule): a later-expiring lot was picked while an earlier-expiring,
       -- sellable lot of the same medicine in the same warehouse still had stock and was not picked at all
       CASE WHEN w.picked_quantity_packs > 0 THEN
            CASE WHEN EXISTS (SELECT 1 FROM staging.stg_warehouse_data o
                              WHERE o._batch_id = w._batch_id AND o.snapshot_date = w.snapshot_date
                                AND o.warehouse_id = w.warehouse_id AND o.medicine_id = w.medicine_id
                                AND o.warehouse_lot_id <> w.warehouse_lot_id
                                AND o.closing_quantity_packs > 0 AND o.picked_quantity_packs = 0
                                AND o.inventory_status IN ('Available', 'Near expiry')
                                AND o.batch_expiry_date < w.batch_expiry_date
                                AND o.batch_expiry_date >= w.snapshot_date)
                 THEN 1 ELSE 0 END
       END,
       w._batch_id
FROM staging.stg_warehouse_data w
-- SCD2 point-in-time lookup: the medicine version (cost) valid on the snapshot date
LEFT JOIN dwh.dim_medicine m ON m.medicine_id = w.medicine_id
      AND w.snapshot_date BETWEEN m.effective_from AND m.effective_to
LEFT JOIN dwh.dim_warehouse wh ON wh.warehouse_id = w.warehouse_id
LEFT JOIN dwh.dim_batch b ON b.production_batch_id = w.production_batch_id
JOIN dwh.dim_inventory_profile ip ON ip.inventory_status = COALESCE(w.inventory_status, 'Unknown')
      AND ip.storage_condition = COALESCE(w.storage_condition, 'Unknown')
      AND ip.stockout_flag = COALESCE(w.stockout_flag, 'N')
      AND ip.near_expiry_flag = COALESCE(w.near_expiry_flag, 'N')
      AND ip.fefo_compliance_flag = COALESCE(w.fefo_compliance_flag, 'Y')
      AND ip.cycle_count_performed_flag = COALESCE(w.cycle_count_performed_flag, 'N')
WHERE w._batch_id = ':batch_id'
ON CONFLICT (inventory_snapshot_id, snapshot_date_key) DO NOTHING;

-- @step fact_batch_production
INSERT INTO dwh.fact_batch_production (manufacturing_order_id, order_date_key, release_date_key, expiry_date_key,
    medicine_sk, plant_sk, batch_sk, planned_qty, actual_qty, rejected_qty, released_qty, yield_pct,
    planned_lead_time_days, actual_lead_time_days, delay_days, delay_reason, downtime_hours, total_cost_usd,
    cost_per_released_pack_usd, deviation_flag, source_batch_id)
SELECT DISTINCT ON (s.manufacturing_order_id)
       s.manufacturing_order_id,
       COALESCE(CAST(TO_CHAR(s.order_date, 'YYYYMMDD') AS INT), -1),
       COALESCE(CAST(TO_CHAR(s.batch_release_date, 'YYYYMMDD') AS INT), -1),
       COALESCE(CAST(TO_CHAR(s.expiry_date, 'YYYYMMDD') AS INT), -1),
       COALESCE(m.medicine_sk, -1), COALESCE(p.plant_sk, -1), COALESCE(b.batch_sk, -1),
       s.planned_quantity_packs, s.actual_quantity_packs, s.rejected_quantity_packs, s.released_quantity_packs,
       s.yield_pct,
       s.planned_completion_date - s.planned_start_date,
       s.batch_release_date - s.order_date,
       s.delay_days, s.delay_reason, s.downtime_hours, s.total_manufacturing_cost_usd,
       s.cost_per_released_pack_usd,
       CASE WHEN s.deviation_flag = 'Y' THEN 1 ELSE 0 END,
       s._batch_id
FROM staging.stg_manufacturing_data s
LEFT JOIN dwh.dim_medicine m ON m.medicine_id = s.medicine_id
      AND s.order_date BETWEEN m.effective_from AND m.effective_to
LEFT JOIN dwh.dim_plant p ON p.plant_id = s.plant_id
LEFT JOIN dwh.dim_batch b ON b.production_batch_id = s.production_batch_id
WHERE s._batch_id = ':batch_id' AND s.manufacturing_order_id IS NOT NULL
ORDER BY s.manufacturing_order_id, s._ingested_at DESC
ON CONFLICT (manufacturing_order_id) DO NOTHING;

-- @step fact_replenishment
INSERT INTO dwh.fact_replenishment (shipment_id, shipment_line_number, dispatch_date_key, promised_date_key,
    delivery_date_key, medicine_sk, plant_sk, warehouse_sk, carrier_sk, batch_sk, transport_mode,
    cold_chain_required, shipped_qty, received_qty, damaged_qty, short_qty, distance_miles, transit_hours,
    delivery_delay_days, order_to_receipt_days, on_time_flag, in_full_flag, otif_flag, freight_cost_usd,
    source_batch_id)
SELECT DISTINCT ON (d.shipment_id, d.shipment_line_number)
       d.shipment_id, d.shipment_line_number,
       COALESCE(CAST(TO_CHAR(d.dispatch_date, 'YYYYMMDD') AS INT), -1),
       COALESCE(CAST(TO_CHAR(d.promised_delivery_date, 'YYYYMMDD') AS INT), -1),
       COALESCE(CAST(TO_CHAR(d.actual_delivery_date, 'YYYYMMDD') AS INT), -1),
       COALESCE(m.medicine_sk, -1), COALESCE(p.plant_sk, -1), COALESCE(wh.warehouse_sk, -1),
       COALESCE(c.carrier_sk, -1), COALESCE(b.batch_sk, -1),
       d.transport_mode, d.cold_chain_required_flag,
       d.shipped_quantity_packs, d.received_quantity_packs, d.damaged_quantity_packs, d.short_quantity_packs,
       d.distance_miles, d.transit_hours,
       GREATEST(d.actual_delivery_date - d.promised_delivery_date, 0),
       d.actual_delivery_date - b.order_date,
       CASE WHEN d.on_time_delivery_flag = 'Y' THEN 1 ELSE 0 END,
       CASE WHEN d.in_full_delivery_flag = 'Y' THEN 1 ELSE 0 END,
       CASE WHEN d.otif_flag = 'Y' THEN 1 ELSE 0 END,
       d.freight_cost_usd, d._batch_id
FROM staging.stg_manufacturer_delivery_data d
LEFT JOIN dwh.dim_medicine m ON m.medicine_id = d.medicine_id
      AND d.dispatch_date BETWEEN m.effective_from AND m.effective_to
LEFT JOIN dwh.dim_plant p ON p.plant_id = d.origin_plant_id
LEFT JOIN dwh.dim_warehouse wh ON wh.warehouse_id = d.destination_warehouse_id
LEFT JOIN dwh.dim_carrier c ON c.carrier_id = d.carrier_id
LEFT JOIN dwh.dim_batch b ON b.production_batch_id = d.production_batch_id
WHERE d._batch_id = ':batch_id' AND d.shipment_id IS NOT NULL
ORDER BY d.shipment_id, d.shipment_line_number, d._ingested_at DESC
ON CONFLICT (shipment_id, shipment_line_number) DO NOTHING;
