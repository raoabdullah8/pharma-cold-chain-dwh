-- IER dimension loads for one staging batch. dim_date and dim_warehouse are conformed and loaded by
-- the SDI steps (dim_warehouse_scd1 reads stg_warehouse_data), so they are not repeated here.

-- @step dim_medicine_policy_scd1
-- replenishment policy attributes are Type 1 on every version of the medicine
UPDATE dwh.dim_medicine d
SET safety_stock_days = s.safety_stock_days,
    reorder_review_cycle_days = s.reorder_review_cycle_days,
    manufacturing_lead_time_days = s.manufacturing_lead_time_days,
    min_remaining_shelf_life_days = s.minimum_remaining_shelf_life_days,
    standard_batch_size_packs = s.standard_batch_size_packs
FROM (SELECT DISTINCT ON (medicine_id) * FROM staging.stg_master_data
      WHERE _batch_id = ':batch_id' ORDER BY medicine_id, _ingested_at DESC) s
WHERE d.medicine_id = s.medicine_id
  AND (d.safety_stock_days IS DISTINCT FROM s.safety_stock_days
       OR d.reorder_review_cycle_days IS DISTINCT FROM s.reorder_review_cycle_days
       OR d.manufacturing_lead_time_days IS DISTINCT FROM s.manufacturing_lead_time_days
       OR d.min_remaining_shelf_life_days IS DISTINCT FROM s.minimum_remaining_shelf_life_days
       OR d.standard_batch_size_packs IS DISTINCT FROM s.standard_batch_size_packs);

-- @step dim_plant_scd1
INSERT INTO dwh.dim_plant (plant_id, plant_gln, plant_name, updated_batch_id)
SELECT p.plant_id, MAX(p.gln), MAX(p.name), ':batch_id'
FROM (SELECT origin_plant_id AS plant_id, origin_plant_gln AS gln, origin_plant_name AS name
      FROM staging.stg_manufacturer_delivery_data WHERE _batch_id = ':batch_id'
      UNION ALL
      SELECT plant_id, NULL, NULL FROM staging.stg_manufacturing_data WHERE _batch_id = ':batch_id') p
WHERE p.plant_id IS NOT NULL
GROUP BY p.plant_id
ON CONFLICT (plant_id) DO UPDATE SET
    plant_gln = COALESCE(EXCLUDED.plant_gln, dwh.dim_plant.plant_gln),
    plant_name = COALESCE(EXCLUDED.plant_name, dwh.dim_plant.plant_name),
    updated_batch_id = EXCLUDED.updated_batch_id;

-- @step dim_carrier_scd1
INSERT INTO dwh.dim_carrier (carrier_id, carrier_name, updated_batch_id)
SELECT carrier_id, MAX(carrier_name), ':batch_id'
FROM staging.stg_manufacturer_delivery_data
WHERE _batch_id = ':batch_id' AND carrier_id IS NOT NULL
GROUP BY carrier_id
ON CONFLICT (carrier_id) DO UPDATE SET carrier_name = EXCLUDED.carrier_name,
    updated_batch_id = EXCLUDED.updated_batch_id;

-- @step dim_batch_scd1
-- 1) full records from the MES (manufacturing file) overwrite whatever is there (Type 1)
INSERT INTO dwh.dim_batch (production_batch_id, manufacturing_order_id, medicine_id, plant_id, manufacturing_priority,
    demand_signal_source, order_date, actual_completion_date, batch_release_date, expiry_date, shelf_life_days,
    batch_status, quality_test_status, yield_pct, deviation_flag, source, updated_batch_id)
SELECT DISTINCT ON (production_batch_id)
       production_batch_id, manufacturing_order_id, medicine_id, plant_id, manufacturing_priority,
       demand_signal_source, order_date, actual_completion_date, batch_release_date, expiry_date,
       expiry_date - COALESCE(batch_release_date, actual_completion_date),
       batch_status, quality_test_status, yield_pct, deviation_flag, 'MES', ':batch_id'
FROM staging.stg_manufacturing_data
WHERE _batch_id = ':batch_id' AND production_batch_id IS NOT NULL
ORDER BY production_batch_id, _ingested_at DESC
ON CONFLICT (production_batch_id) DO UPDATE SET
    manufacturing_order_id = EXCLUDED.manufacturing_order_id, medicine_id = EXCLUDED.medicine_id,
    plant_id = EXCLUDED.plant_id, manufacturing_priority = EXCLUDED.manufacturing_priority,
    demand_signal_source = EXCLUDED.demand_signal_source, order_date = EXCLUDED.order_date,
    actual_completion_date = EXCLUDED.actual_completion_date, batch_release_date = EXCLUDED.batch_release_date,
    expiry_date = EXCLUDED.expiry_date, shelf_life_days = EXCLUDED.shelf_life_days,
    batch_status = EXCLUDED.batch_status, quality_test_status = EXCLUDED.quality_test_status,
    yield_pct = EXCLUDED.yield_pct, deviation_flag = EXCLUDED.deviation_flag, source = 'MES',
    updated_batch_id = EXCLUDED.updated_batch_id;

-- 2) batches only seen in the warehouse (produced in an earlier period): minimal record from the WMS,
--    upgraded automatically when the MES record arrives
INSERT INTO dwh.dim_batch (production_batch_id, medicine_id, expiry_date, source, updated_batch_id)
SELECT production_batch_id, MAX(medicine_id), MAX(batch_expiry_date), 'WMS', ':batch_id'
FROM staging.stg_warehouse_data
WHERE _batch_id = ':batch_id' AND production_batch_id IS NOT NULL
GROUP BY production_batch_id
ON CONFLICT (production_batch_id) DO NOTHING;

-- @step dim_inventory_profile_junk
INSERT INTO dwh.dim_inventory_profile (inventory_status, storage_condition, stockout_flag, near_expiry_flag,
    fefo_compliance_flag, cycle_count_performed_flag)
SELECT DISTINCT COALESCE(inventory_status, 'Unknown'), COALESCE(storage_condition, 'Unknown'),
       COALESCE(stockout_flag, 'N'), COALESCE(near_expiry_flag, 'N'), COALESCE(fefo_compliance_flag, 'Y'),
       COALESCE(cycle_count_performed_flag, 'N')
FROM staging.stg_warehouse_data
WHERE _batch_id = ':batch_id'
ON CONFLICT DO NOTHING;
