-- EET dimension loads for one staging batch. dim_date, dim_medicine, dim_warehouse (SDI) and
-- dim_batch, dim_plant, dim_carrier (IER) are conformed and loaded by those marts' steps.

-- @step dim_shipment_scd1
INSERT INTO dwh.dim_shipment (shipment_id, sscc18, transport_mode, cold_chain_required, carrier_id, carrier_name,
    origin_plant_id, destination_warehouse_id, lane, seal_number, distance_miles, updated_batch_id)
SELECT shipment_id, MAX(sscc18), MAX(transport_mode), MAX(cold_chain_required_flag), MAX(carrier_id), MAX(carrier_name),
       MAX(origin_plant_id), MAX(destination_warehouse_id),
       MAX(origin_plant_id) || ' -> ' || MAX(destination_warehouse_id), MAX(seal_number), MAX(distance_miles), ':batch_id'
FROM staging.stg_manufacturer_delivery_data
WHERE _batch_id = ':batch_id' AND shipment_id IS NOT NULL
GROUP BY shipment_id
ON CONFLICT (shipment_id) DO UPDATE SET sscc18 = EXCLUDED.sscc18, transport_mode = EXCLUDED.transport_mode,
    cold_chain_required = EXCLUDED.cold_chain_required, carrier_id = EXCLUDED.carrier_id,
    carrier_name = EXCLUDED.carrier_name, origin_plant_id = EXCLUDED.origin_plant_id,
    destination_warehouse_id = EXCLUDED.destination_warehouse_id, lane = EXCLUDED.lane,
    seal_number = EXCLUDED.seal_number, distance_miles = EXCLUDED.distance_miles,
    updated_batch_id = EXCLUDED.updated_batch_id;

-- shipments seen only in telemetry (their delivery record arrives in a later file): minimal member
INSERT INTO dwh.dim_shipment (shipment_id, sscc18, lane, updated_batch_id)
SELECT shipment_id, MAX(sscc18), 'unknown lane', ':batch_id'
FROM staging.stg_iot_streaming_data
WHERE _batch_id = ':batch_id' AND shipment_id IS NOT NULL
GROUP BY shipment_id
ON CONFLICT (shipment_id) DO NOTHING;

-- @step dim_device_scd1
INSERT INTO dwh.dim_device (device_id, device_type, asset_type, location_type, warehouse_id, storage_zone_id,
    storage_condition, shipment_id, min_temp_c, max_temp_c, max_humidity_pct, reading_interval_min, first_seen_utc,
    last_seen_utc, updated_batch_id)
SELECT device_id, MAX(device_type), MAX(asset_type),
       CASE WHEN MAX(asset_type) = 'Shipment' THEN 'In transit' ELSE 'Warehouse zone' END,
       MAX(warehouse_id), MAX(storage_zone_id),
       MAX(storage_min_temp_c) || '-' || MAX(storage_max_temp_c) || ' C',
       MAX(shipment_id), MAX(storage_min_temp_c), MAX(storage_max_temp_c), MAX(max_humidity_pct),
       CASE WHEN MAX(asset_type) = 'Shipment' THEN 30 ELSE 180 END,
       MIN(event_timestamp_utc), MAX(event_timestamp_utc), ':batch_id'
FROM staging.stg_iot_streaming_data
WHERE _batch_id = ':batch_id' AND device_id IS NOT NULL
GROUP BY device_id
ON CONFLICT (device_id) DO UPDATE SET device_type = EXCLUDED.device_type, asset_type = EXCLUDED.asset_type,
    location_type = EXCLUDED.location_type,
    warehouse_id = COALESCE(EXCLUDED.warehouse_id, dwh.dim_device.warehouse_id),
    storage_zone_id = COALESCE(EXCLUDED.storage_zone_id, dwh.dim_device.storage_zone_id),
    storage_condition = EXCLUDED.storage_condition,
    shipment_id = COALESCE(EXCLUDED.shipment_id, dwh.dim_device.shipment_id),
    min_temp_c = EXCLUDED.min_temp_c, max_temp_c = EXCLUDED.max_temp_c, max_humidity_pct = EXCLUDED.max_humidity_pct,
    reading_interval_min = EXCLUDED.reading_interval_min,
    first_seen_utc = LEAST(dwh.dim_device.first_seen_utc, EXCLUDED.first_seen_utc),
    last_seen_utc = GREATEST(dwh.dim_device.last_seen_utc, EXCLUDED.last_seen_utc),
    updated_batch_id = EXCLUDED.updated_batch_id;
