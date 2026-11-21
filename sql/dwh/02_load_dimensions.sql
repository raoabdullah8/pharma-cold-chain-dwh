-- Dimension loads for one staging batch. ':batch_id' is substituted by src/transform/transform.py.
-- Every statement is idempotent, so a failed Airflow task can simply be retried.

-- @step dim_date
INSERT INTO dwh.dim_date
SELECT CAST(TO_CHAR(d, 'YYYYMMDD') AS INT), d, CAST(EXTRACT(DAY FROM d) AS SMALLINT), TRIM(TO_CHAR(d, 'Day')),
       CAST(EXTRACT(ISODOW FROM d) AS SMALLINT), CAST(EXTRACT(WEEK FROM d) AS SMALLINT),
       CAST(EXTRACT(MONTH FROM d) AS SMALLINT), TRIM(TO_CHAR(d, 'Month')), CAST(EXTRACT(QUARTER FROM d) AS SMALLINT),
       CAST(EXTRACT(YEAR FROM d) AS SMALLINT), TO_CHAR(d, 'YYYY-MM'), TO_CHAR(d, 'YYYY') || '-Q' || EXTRACT(QUARTER FROM d),
       CAST(DATE_TRUNC('month', d) AS DATE), EXTRACT(ISODOW FROM d) IN (6, 7),
       d = CAST(DATE_TRUNC('month', d) + INTERVAL '1 month - 1 day' AS DATE)
FROM GENERATE_SERIES(DATE '2022-01-01', DATE '2029-12-31', INTERVAL '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING;

-- @step dim_medicine_scd2
-- 1) the incoming master snapshot with a hash of every tracked attribute
DROP TABLE IF EXISTS tmp_medicine_in;
CREATE TEMP TABLE tmp_medicine_in AS
SELECT DISTINCT ON (medicine_id) s.*,
       MD5(CONCAT_WS('|', generic_name, fictional_brand_name, disease_category, therapeutic_class, dosage_form,
           strength, pack_size, prescription_class, cold_chain_flag, storage_min_temp_c, storage_max_temp_c,
           shelf_life_months, primary_supplier_id, primary_plant_id, unit_manufacturing_cost_usd,
           wholesale_price_usd, recommended_retail_price_usd, product_status)) AS row_hash
FROM staging.stg_master_data s
WHERE s._batch_id = ':batch_id'
ORDER BY medicine_id, _ingested_at DESC;

-- 2) close the current version of every medicine whose attributes changed
UPDATE dwh.dim_medicine d
SET effective_to = i.effective_from_date - 1, is_current = FALSE
FROM tmp_medicine_in i
WHERE d.medicine_id = i.medicine_id AND d.is_current AND d.row_hash <> i.row_hash
  AND i.effective_from_date > d.effective_from;

-- 3) insert a new version for new or changed medicines
INSERT INTO dwh.dim_medicine (medicine_id, internal_sku, gtin14, generic_name, brand_name, disease_category,
    icd10_category, atc_code, therapeutic_class, dosage_form, strength, route_of_administration, pack_size,
    prescription_class, controlled_medicine_flag, cold_chain_flag, storage_min_temp_c, storage_max_temp_c,
    shelf_life_months, primary_supplier_id, primary_plant_id, unit_manufacturing_cost_usd, wholesale_price_usd,
    retail_price_usd, product_status, effective_from, version_no, row_hash, source_batch_id)
SELECT i.medicine_id, i.internal_sku, i.gtin14, i.generic_name, i.fictional_brand_name, i.disease_category,
       i.icd10_category, i.atc_code, i.therapeutic_class, i.dosage_form, i.strength, i.route_of_administration,
       i.pack_size, i.prescription_class, i.controlled_medicine_flag, i.cold_chain_flag, i.storage_min_temp_c,
       i.storage_max_temp_c, i.shelf_life_months, i.primary_supplier_id, i.primary_plant_id,
       i.unit_manufacturing_cost_usd, i.wholesale_price_usd, i.recommended_retail_price_usd, i.product_status,
       i.effective_from_date,
       COALESCE((SELECT MAX(version_no) FROM dwh.dim_medicine x WHERE x.medicine_id = i.medicine_id), 0) + 1,
       i.row_hash, ':batch_id'
FROM tmp_medicine_in i
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_medicine d
                  WHERE d.medicine_id = i.medicine_id AND d.is_current AND d.row_hash = i.row_hash)
ON CONFLICT (medicine_id, effective_from) DO NOTHING;

-- @step dim_pharmacy_scd1
INSERT INTO dwh.dim_pharmacy (pharmacy_id, pharmacy_gln, pharmacy_name, pharmacy_type, hospital_id, city, state,
                              country_code, updated_batch_id)
SELECT DISTINCT ON (pharmacy_id) pharmacy_id, pharmacy_gln, pharmacy_name, pharmacy_type, hospital_id,
       pharmacy_city, pharmacy_state, country_code, ':batch_id'
FROM staging.stg_pharmacy_sales_data WHERE _batch_id = ':batch_id'
ORDER BY pharmacy_id, sales_timestamp_utc DESC
ON CONFLICT (pharmacy_id) DO UPDATE SET
    pharmacy_name = EXCLUDED.pharmacy_name, pharmacy_type = EXCLUDED.pharmacy_type,
    hospital_id = EXCLUDED.hospital_id, city = EXCLUDED.city, state = EXCLUDED.state,
    updated_batch_id = EXCLUDED.updated_batch_id;

-- @step dim_hospital_scd1
INSERT INTO dwh.dim_hospital (hospital_id, hospital_gln, hospital_name, hospital_type, hospital_pharmacy_id, city,
       state, licensed_beds, icu_beds, bed_size_band, avg_occupancy_rate_pct, trauma_level, catchment_population,
       updated_batch_id)
SELECT DISTINCT ON (hospital_id) hospital_id, hospital_gln, hospital_name, hospital_type, hospital_pharmacy_id, city,
       state, licensed_beds, icu_beds,
       CASE WHEN licensed_beds < 400 THEN 'Small (<400 beds)' WHEN licensed_beds < 700 THEN 'Medium (400-699 beds)'
            ELSE 'Large (700+ beds)' END,
       average_occupancy_rate_pct, COALESCE(trauma_level, 'None'), catchment_population, ':batch_id'
FROM staging.stg_hospital_demand_data WHERE _batch_id = ':batch_id'
ORDER BY hospital_id, demand_month DESC
ON CONFLICT (hospital_id) DO UPDATE SET
    licensed_beds = EXCLUDED.licensed_beds, icu_beds = EXCLUDED.icu_beds, bed_size_band = EXCLUDED.bed_size_band,
    avg_occupancy_rate_pct = EXCLUDED.avg_occupancy_rate_pct, trauma_level = EXCLUDED.trauma_level,
    catchment_population = EXCLUDED.catchment_population, updated_batch_id = EXCLUDED.updated_batch_id;

-- @step dim_warehouse_scd1
INSERT INTO dwh.dim_warehouse (warehouse_id, warehouse_gln, warehouse_name, city, state, total_capacity_packs)
SELECT w.warehouse_id, w.warehouse_gln, w.warehouse_name, d.destination_city, d.destination_state, w.cap
FROM (SELECT warehouse_id, MAX(warehouse_gln) AS warehouse_gln, MAX(warehouse_name) AS warehouse_name,
             MAX(warehouse_total_capacity_packs) AS cap
      FROM staging.stg_warehouse_data WHERE _batch_id = ':batch_id' GROUP BY warehouse_id) w
LEFT JOIN (SELECT destination_warehouse_id, MAX(destination_city) AS destination_city,
                  MAX(destination_state) AS destination_state
           FROM staging.stg_manufacturer_delivery_data GROUP BY destination_warehouse_id) d
       ON d.destination_warehouse_id = w.warehouse_id
ON CONFLICT (warehouse_id) DO UPDATE SET warehouse_name = EXCLUDED.warehouse_name,
    total_capacity_packs = EXCLUDED.total_capacity_packs,
    city = COALESCE(EXCLUDED.city, dwh.dim_warehouse.city), state = COALESCE(EXCLUDED.state, dwh.dim_warehouse.state);

-- @step dim_channel
INSERT INTO dwh.dim_channel (sales_channel, pharmacy_type, business_channel)
SELECT DISTINCT sales_channel, pharmacy_type,
       CASE WHEN sales_channel = 'Ecommerce' THEN 'E-commerce'
            WHEN pharmacy_type = 'Hospital Pharmacy' THEN 'Hospital' ELSE 'Retail' END
FROM staging.stg_pharmacy_sales_data WHERE _batch_id = ':batch_id'
ON CONFLICT (sales_channel, pharmacy_type) DO NOTHING;

-- @step dim_sales_profile_junk
INSERT INTO dwh.dim_sales_profile (customer_segment, payer_type, payment_method, prescription_required_flag,
       promotion_code, ecommerce_delivery_status, return_flag, sale_status)
SELECT DISTINCT customer_segment, payer_type, payment_method, prescription_required_flag,
       COALESCE(promotion_code, 'NONE'), ecommerce_delivery_status, return_flag, sale_status
FROM staging.stg_pharmacy_sales_data WHERE _batch_id = ':batch_id'
ON CONFLICT DO NOTHING;

-- @step dim_demand_status_junk
INSERT INTO dwh.dim_demand_status (medication_request_status, formulary_status)
SELECT DISTINCT medication_request_status, formulary_status
FROM staging.stg_hospital_demand_data WHERE _batch_id = ':batch_id'
ON CONFLICT DO NOTHING;
