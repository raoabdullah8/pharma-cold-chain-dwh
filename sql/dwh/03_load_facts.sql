-- Fact loads for one staging batch (incremental append; history is never truncated).
-- Dimension lookups resolve to the unknown member (-1) instead of dropping a fact row.

-- @step fact_sales
INSERT INTO dwh.fact_sales (sales_transaction_id, sale_date_key, delivery_date_key, expiry_date_key, medicine_sk,
    pharmacy_sk, hospital_sk, channel_key, profile_key, warehouse_sk, pharmacy_delivery_id, warehouse_lot_id,
    production_batch_id, prescription_id, sales_timestamp_utc, quantity_sold_packs, returned_quantity_packs,
    unit_retail_price_usd, gross_sales_usd, discount_usd, net_sales_usd, sales_tax_usd, cogs_usd, gross_margin_usd,
    days_to_expiry_at_sale, source_batch_id)
SELECT s.sales_transaction_id,
       CAST(TO_CHAR(s.sales_date, 'YYYYMMDD') AS INT),
       COALESCE(CAST(TO_CHAR(s.pharmacy_delivery_date, 'YYYYMMDD') AS INT), -1),
       COALESCE(CAST(TO_CHAR(s.batch_expiry_date, 'YYYYMMDD') AS INT), -1),
       COALESCE(m.medicine_sk, -1),
       COALESCE(p.pharmacy_sk, -1),
       COALESCE(h.hospital_sk, -1),
       c.channel_key,
       sp.profile_key,
       COALESCE(w.warehouse_sk, -1),
       s.pharmacy_delivery_id, s.warehouse_lot_id, s.production_batch_id, s.prescription_id, s.sales_timestamp_utc,
       s.quantity_sold_packs, s.returned_quantity_packs, s.unit_retail_price_usd, s.gross_sales_amount_usd,
       s.discount_amount_usd, s.net_sales_amount_usd, s.sales_tax_usd, s.cost_of_goods_sold_usd, s.gross_margin_usd,
       s.days_to_expiry_at_sale, s._batch_id
FROM staging.stg_pharmacy_sales_data s
-- SCD2 point-in-time lookup: the medicine version that was valid on the sale date
LEFT JOIN dwh.dim_medicine m ON m.medicine_id = s.medicine_id
      AND s.sales_date BETWEEN m.effective_from AND m.effective_to
LEFT JOIN dwh.dim_pharmacy p ON p.pharmacy_id = s.pharmacy_id
LEFT JOIN dwh.dim_hospital h ON h.hospital_id = s.hospital_id
LEFT JOIN dwh.dim_warehouse w ON w.warehouse_id = s.source_warehouse_id
JOIN dwh.dim_channel c ON c.sales_channel = s.sales_channel AND c.pharmacy_type = s.pharmacy_type
JOIN dwh.dim_sales_profile sp ON sp.customer_segment = s.customer_segment AND sp.payer_type = s.payer_type
      AND sp.payment_method = s.payment_method AND sp.prescription_required_flag = s.prescription_required_flag
      AND sp.promotion_code = COALESCE(s.promotion_code, 'NONE')
      AND sp.ecommerce_delivery_status = s.ecommerce_delivery_status
      AND sp.return_flag = s.return_flag AND sp.sale_status = s.sale_status
WHERE s._batch_id = ':batch_id'
ON CONFLICT (sales_transaction_id, sale_date_key) DO NOTHING;

-- @step fact_hospital_demand
INSERT INTO dwh.fact_hospital_demand (hospital_demand_record_id, month_date_key, hospital_sk, medicine_sk,
    demand_status_key, estimated_disease_cases, disease_related_admissions, outpatient_encounters,
    forecast_demand_packs, requested_qty_packs, approved_qty_packs, received_qty_packs, emergency_request_packs,
    opening_stock_packs, dispensed_qty_packs, consumed_qty_packs, wastage_qty_packs, closing_stock_packs,
    unfulfilled_demand_packs, stockout_days, service_level_pct, average_lead_time_days, demand_trend_index,
    source_batch_id)
SELECT d.hospital_demand_record_id, CAST(TO_CHAR(d.demand_month, 'YYYYMMDD') AS INT),
       COALESCE(h.hospital_sk, -1), COALESCE(m.medicine_sk, -1), ds.demand_status_key,
       d.estimated_disease_cases, d.disease_related_admissions, d.outpatient_encounters, d.forecast_demand_packs,
       d.requested_quantity_packs, d.approved_quantity_packs, d.received_quantity_packs,
       d.emergency_request_quantity_packs, d.opening_stock_packs, d.dispensed_quantity_packs,
       d.consumed_quantity_packs, d.wastage_quantity_packs, d.closing_stock_packs, d.unfulfilled_demand_packs,
       d.stockout_days, d.service_level_pct, d.average_lead_time_days, d.demand_trend_index, d._batch_id
FROM staging.stg_hospital_demand_data d
LEFT JOIN dwh.dim_hospital h ON h.hospital_id = d.hospital_id
LEFT JOIN dwh.dim_medicine m ON m.medicine_id = d.medicine_id
      AND d.demand_month BETWEEN m.effective_from AND m.effective_to
JOIN dwh.dim_demand_status ds ON ds.medication_request_status = d.medication_request_status
      AND ds.formulary_status = d.formulary_status
WHERE d._batch_id = ':batch_id'
ON CONFLICT DO NOTHING;
