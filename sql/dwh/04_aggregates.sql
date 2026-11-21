-- Query-optimisation layer: pre-aggregated, pre-joined materialized views.
-- Refreshed (CONCURRENTLY, thanks to the unique indexes) at the end of every pipeline run.

-- @step mv_sales_monthly
-- grain: month x business channel x medicine (thousands of rows instead of 600k+ facts)
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_sales_monthly AS
SELECT d.month_start, d.year_month, d.year_quarter, c.business_channel,
       m.medicine_id, m.generic_name, m.therapeutic_class, m.disease_category, m.cold_chain_flag,
       COUNT(*)                         AS transactions,
       SUM(f.quantity_sold_packs)       AS units_sold,
       SUM(f.returned_quantity_packs)   AS units_returned,
       SUM(f.gross_sales_usd)           AS gross_sales_usd,
       SUM(f.discount_usd)              AS discount_usd,
       SUM(f.net_sales_usd)             AS net_sales_usd,
       SUM(f.cogs_usd)                  AS cogs_usd,
       SUM(f.gross_margin_usd)          AS gross_margin_usd
FROM dwh.fact_sales f
JOIN dwh.dim_date d     ON d.date_key = f.sale_date_key
JOIN dwh.dim_channel c  ON c.channel_key = f.channel_key
JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
GROUP BY d.month_start, d.year_month, d.year_quarter, c.business_channel, m.medicine_id, m.generic_name,
         m.therapeutic_class, m.disease_category, m.cold_chain_flag
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_sales_monthly ON dwh.mv_sales_monthly (month_start, business_channel, medicine_id);
CREATE INDEX IF NOT EXISTS ix_mv_sales_monthly_ch ON dwh.mv_sales_monthly (business_channel);

-- @step mv_hospital_demand_monthly
-- pre-joined (denormalised) hospital demand snapshot
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_hospital_demand_monthly AS
SELECT d.month_start, d.year_month, d.year_quarter, h.hospital_id, h.hospital_name, h.hospital_type, h.bed_size_band,
       m.medicine_id, m.generic_name, m.disease_category, m.therapeutic_class,
       SUM(f.forecast_demand_packs)     AS forecast_packs,
       SUM(f.requested_qty_packs)       AS requested_packs,
       SUM(f.received_qty_packs)        AS received_packs,
       SUM(f.dispensed_qty_packs)       AS dispensed_packs,
       SUM(f.consumed_qty_packs)        AS consumed_packs,
       SUM(f.unfulfilled_demand_packs)  AS unfulfilled_packs,
       SUM(f.emergency_request_packs)   AS emergency_packs,
       SUM(f.stockout_days)             AS stockout_days,
       SUM(f.closing_stock_packs)       AS closing_stock_packs,
       SUM(ABS(f.consumed_qty_packs - f.forecast_demand_packs)) AS abs_forecast_error
FROM dwh.fact_hospital_demand f
JOIN dwh.dim_date d     ON d.date_key = f.month_date_key
JOIN dwh.dim_hospital h ON h.hospital_sk = f.hospital_sk
JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
GROUP BY d.month_start, d.year_month, d.year_quarter, h.hospital_id, h.hospital_name, h.hospital_type,
         h.bed_size_band, m.medicine_id, m.generic_name, m.disease_category, m.therapeutic_class
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_hdm ON dwh.mv_hospital_demand_monthly (month_start, hospital_id, medicine_id);

-- @step mv_hospital_sales_vs_demand
-- drill-across of the two facts on their conformed dimensions (month, hospital, medicine)
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_hospital_sales_vs_demand AS
WITH s AS (
    SELECT d.month_start, h.hospital_id, m.medicine_id,
           SUM(f.quantity_sold_packs) AS pharmacy_units_sold, SUM(f.net_sales_usd) AS pharmacy_net_sales_usd
    FROM dwh.fact_sales f
    JOIN dwh.dim_date d     ON d.date_key = f.sale_date_key
    JOIN dwh.dim_hospital h ON h.hospital_sk = f.hospital_sk
    JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
    WHERE f.hospital_sk <> -1
    GROUP BY d.month_start, h.hospital_id, m.medicine_id
)
SELECT hd.month_start, hd.year_quarter, hd.hospital_id, hd.hospital_name, hd.medicine_id, hd.generic_name,
       hd.disease_category, hd.forecast_packs, hd.consumed_packs, hd.unfulfilled_packs,
       COALESCE(s.pharmacy_units_sold, 0) AS pharmacy_units_sold,
       COALESCE(s.pharmacy_net_sales_usd, 0) AS pharmacy_net_sales_usd
FROM dwh.mv_hospital_demand_monthly hd
LEFT JOIN s ON s.month_start = hd.month_start AND s.hospital_id = hd.hospital_id AND s.medicine_id = hd.medicine_id
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_hsvd ON dwh.mv_hospital_sales_vs_demand (month_start, hospital_id, medicine_id);

-- @step mv_hospital_category_monthly
-- coarser aggregate (hospital x disease category x month) for the forecast and unfulfilled-demand widgets
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_hospital_category_monthly AS
SELECT d.month_start, d.year_quarter, h.hospital_id, h.hospital_name, m.disease_category,
       SUM(f.forecast_demand_packs)     AS forecast_packs,
       SUM(f.consumed_qty_packs)        AS consumed_packs,
       SUM(f.dispensed_qty_packs)       AS dispensed_packs,
       SUM(f.unfulfilled_demand_packs)  AS unfulfilled_packs,
       SUM(f.emergency_request_packs)   AS emergency_packs,
       SUM(f.stockout_days)             AS stockout_days,
       SUM(ABS(f.consumed_qty_packs - f.forecast_demand_packs)) AS abs_forecast_error
FROM dwh.fact_hospital_demand f
JOIN dwh.dim_date d     ON d.date_key = f.month_date_key
JOIN dwh.dim_hospital h ON h.hospital_sk = f.hospital_sk
JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
GROUP BY d.month_start, d.year_quarter, h.hospital_id, h.hospital_name, m.disease_category
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_hcm ON dwh.mv_hospital_category_monthly (month_start, hospital_id, disease_category);
