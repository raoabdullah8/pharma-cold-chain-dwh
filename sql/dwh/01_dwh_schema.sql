-- =====================================================================================
-- SDI (Sales & Demand Intelligence) data mart - gold layer, Kimball star schema.
--
-- Two fact tables share conformed dimensions (dim_date, dim_medicine, dim_hospital), which is
-- the first piece of the final fact constellation:
--   fact_sales            transaction grain   : 1 row = 1 pharmacy / e-commerce sale
--   fact_hospital_demand  periodic snapshot   : 1 row = 1 hospital x medicine x month
--
-- DWH techniques used
--   * Surrogate keys on every dimension, unknown member (-1) for late / missing references
--   * SCD Type 2 : dim_medicine (price, cost, status, shelf-life changes keep history)
--   * SCD Type 1 : dim_pharmacy, dim_hospital, dim_warehouse (overwrite)
--   * Role-playing dimension : dim_date used as sale date, pharmacy delivery date, batch expiry
--     date and demand month
--   * Junk dimensions : dim_sales_profile (8 low-cardinality flags/codes), dim_demand_status
--   * Degenerate dimensions on fact_sales : transaction, prescription, delivery, lot, batch IDs
--   * Range partitioning of fact_sales by year, B-tree + BRIN indexes, materialized views
-- SQL is kept to portable ANSI constructs so the same model can be moved to DuckDB.
-- =====================================================================================
CREATE SCHEMA IF NOT EXISTS dwh;

-- ---------------------------------------------------------------- dim_date (role-playing)
CREATE TABLE IF NOT EXISTS dwh.dim_date (
    date_key        INT PRIMARY KEY,           -- yyyymmdd, -1 = unknown
    full_date       DATE,
    day_of_month    SMALLINT,
    day_name        TEXT,
    day_of_week     SMALLINT,                  -- 1 = Monday
    week_of_year    SMALLINT,
    month_num       SMALLINT,
    month_name      TEXT,
    quarter_num     SMALLINT,
    year_num        SMALLINT,
    year_month      TEXT,                      -- 2026-01
    year_quarter    TEXT,                      -- 2026-Q1
    month_start     DATE,
    is_weekend      BOOLEAN,
    is_month_end    BOOLEAN
);

-- ---------------------------------------------------------------- dim_medicine (SCD Type 2)
CREATE TABLE IF NOT EXISTS dwh.dim_medicine (
    medicine_sk              SERIAL PRIMARY KEY,
    medicine_id              TEXT NOT NULL,     -- natural / business key
    internal_sku             TEXT,
    gtin14                   TEXT,
    generic_name             TEXT,
    brand_name               TEXT,
    disease_category         TEXT,
    icd10_category           TEXT,
    atc_code                 TEXT,
    therapeutic_class        TEXT,
    dosage_form              TEXT,
    strength                 TEXT,
    route_of_administration  TEXT,
    pack_size                INT,
    prescription_class       TEXT,
    controlled_medicine_flag TEXT,
    cold_chain_flag          TEXT,
    storage_min_temp_c       INT,
    storage_max_temp_c       INT,
    shelf_life_months        INT,
    primary_supplier_id      TEXT,
    primary_plant_id         TEXT,
    unit_manufacturing_cost_usd NUMERIC(12,4),
    wholesale_price_usd      NUMERIC(12,4),
    retail_price_usd         NUMERIC(12,4),
    product_status           TEXT,
    -- SCD2 housekeeping
    effective_from           DATE NOT NULL,
    effective_to             DATE NOT NULL DEFAULT DATE '9999-12-31',
    is_current               BOOLEAN NOT NULL DEFAULT TRUE,
    version_no               INT NOT NULL DEFAULT 1,
    row_hash                 TEXT NOT NULL,
    source_batch_id          TEXT,
    UNIQUE (medicine_id, effective_from)
);
CREATE INDEX IF NOT EXISTS ix_dim_medicine_nk ON dwh.dim_medicine (medicine_id, effective_from, effective_to);

-- ---------------------------------------------------------------- dim_pharmacy (SCD Type 1)
CREATE TABLE IF NOT EXISTS dwh.dim_pharmacy (
    pharmacy_sk      SERIAL PRIMARY KEY,
    pharmacy_id      TEXT NOT NULL UNIQUE,
    pharmacy_gln     TEXT,
    pharmacy_name    TEXT,
    pharmacy_type    TEXT,                     -- Chain / Independent / Hospital Pharmacy
    hospital_id      TEXT,                     -- set for hospital pharmacies
    city             TEXT,
    state            TEXT,
    country_code     TEXT,
    updated_batch_id TEXT
);

-- ---------------------------------------------------------------- dim_hospital (SCD Type 1)
CREATE TABLE IF NOT EXISTS dwh.dim_hospital (
    hospital_sk            SERIAL PRIMARY KEY,
    hospital_id            TEXT NOT NULL UNIQUE,
    hospital_gln           TEXT,
    hospital_name          TEXT,
    hospital_type          TEXT,
    hospital_pharmacy_id   TEXT,
    city                   TEXT,
    state                  TEXT,
    licensed_beds          INT,
    icu_beds               INT,
    bed_size_band          TEXT,               -- derived: <400 / 400-699 / 700+
    avg_occupancy_rate_pct INT,
    trauma_level           TEXT,
    catchment_population   BIGINT,
    updated_batch_id       TEXT
);

-- ---------------------------------------------------------------- dim_warehouse (SCD Type 1)
CREATE TABLE IF NOT EXISTS dwh.dim_warehouse (
    warehouse_sk     SERIAL PRIMARY KEY,
    warehouse_id     TEXT NOT NULL UNIQUE,
    warehouse_gln    TEXT,
    warehouse_name   TEXT,
    city             TEXT,
    state            TEXT,
    total_capacity_packs BIGINT
);

-- ---------------------------------------------------------------- dim_channel
CREATE TABLE IF NOT EXISTS dwh.dim_channel (
    channel_key      SERIAL PRIMARY KEY,
    sales_channel    TEXT NOT NULL,            -- source value: Physical Pharmacy / Ecommerce
    pharmacy_type    TEXT NOT NULL,
    business_channel TEXT NOT NULL,            -- Retail / Hospital / E-commerce (analysis level)
    UNIQUE (sales_channel, pharmacy_type)
);

-- ---------------------------------------------------------------- junk dimensions
CREATE TABLE IF NOT EXISTS dwh.dim_sales_profile (
    profile_key                SERIAL PRIMARY KEY,
    customer_segment           TEXT,
    payer_type                 TEXT,
    payment_method             TEXT,
    prescription_required_flag TEXT,
    promotion_code             TEXT,            -- 'NONE' when no promotion
    ecommerce_delivery_status  TEXT,
    return_flag                TEXT,
    sale_status                TEXT,
    UNIQUE (customer_segment, payer_type, payment_method, prescription_required_flag,
            promotion_code, ecommerce_delivery_status, return_flag, sale_status)
);

CREATE TABLE IF NOT EXISTS dwh.dim_demand_status (
    demand_status_key          SERIAL PRIMARY KEY,
    medication_request_status  TEXT,
    formulary_status           TEXT,
    UNIQUE (medication_request_status, formulary_status)
);

-- ---------------------------------------------------------------- fact_sales (transaction grain)
CREATE TABLE IF NOT EXISTS dwh.fact_sales (
    sales_transaction_id   TEXT NOT NULL,      -- degenerate dimension
    sale_date_key          INT NOT NULL,       -- role: sale date
    delivery_date_key      INT NOT NULL,       -- role: pharmacy replenishment delivery date
    expiry_date_key        INT NOT NULL,       -- role: batch expiry date
    medicine_sk            INT NOT NULL,       -- version valid on the sale date (SCD2 lookup)
    pharmacy_sk            INT NOT NULL,
    hospital_sk            INT NOT NULL,       -- -1 for non-hospital pharmacies
    channel_key            INT NOT NULL,
    profile_key            INT NOT NULL,
    warehouse_sk           INT NOT NULL,       -- source warehouse of the lot
    pharmacy_delivery_id   TEXT,               -- degenerate
    warehouse_lot_id       TEXT,               -- degenerate (traceability)
    production_batch_id    TEXT,               -- degenerate (traceability)
    prescription_id        TEXT,               -- degenerate
    sales_timestamp_utc    TIMESTAMPTZ,
    quantity_sold_packs    INT,
    returned_quantity_packs INT,
    unit_retail_price_usd  NUMERIC(12,4),
    gross_sales_usd        NUMERIC(14,4),
    discount_usd           NUMERIC(14,4),
    net_sales_usd          NUMERIC(14,4),
    sales_tax_usd          NUMERIC(14,4),
    cogs_usd               NUMERIC(14,4),
    gross_margin_usd       NUMERIC(14,4),
    days_to_expiry_at_sale INT,
    source_batch_id        TEXT NOT NULL,
    loaded_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sales_transaction_id, sale_date_key)
) PARTITION BY RANGE (sale_date_key);

CREATE TABLE IF NOT EXISTS dwh.fact_sales_2023 PARTITION OF dwh.fact_sales FOR VALUES FROM (20230101) TO (20240101);
CREATE TABLE IF NOT EXISTS dwh.fact_sales_2024 PARTITION OF dwh.fact_sales FOR VALUES FROM (20240101) TO (20250101);
CREATE TABLE IF NOT EXISTS dwh.fact_sales_2025 PARTITION OF dwh.fact_sales FOR VALUES FROM (20250101) TO (20260101);
CREATE TABLE IF NOT EXISTS dwh.fact_sales_2026 PARTITION OF dwh.fact_sales FOR VALUES FROM (20260101) TO (20270101);
CREATE TABLE IF NOT EXISTS dwh.fact_sales_2027 PARTITION OF dwh.fact_sales FOR VALUES FROM (20270101) TO (20280101);
CREATE TABLE IF NOT EXISTS dwh.fact_sales_default PARTITION OF dwh.fact_sales DEFAULT;

CREATE INDEX IF NOT EXISTS ix_fs_medicine ON dwh.fact_sales (medicine_sk);
CREATE INDEX IF NOT EXISTS ix_fs_pharmacy ON dwh.fact_sales (pharmacy_sk);
CREATE INDEX IF NOT EXISTS ix_fs_channel  ON dwh.fact_sales (channel_key, sale_date_key);
CREATE INDEX IF NOT EXISTS ix_fs_hospital ON dwh.fact_sales (hospital_sk) WHERE hospital_sk <> -1;
CREATE INDEX IF NOT EXISTS ix_fs_date_brin ON dwh.fact_sales USING BRIN (sale_date_key);

-- ---------------------------------------------------------------- fact_hospital_demand (monthly periodic snapshot)
CREATE TABLE IF NOT EXISTS dwh.fact_hospital_demand (
    hospital_demand_record_id TEXT PRIMARY KEY,  -- degenerate
    month_date_key           INT NOT NULL,       -- role: demand month (first day)
    hospital_sk              INT NOT NULL,
    medicine_sk              INT NOT NULL,
    demand_status_key        INT NOT NULL,
    estimated_disease_cases  INT,
    disease_related_admissions INT,
    outpatient_encounters    INT,
    forecast_demand_packs    INT,
    requested_qty_packs      INT,
    approved_qty_packs       INT,
    received_qty_packs       INT,
    emergency_request_packs  INT,
    opening_stock_packs      INT,
    dispensed_qty_packs      INT,
    consumed_qty_packs       INT,
    wastage_qty_packs        INT,
    closing_stock_packs      INT,                -- semi-additive (do not sum across months)
    unfulfilled_demand_packs INT,
    stockout_days            INT,
    service_level_pct        NUMERIC(7,2),       -- non-additive
    average_lead_time_days   INT,
    demand_trend_index       NUMERIC(7,3),
    source_batch_id          TEXT NOT NULL,
    loaded_at                TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (month_date_key, hospital_sk, medicine_sk)
);
CREATE INDEX IF NOT EXISTS ix_fhd_month ON dwh.fact_hospital_demand (month_date_key);
CREATE INDEX IF NOT EXISTS ix_fhd_med ON dwh.fact_hospital_demand (medicine_sk);

-- ---------------------------------------------------------------- unknown members
INSERT INTO dwh.dim_date (date_key, full_date, day_name, month_name, year_month, year_quarter)
VALUES (-1, NULL, 'Unknown', 'Unknown', 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO dwh.dim_pharmacy (pharmacy_sk, pharmacy_id, pharmacy_name, pharmacy_type)
VALUES (-1, 'UNKNOWN', 'Unknown', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO dwh.dim_hospital (hospital_sk, hospital_id, hospital_name, hospital_type)
VALUES (-1, 'NONE', 'Not a hospital sale', 'N/A') ON CONFLICT DO NOTHING;
INSERT INTO dwh.dim_warehouse (warehouse_sk, warehouse_id, warehouse_name)
VALUES (-1, 'UNKNOWN', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO dwh.dim_medicine (medicine_sk, medicine_id, generic_name, effective_from, row_hash)
VALUES (-1, 'UNKNOWN', 'Unknown', DATE '1900-01-01', 'unknown') ON CONFLICT DO NOTHING;
