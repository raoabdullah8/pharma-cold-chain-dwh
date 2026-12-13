-- =====================================================================================
-- IER (Inventory, Expiry & Replenishment) data mart - gold layer, Kimball star schema.
--
-- Goal: eliminate warehouse stockouts, overstocking and expiry waste.
-- Sources: 02_manufacturing_data, 03_manufacturer_delivery_data, 04_warehouse_data
--          (+ conformed dim_medicine, dim_warehouse, dim_date from the SDI mart).
--
-- Three fact tables share conformed dimensions with the SDI mart (second step of the final
-- fact constellation):
--   fact_inventory_snapshot   periodic snapshot  : 1 row = 1 warehouse lot x snapshot day
--                             RANGE-partitioned by snapshot_date_key, one partition per month
--                             (partitions are created by the load step for every month a batch brings)
--   fact_batch_production     accumulating-style : 1 row = 1 manufacturing order / production batch
--   fact_replenishment        transaction grain  : 1 row = 1 inbound shipment line (plant -> warehouse)
--
-- New dimensions
--   * dim_batch              SCD1 - production batch with expiry, release, quality and yield attributes
--   * dim_plant              SCD1 - manufacturing plant (origin of replenishment)
--   * dim_carrier            SCD1 - carrier (conformed with the Phase-3 traceability mart)
--   * dim_inventory_profile  junk - status + 5 low-cardinality WMS flags
-- Conformed / extended
--   * dim_medicine gets the replenishment policy attributes (safety stock days, review cycle, lead
--     time, minimum remaining shelf life) as Type-1 columns: they are policy settings, not history
--   * dim_date plays snapshot date, expiry date, order/release date and dispatch/promised/actual
--     delivery date (role-playing)
-- =====================================================================================

-- ---------------------------------------------------------------- conformed dim_medicine: policy columns (SCD1)
ALTER TABLE dwh.dim_medicine ADD COLUMN IF NOT EXISTS safety_stock_days INT;
ALTER TABLE dwh.dim_medicine ADD COLUMN IF NOT EXISTS reorder_review_cycle_days INT;
ALTER TABLE dwh.dim_medicine ADD COLUMN IF NOT EXISTS manufacturing_lead_time_days INT;
ALTER TABLE dwh.dim_medicine ADD COLUMN IF NOT EXISTS min_remaining_shelf_life_days INT;
ALTER TABLE dwh.dim_medicine ADD COLUMN IF NOT EXISTS standard_batch_size_packs INT;

-- ---------------------------------------------------------------- dim_batch (SCD Type 1)
CREATE TABLE IF NOT EXISTS dwh.dim_batch (
    batch_sk               SERIAL PRIMARY KEY,
    production_batch_id    TEXT NOT NULL UNIQUE,
    manufacturing_order_id TEXT,
    medicine_id            TEXT,
    plant_id               TEXT,
    manufacturing_priority TEXT,
    demand_signal_source   TEXT,
    order_date             DATE,
    actual_completion_date DATE,
    batch_release_date     DATE,
    expiry_date            DATE,
    shelf_life_days        INT,                -- expiry - release (or completion)
    batch_status           TEXT,
    quality_test_status    TEXT,
    yield_pct              NUMERIC(6,2),
    deviation_flag         TEXT,
    source                 TEXT,               -- MES (full record) or WMS (seen in warehouse only)
    updated_batch_id       TEXT
);

-- ---------------------------------------------------------------- dim_plant (SCD Type 1)
CREATE TABLE IF NOT EXISTS dwh.dim_plant (
    plant_sk     SERIAL PRIMARY KEY,
    plant_id     TEXT NOT NULL UNIQUE,
    plant_gln    TEXT,
    plant_name   TEXT,
    updated_batch_id TEXT
);

-- ---------------------------------------------------------------- dim_carrier (SCD Type 1)
CREATE TABLE IF NOT EXISTS dwh.dim_carrier (
    carrier_sk   SERIAL PRIMARY KEY,
    carrier_id   TEXT NOT NULL UNIQUE,
    carrier_name TEXT,
    updated_batch_id TEXT
);

-- ---------------------------------------------------------------- dim_inventory_profile (junk)
CREATE TABLE IF NOT EXISTS dwh.dim_inventory_profile (
    inventory_profile_key      SERIAL PRIMARY KEY,
    inventory_status           TEXT NOT NULL,
    storage_condition          TEXT NOT NULL,
    stockout_flag              TEXT NOT NULL,
    near_expiry_flag           TEXT NOT NULL,
    fefo_compliance_flag       TEXT NOT NULL,
    cycle_count_performed_flag TEXT NOT NULL,
    UNIQUE (inventory_status, storage_condition, stockout_flag, near_expiry_flag, fefo_compliance_flag,
            cycle_count_performed_flag)
);

-- unknown members (-1) so a late or missing reference never drops a fact row
INSERT INTO dwh.dim_batch (batch_sk, production_batch_id, source) VALUES (-1, 'UNKNOWN', 'n/a') ON CONFLICT DO NOTHING;
INSERT INTO dwh.dim_plant (plant_sk, plant_id, plant_name) VALUES (-1, 'UNKNOWN', 'Unknown') ON CONFLICT DO NOTHING;
INSERT INTO dwh.dim_carrier (carrier_sk, carrier_id, carrier_name) VALUES (-1, 'UNKNOWN', 'Unknown') ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------- fact_inventory_snapshot (periodic snapshot)
CREATE TABLE IF NOT EXISTS dwh.fact_inventory_snapshot (
    inventory_snapshot_id       TEXT NOT NULL,     -- degenerate
    snapshot_date_key           INT  NOT NULL,     -- partition key
    expiry_date_key             INT  NOT NULL,     -- role-playing dim_date
    medicine_sk                 INT  NOT NULL,
    warehouse_sk                INT  NOT NULL,
    batch_sk                    INT  NOT NULL,
    inventory_profile_key       INT  NOT NULL,
    warehouse_lot_id            TEXT,              -- degenerate
    storage_zone_id             TEXT,              -- degenerate
    opening_qty                 BIGINT,
    received_qty                BIGINT,
    quarantine_qty              BIGINT,
    available_qty               BIGINT,
    reserved_qty                BIGINT,
    picked_qty                  BIGINT,
    shipped_qty                 BIGINT,
    transfer_in_qty             BIGINT,
    transfer_out_qty            BIGINT,
    damaged_qty                 BIGINT,
    expired_qty                 BIGINT,
    adjustment_qty              BIGINT,
    closing_qty                 BIGINT,
    cycle_count_variance_packs  BIGINT,
    dock_to_stock_hours         NUMERIC(8,2),
    picking_accuracy_pct        NUMERIC(6,2),
    allocated_bin_capacity      BIGINT,
    -- derived (dynamic inventory metrics computed in the load step)
    days_remaining_shelf_life   INT,               -- expiry date - snapshot date
    pct_shelf_life_remaining    NUMERIC(6,2),      -- vs the medicine's total shelf life
    below_min_shelf_life        SMALLINT,          -- 1 = under the medicine's minimum remaining shelf life
    expiry_bucket               TEXT,              -- Expired / 0-30 / 31-60 / 61-90 / 91-180 / 180+
    unit_cost_usd               NUMERIC(12,4),     -- point-in-time (SCD2) manufacturing cost
    stock_value_usd             NUMERIC(16,2),     -- closing qty x unit cost
    fefo_pick_flag              SMALLINT,          -- 1 = lot had picks today
    fefo_pick_compliant         SMALLINT,          -- 1 = WMS audited the pick as FEFO-compliant (source flag)
    fefo_skip_lot               SMALLINT,          -- 1 = our own check: picked while an EARLIER-expiring sellable
                                                   --     lot of the same medicine sat untouched in the warehouse
    source_batch_id             TEXT,
    PRIMARY KEY (inventory_snapshot_id, snapshot_date_key)
) PARTITION BY RANGE (snapshot_date_key);

CREATE INDEX IF NOT EXISTS ix_fis_wh_med ON dwh.fact_inventory_snapshot (warehouse_sk, medicine_sk, snapshot_date_key);
-- supports the FEFO skip-lot check in the load step
CREATE INDEX IF NOT EXISTS ix_stg_wh_fefo ON staging.stg_warehouse_data (warehouse_id, medicine_id, snapshot_date);
CREATE INDEX IF NOT EXISTS ix_fis_expiry ON dwh.fact_inventory_snapshot (expiry_bucket) WHERE closing_qty > 0;

-- ---------------------------------------------------------------- fact_batch_production
CREATE TABLE IF NOT EXISTS dwh.fact_batch_production (
    manufacturing_order_id      TEXT PRIMARY KEY,  -- degenerate
    order_date_key              INT NOT NULL,
    release_date_key            INT NOT NULL,
    expiry_date_key             INT NOT NULL,
    medicine_sk                 INT NOT NULL,
    plant_sk                    INT NOT NULL,
    batch_sk                    INT NOT NULL,
    planned_qty                 BIGINT,
    actual_qty                  BIGINT,
    rejected_qty                BIGINT,
    released_qty                BIGINT,
    yield_pct                   NUMERIC(6,2),
    planned_lead_time_days      INT,               -- planned start -> planned completion
    actual_lead_time_days       INT,               -- order date -> batch release (time to replenish)
    delay_days                  INT,
    delay_reason                TEXT,
    downtime_hours              NUMERIC(8,2),
    total_cost_usd              NUMERIC(14,2),
    cost_per_released_pack_usd  NUMERIC(12,4),
    deviation_flag              SMALLINT,
    source_batch_id             TEXT
);
CREATE INDEX IF NOT EXISTS ix_fbp_order ON dwh.fact_batch_production (order_date_key);

-- ---------------------------------------------------------------- fact_replenishment (inbound shipments)
CREATE TABLE IF NOT EXISTS dwh.fact_replenishment (
    shipment_id                 TEXT NOT NULL,     -- degenerate
    shipment_line_number        INT  NOT NULL,
    dispatch_date_key           INT  NOT NULL,
    promised_date_key           INT  NOT NULL,
    delivery_date_key           INT  NOT NULL,
    medicine_sk                 INT  NOT NULL,
    plant_sk                    INT  NOT NULL,
    warehouse_sk                INT  NOT NULL,
    carrier_sk                  INT  NOT NULL,
    batch_sk                    INT  NOT NULL,
    transport_mode              TEXT,
    cold_chain_required         TEXT,
    shipped_qty                 BIGINT,
    received_qty                BIGINT,
    damaged_qty                 BIGINT,
    short_qty                   BIGINT,
    distance_miles              INT,
    transit_hours               INT,
    delivery_delay_days         INT,               -- actual - promised (0 when early / on time)
    order_to_receipt_days       INT,               -- manufacturing order date -> received at warehouse
    on_time_flag                SMALLINT,
    in_full_flag                SMALLINT,
    otif_flag                   SMALLINT,
    freight_cost_usd            NUMERIC(12,2),
    source_batch_id             TEXT,
    PRIMARY KEY (shipment_id, shipment_line_number)
);
CREATE INDEX IF NOT EXISTS ix_fr_delivery ON dwh.fact_replenishment (delivery_date_key);
