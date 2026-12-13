-- =====================================================================================
-- AI (All Integrated) layer - the Enterprise Fact Constellation (project plan, Phase 4 bonus).
--
-- The SDI, IER and EET marts share conformed dimensions (dim_date, dim_medicine, dim_warehouse,
-- dim_batch, dim_plant, dim_carrier). This layer drills across their facts on those dimensions to
-- answer the one question the project asks: "is the right stock, in the right condition, in the right
-- warehouse, at the right time - and if not, what do we do?"
--
--   fact_inventory_360_daily   consolidated (drill-across) fact, 1 row = day x warehouse x medicine:
--                              demand (fact_sales), supply (fact_replenishment), stock & expiry
--                              (fact_inventory_snapshot) and cold-chain exposure (fact_telemetry_reading
--                              joined to the zones the stock sat in)
--   mv_ai_position_latest      the decision layer: per warehouse x medicine on the latest day, stock
--                              status, days of cover, QA holds, near-expiry value, and a recommended
--                              action (reorder / rebalance from an overstocked warehouse / QA review /
--                              move near-expiry / pause replenishment) with a quantity
--   mv_ai_weekly_flow          supply vs demand vs stock per week (trend)
--   mv_ai_monthly_balance      plant production vs inbound vs pharmacy sales vs hospital forecast per month
-- Ops tables for the enterprise orchestration: ops.sla_status, ops.simulator_log
-- =====================================================================================

CREATE TABLE IF NOT EXISTS dwh.fact_inventory_360_daily (
    date_key               INT  NOT NULL,
    warehouse_sk           INT  NOT NULL,
    medicine_id            TEXT NOT NULL,    -- conformed natural key (dim_medicine is SCD2)
    demand_packs           BIGINT DEFAULT 0, -- packs sold from this warehouse's stock (SDI)
    net_sales_usd          NUMERIC(16,2) DEFAULT 0,
    returned_packs         BIGINT DEFAULT 0,
    inbound_packs          BIGINT DEFAULT 0, -- packs received from plants (IER replenishment)
    inbound_shipments      INT DEFAULT 0,
    on_hand_packs          BIGINT,           -- closing stock (IER snapshot); NULL = no snapshot that day
    stock_value_usd        NUMERIC(16,2),
    near_expiry_90_packs   BIGINT,
    near_expiry_90_value   NUMERIC(16,2),
    below_min_shelf_packs  BIGINT,
    exposed_packs          BIGINT,           -- stock that sat in a zone with a temperature excursion that day (EET)
    zone_excursion_minutes INT,
    source_batch_id        TEXT,
    PRIMARY KEY (date_key, warehouse_sk, medicine_id)
);
CREATE INDEX IF NOT EXISTS ix_fi360_wh_med ON dwh.fact_inventory_360_daily (warehouse_sk, medicine_id, date_key);

-- SLA monitoring of the master workflow
CREATE TABLE IF NOT EXISTS ops.sla_status (
    run_id        TEXT NOT NULL,
    batch_id      TEXT NOT NULL,
    component     TEXT NOT NULL,   -- ingestion / sdi_mart / ier_mart / eet_mart / ai_mart / end_to_end
    duration_s    NUMERIC(12,2),
    sla_s         NUMERIC(12,2),
    status        TEXT,            -- MET / BREACHED
    checked_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, component)
);

-- 24/7 real-time simulator: one row per producer thread per run
CREATE TABLE IF NOT EXISTS ops.simulator_log (
    sim_run_id     TEXT NOT NULL,
    batch_id       TEXT NOT NULL,
    stream         TEXT NOT NULL,  -- manufacturing / shipments / warehouse / sales / iot / hospital / master
    thread_name    TEXT,
    rows_emitted   BIGINT,
    chunks         INT,
    seconds        NUMERIC(10,2),
    rows_per_sec   NUMERIC(12,1),
    first_event    TEXT,
    last_event     TEXT,
    started_at     TIMESTAMPTZ,
    ended_at       TIMESTAMPTZ,
    PRIMARY KEY (sim_run_id, stream)
);
