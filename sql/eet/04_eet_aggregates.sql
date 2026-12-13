-- EET query layer: materialized views refreshed after every load and by the micro-batch DAG.
-- Each MV has a UNIQUE index so it can be refreshed CONCURRENTLY while Grafana is reading it.

-- @step mv_eet_zone_exposure_daily
-- device x day thermal exposure for warehouse zones AND in-transit loggers (the heatmaps read this)
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_eet_zone_exposure_daily AS
SELECT dd.full_date AS reading_date, d.device_id, d.location_type,
       COALESCE(wh.warehouse_name, 'In transit') AS warehouse_name,
       COALESCE(d.storage_zone_id, s.transport_mode || ' / ' || COALESCE(s.carrier_name, '?')) AS location,
       d.storage_condition, s.carrier_name, s.transport_mode,
       COUNT(*) AS readings, SUM(f.temp_excursion) AS excursion_readings,
       SUM(f.temp_excursion) * MAX(d.reading_interval_min) AS excursion_minutes,
       MIN(f.temperature_c) AS min_temp_c, MAX(f.temperature_c) AS max_temp_c, ROUND(AVG(f.temperature_c), 2) AS avg_temp_c,
       ROUND((10000.0 / -LN(AVG(EXP(-10000.0 / (f.temperature_c + 273.15)))) - 273.15)::numeric, 2) AS mkt_c,
       MAX(f.temp_deviation_c) AS max_deviation_c, ROUND(AVG(f.humidity_pct), 1) AS avg_humidity_pct,
       SUM(f.humidity_excursion) AS humidity_excursions, SUM(f.door_open) AS door_opens,
       SUM(f.late_arrival) AS late_readings, ROUND(AVG(f.latency_s), 0) AS avg_latency_s,
       SUM(f.device_breach_flag) AS device_flagged
FROM dwh.fact_telemetry_reading f
JOIN dwh.dim_date dd ON dd.date_key = f.event_date_key
JOIN dwh.dim_device d ON d.device_sk = f.device_sk
LEFT JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = f.warehouse_sk
LEFT JOIN dwh.dim_shipment s ON s.shipment_sk = f.shipment_sk AND f.shipment_sk <> -1
GROUP BY dd.full_date, d.device_id, d.location_type, wh.warehouse_name, d.storage_zone_id, s.transport_mode,
         s.carrier_name, d.storage_condition
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_eet_zed ON dwh.mv_eet_zone_exposure_daily (reading_date, device_id);
CREATE INDEX IF NOT EXISTS ix_mv_eet_zed_loc ON dwh.mv_eet_zone_exposure_daily (location_type, reading_date);

-- @step mv_eet_carrier_monthly
-- carrier OTIF and freight-cost efficiency per delivery month, carrier and transport mode
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_eet_carrier_monthly AS
SELECT dd.month_start, c.carrier_id, c.carrier_name, s.transport_mode, s.cold_chain_required,
       COUNT(*) AS shipments, SUM(t.lines) AS lines, SUM(t.shipped_qty) AS shipped_packs,
       SUM(t.received_qty) AS received_packs, SUM(t.damaged_qty) AS damaged_packs, SUM(t.short_qty) AS short_packs,
       SUM(t.on_time_flag) AS on_time, SUM(t.in_full_flag) AS in_full, SUM(t.otif_flag) AS otif,
       SUM(t.freight_cost_usd) AS freight_cost_usd, SUM(t.shipment_value_usd) AS shipment_value_usd,
       SUM(t.transit_hours) AS transit_hours, SUM(s.distance_miles) AS distance_miles,
       SUM(t.delivery_delay_days) AS delay_days,
       COUNT(*) FILTER (WHERE t.cold_chain_status <> 'No telemetry') AS shipments_with_telemetry,
       COUNT(*) FILTER (WHERE t.cold_chain_status = 'Excursion') AS shipments_with_excursion
FROM dwh.fact_shipment_traceability t
JOIN dwh.dim_date dd ON dd.date_key = t.delivery_date_key
JOIN dwh.dim_carrier c ON c.carrier_sk = t.carrier_sk
JOIN dwh.dim_shipment s ON s.shipment_sk = t.shipment_sk
GROUP BY dd.month_start, c.carrier_id, c.carrier_name, s.transport_mode, s.cold_chain_required
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_eet_cm ON dwh.mv_eet_carrier_monthly (month_start, carrier_id, transport_mode, cold_chain_required);

-- @step mv_eet_batch_traceability
-- end-to-end trace of every production batch: plant release -> shipment (carrier, transit exposure) ->
-- receiving warehouse -> storage zones it sat in and the excursions those zones had while it was there
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_eet_batch_traceability AS
WITH zone_days AS (       -- warehouse zone x day exposure (only zones with a logger are monitored)
    SELECT d.storage_zone_id, f.event_date_key, SUM(f.temp_excursion) AS exc_readings,
           SUM(f.temp_excursion) * MAX(d.reading_interval_min) AS exc_minutes, MAX(f.temperature_c) AS max_t
    FROM dwh.fact_telemetry_reading f JOIN dwh.dim_device d ON d.device_sk = f.device_sk
    WHERE d.location_type = 'Warehouse zone'
    GROUP BY d.storage_zone_id, f.event_date_key
), storage AS (           -- where each batch was stored, per day, and what its zone went through
    SELECT b.production_batch_id, i.warehouse_sk, COUNT(DISTINCT i.snapshot_date_key) AS days_in_storage,
           COUNT(DISTINCT i.storage_zone_id) AS zones_used,
           COUNT(DISTINCT i.snapshot_date_key) FILTER (WHERE z.storage_zone_id IS NOT NULL) AS monitored_days,
           COALESCE(SUM(z.exc_minutes), 0) AS storage_excursion_minutes,
           COUNT(DISTINCT i.snapshot_date_key) FILTER (WHERE z.exc_readings > 0) AS days_in_excursion_zone,
           MAX(z.max_t) AS storage_max_temp_c, SUM(i.closing_qty) FILTER (WHERE i.snapshot_date_key =
               (SELECT MAX(snapshot_date_key) FROM dwh.fact_inventory_snapshot)) AS on_hand_latest
    FROM dwh.fact_inventory_snapshot i
    JOIN dwh.dim_batch b ON b.batch_sk = i.batch_sk
    LEFT JOIN zone_days z ON z.storage_zone_id = i.storage_zone_id AND z.event_date_key = i.snapshot_date_key
    GROUP BY b.production_batch_id, i.warehouse_sk
)
SELECT b.production_batch_id, m.generic_name, m.cold_chain_flag, p.plant_name,
       b.batch_release_date, b.expiry_date, b.quality_test_status,
       ds.shipment_id, ds.sscc18, ds.transport_mode, c.carrier_name, wh.warehouse_name,
       dd1.full_date AS dispatch_date, dd2.full_date AS delivery_date,
       r.shipped_qty, r.received_qty, r.damaged_qty, t.otif_flag,
       t.cold_chain_status AS transit_status, t.transit_min_temp_c, t.transit_max_temp_c, t.transit_mkt_c,
       t.excursion_minutes AS transit_excursion_minutes,
       st.days_in_storage, st.zones_used, st.monitored_days, st.days_in_excursion_zone,
       st.storage_excursion_minutes, st.storage_max_temp_c, COALESCE(st.on_hand_latest, 0) AS on_hand_latest,
       CASE WHEN t.cold_chain_status = 'Excursion' OR st.days_in_excursion_zone > 0 THEN 'Review: excursion exposure'
            WHEN t.cold_chain_status = 'No telemetry' THEN 'Gap: no transit telemetry'
            ELSE 'Compliant' END AS trace_status
FROM dwh.fact_replenishment r
JOIN dwh.dim_batch b ON b.batch_sk = r.batch_sk
JOIN dwh.dim_shipment ds ON ds.shipment_id = r.shipment_id
LEFT JOIN dwh.fact_shipment_traceability t ON t.shipment_sk = ds.shipment_sk
LEFT JOIN dwh.dim_medicine m ON m.medicine_sk = r.medicine_sk
LEFT JOIN dwh.dim_plant p ON p.plant_sk = r.plant_sk
LEFT JOIN dwh.dim_carrier c ON c.carrier_sk = r.carrier_sk
LEFT JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = r.warehouse_sk
LEFT JOIN dwh.dim_date dd1 ON dd1.date_key = r.dispatch_date_key
LEFT JOIN dwh.dim_date dd2 ON dd2.date_key = r.delivery_date_key
LEFT JOIN storage st ON st.production_batch_id = b.production_batch_id AND st.warehouse_sk = r.warehouse_sk
WITH NO DATA;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_eet_bt ON dwh.mv_eet_batch_traceability (production_batch_id, shipment_id, warehouse_name);
