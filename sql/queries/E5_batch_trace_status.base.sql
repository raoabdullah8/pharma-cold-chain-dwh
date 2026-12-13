-- EET widget 5 (base): trace status computed from the facts
WITH zone_bad AS (
    SELECT DISTINCT d.storage_zone_id, f.event_date_key FROM dwh.fact_telemetry_reading f
    JOIN dwh.dim_device d ON d.device_sk = f.device_sk WHERE f.temp_excursion = 1 AND d.location_type = 'Warehouse zone'
), exposed AS (
    SELECT DISTINCT i.batch_sk, i.warehouse_sk FROM dwh.fact_inventory_snapshot i
    JOIN zone_bad z ON z.storage_zone_id = i.storage_zone_id AND z.event_date_key = i.snapshot_date_key
)
SELECT CASE WHEN t.cold_chain_status = 'Excursion' OR x.batch_sk IS NOT NULL THEN 'Review: excursion exposure'
            WHEN t.cold_chain_status = 'No telemetry' THEN 'Gap: no transit telemetry' ELSE 'Compliant' END AS trace_status,
       m.cold_chain_flag, COUNT(DISTINCT r.batch_sk) AS batches, SUM(r.shipped_qty) AS packs
FROM dwh.fact_replenishment r
JOIN dwh.dim_shipment s ON s.shipment_id = r.shipment_id
LEFT JOIN dwh.fact_shipment_traceability t ON t.shipment_sk = s.shipment_sk
LEFT JOIN dwh.dim_medicine m ON m.medicine_sk = r.medicine_sk
LEFT JOIN exposed x ON x.batch_sk = r.batch_sk AND x.warehouse_sk = r.warehouse_sk
GROUP BY 1, 2 ORDER BY 1, 2;
