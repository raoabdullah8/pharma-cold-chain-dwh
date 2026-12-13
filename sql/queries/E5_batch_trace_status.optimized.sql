-- EET widget 5: batches by end-to-end trace status
SELECT trace_status, cold_chain_flag, COUNT(DISTINCT production_batch_id) AS batches, SUM(shipped_qty) AS packs
FROM dwh.mv_eet_batch_traceability GROUP BY 1, 2 ORDER BY 1, 2;
