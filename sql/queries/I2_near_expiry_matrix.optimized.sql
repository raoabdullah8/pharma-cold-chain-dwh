-- IER widget 2: near-expiry risk matrix (warehouse x 30/60/90-day bucket, value at risk)
SELECT warehouse_name, expiry_bucket, SUM(qty_packs) AS packs, SUM(value_at_risk_usd) AS value_at_risk_usd
FROM dwh.mv_ier_expiry_risk
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM dwh.mv_ier_expiry_risk)
  AND expiry_bucket IN ('Expired', '0-30 days', '31-60 days', '61-90 days')
GROUP BY 1, 2 ORDER BY 1, 2;
