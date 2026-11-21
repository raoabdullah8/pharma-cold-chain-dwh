-- Widget W6 (stacked bar) - served from the pre-joined demand view
SELECT disease_category, hospital_name,
       SUM(unfulfilled_packs) AS unfulfilled_packs,
       SUM(stockout_days)     AS stockout_days,
       SUM(emergency_packs)   AS emergency_packs,
       ROUND(100.0 * SUM(dispensed_packs) / NULLIF(SUM(dispensed_packs + unfulfilled_packs), 0), 2) AS fill_rate_pct
FROM dwh.mv_hospital_category_monthly
GROUP BY disease_category, hospital_name
ORDER BY unfulfilled_packs DESC;
