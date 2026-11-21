-- Widget W6 (stacked bar): unfulfilled demand and stockout days by disease category and hospital
SELECT m.disease_category, h.hospital_name,
       SUM(f.unfulfilled_demand_packs) AS unfulfilled_packs,
       SUM(f.stockout_days)            AS stockout_days,
       SUM(f.emergency_request_packs)  AS emergency_packs,
       ROUND(100.0 * SUM(f.dispensed_qty_packs) / NULLIF(SUM(f.dispensed_qty_packs + f.unfulfilled_demand_packs), 0), 2) AS fill_rate_pct
FROM dwh.fact_hospital_demand f
JOIN dwh.dim_hospital h ON h.hospital_sk = f.hospital_sk
JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
GROUP BY m.disease_category, h.hospital_name
ORDER BY unfulfilled_packs DESC;
