-- Widget W5 (heatmap): hospital forecast vs actual consumption ratio per quarter, plus forecast error
SELECT h.hospital_name, d.year_quarter,
       SUM(f.forecast_demand_packs) AS forecast_packs,
       SUM(f.consumed_qty_packs)    AS consumed_packs,
       ROUND(1.0 * SUM(f.consumed_qty_packs) / NULLIF(SUM(f.forecast_demand_packs), 0), 3) AS actual_to_forecast_ratio,
       ROUND(100.0 * SUM(ABS(f.consumed_qty_packs - f.forecast_demand_packs)) / NULLIF(SUM(f.consumed_qty_packs), 0), 2) AS wape_pct
FROM dwh.fact_hospital_demand f
JOIN dwh.dim_hospital h ON h.hospital_sk = f.hospital_sk
JOIN dwh.dim_date d     ON d.date_key = f.month_date_key
GROUP BY h.hospital_name, d.year_quarter
ORDER BY h.hospital_name, d.year_quarter;
