-- Widget W5 (heatmap) - served from the pre-joined demand view
SELECT hospital_name, year_quarter,
       SUM(forecast_packs) AS forecast_packs,
       SUM(consumed_packs) AS consumed_packs,
       ROUND(1.0 * SUM(consumed_packs) / NULLIF(SUM(forecast_packs), 0), 3) AS actual_to_forecast_ratio,
       ROUND(100.0 * SUM(abs_forecast_error) / NULLIF(SUM(consumed_packs), 0), 2) AS wape_pct
FROM dwh.mv_hospital_category_monthly
GROUP BY hospital_name, year_quarter
ORDER BY hospital_name, year_quarter;
