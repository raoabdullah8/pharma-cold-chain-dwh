-- EET widget 1: excursion minutes per warehouse zone x day, last 30 days (heatmap)
SELECT location, reading_date, SUM(excursion_minutes) AS excursion_minutes, MAX(max_temp_c) AS max_temp_c
FROM dwh.mv_eet_zone_exposure_daily
WHERE location_type = 'Warehouse zone'
  AND reading_date > (SELECT MAX(reading_date) FROM dwh.mv_eet_zone_exposure_daily) - 30
GROUP BY 1, 2 ORDER BY 1, 2;
