-- EET widget 2: in-transit temperature exposure by carrier and transport mode
SELECT carrier_name, transport_mode, SUM(readings) AS readings, SUM(excursion_minutes) AS excursion_minutes,
       MIN(min_temp_c) AS min_temp_c, MAX(max_temp_c) AS max_temp_c, ROUND(AVG(mkt_c), 2) AS avg_daily_mkt_c
FROM dwh.mv_eet_zone_exposure_daily WHERE location_type = 'In transit'
GROUP BY 1, 2 ORDER BY 1, 2;
