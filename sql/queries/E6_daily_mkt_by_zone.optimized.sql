-- EET widget 6: daily Mean Kinetic Temperature per cold-chain zone, last 90 days
SELECT reading_date, location, mkt_c FROM dwh.mv_eet_zone_exposure_daily
WHERE location_type = 'Warehouse zone' AND storage_condition = '2-8 C'
  AND reading_date > (SELECT MAX(reading_date) FROM dwh.mv_eet_zone_exposure_daily) - 90
ORDER BY 1, 2;
