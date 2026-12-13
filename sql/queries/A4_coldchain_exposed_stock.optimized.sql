-- AI widget 4: exposed stock per week from the weekly 360 view
SELECT week_start, SUM(exposed_pack_days) AS exposed_pack_days FROM dwh.mv_ai_weekly_flow
GROUP BY 1 HAVING SUM(exposed_pack_days) > 0 ORDER BY 1;
