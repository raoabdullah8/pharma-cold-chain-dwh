-- AI widget 1: weekly supply vs demand from the pre-joined 360 weekly view
SELECT week_start, SUM(inbound_packs) AS inbound, SUM(demand_packs) AS demand
FROM dwh.mv_ai_weekly_flow GROUP BY 1 ORDER BY 1;
