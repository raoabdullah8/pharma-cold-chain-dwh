-- AI widget 2: stock position with demand, inbound and cover from the integrated position view
SELECT warehouse_name, medicine_id, on_hand, stock_value_usd, sales_28d, inbound_28d, ROUND(days_of_cover, 0) AS days_of_cover
FROM dwh.mv_ai_position_latest ORDER BY days_of_cover NULLS LAST;
