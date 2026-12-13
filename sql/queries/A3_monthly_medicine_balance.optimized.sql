-- AI widget 3: monthly balance per medicine from the integrated monthly view
SELECT month_start, medicine_id, inbound_packs AS inbound, sales_packs AS sales
FROM dwh.mv_ai_monthly_balance ORDER BY 1, 2;
