-- IER widget 4 (base)
WITH d AS (
    SELECT f.snapshot_date_key, f.warehouse_sk, m.medicine_id, SUM(f.closing_qty) AS on_hand, SUM(f.shipped_qty) AS shipped
    FROM dwh.fact_inventory_snapshot f JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk GROUP BY 1, 2, 3
), w AS (
    SELECT d.*, AVG(shipped) OVER (PARTITION BY warehouse_sk, medicine_id ORDER BY snapshot_date_key
                                   ROWS BETWEEN 27 PRECEDING AND CURRENT ROW) AS ad FROM d
)
SELECT wh.warehouse_name, cm.generic_name, w.on_hand, ROUND(w.ad, 2) AS avg_daily_demand_28d,
       ROUND(w.on_hand / NULLIF(w.ad, 0), 1) AS days_of_cover, cm.safety_stock_days,
       ROUND(100 * GREATEST(0, LEAST(1, 1 - (w.on_hand / NULLIF(w.ad, 0))
             / NULLIF(cm.safety_stock_days + cm.manufacturing_lead_time_days, 0))), 1) AS stockout_risk_pct
FROM w JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = w.warehouse_sk
JOIN dwh.dim_medicine cm ON cm.medicine_id = w.medicine_id AND cm.is_current
WHERE w.snapshot_date_key = (SELECT MAX(snapshot_date_key) FROM dwh.fact_inventory_snapshot)
ORDER BY 7 DESC NULLS LAST, 5 LIMIT 15;
