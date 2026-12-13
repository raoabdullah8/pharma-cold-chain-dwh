-- IER widget 1 (base): same answer computed from the snapshot fact with a window function
WITH d AS (
    SELECT f.snapshot_date_key, f.warehouse_sk, m.medicine_id, SUM(f.closing_qty) AS on_hand, SUM(f.shipped_qty) AS shipped
    FROM dwh.fact_inventory_snapshot f JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk
    GROUP BY 1, 2, 3
), w AS (
    SELECT d.*, AVG(shipped) OVER (PARTITION BY warehouse_sk, medicine_id ORDER BY snapshot_date_key
                                   ROWS BETWEEN 27 PRECEDING AND CURRENT ROW) AS ad
    FROM d
), x AS (
    SELECT wh.warehouse_name, w.on_hand, w.on_hand / NULLIF(w.ad, 0) AS cover, cm.safety_stock_days AS ss,
           cm.manufacturing_lead_time_days AS lt
    FROM w JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = w.warehouse_sk
    JOIN dwh.dim_medicine cm ON cm.medicine_id = w.medicine_id AND cm.is_current
    WHERE w.snapshot_date_key = (SELECT MAX(snapshot_date_key) FROM dwh.fact_inventory_snapshot)
)
SELECT warehouse_name,
       CASE WHEN on_hand = 0 THEN 'Stockout' WHEN cover IS NULL THEN 'Overstock'
            WHEN cover < 0.5 * ss THEN 'Critical' WHEN cover < ss THEN 'Below safety stock'
            WHEN cover > 4 * ss THEN 'Overstock' ELSE 'Healthy' END AS stock_status,
       COUNT(*) AS medicines,
       ROUND(AVG(100 * GREATEST(0, LEAST(1, 1 - cover / NULLIF(ss + lt, 0)))), 1) AS avg_stockout_risk_pct
FROM x GROUP BY 1, 2 ORDER BY 1, 2;
