-- IER widget 6 (base)
WITH d AS (
    SELECT f.snapshot_date_key, f.warehouse_sk, m.medicine_id, SUM(f.closing_qty) AS on_hand, SUM(f.shipped_qty) AS shipped,
           SUM(f.stock_value_usd) AS val
    FROM dwh.fact_inventory_snapshot f JOIN dwh.dim_medicine m ON m.medicine_sk = f.medicine_sk GROUP BY 1, 2, 3
), w AS (
    SELECT d.*, AVG(shipped) OVER (PARTITION BY warehouse_sk, medicine_id ORDER BY snapshot_date_key
                                   ROWS BETWEEN 27 PRECEDING AND CURRENT ROW) AS ad FROM d
)
SELECT wh.warehouse_name, COUNT(*) AS overstocked_medicines, SUM(w.val) AS overstock_value_usd,
       ROUND(100.0 * SUM(w.on_hand) / MAX(wh.total_capacity_packs), 1) AS overstock_pct_of_capacity
FROM w JOIN dwh.dim_warehouse wh ON wh.warehouse_sk = w.warehouse_sk
JOIN dwh.dim_medicine cm ON cm.medicine_id = w.medicine_id AND cm.is_current
WHERE w.snapshot_date_key = (SELECT MAX(snapshot_date_key) FROM dwh.fact_inventory_snapshot)
  AND w.on_hand > 0 AND (w.ad IS NULL OR w.ad = 0 OR w.on_hand / w.ad > 4 * cm.safety_stock_days)
GROUP BY 1 ORDER BY 3 DESC;
