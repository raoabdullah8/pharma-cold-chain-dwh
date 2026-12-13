"""Prints the Milestone 3 report numbers from the live database (run inside the airflow container):
    docker compose exec airflow python /opt/project/docs/export_m3_metrics.py
"""
import json, sys
sys.path.insert(0, '/opt/project')
from src.pipeline.db import Database
db=Database(); Q=lambda s: db.query(s)
cuts={"R0_BASE":"2025-12-31","R1_2026Q1":"2026-03-31","R2_2026Q2":"2026-06-30"}
ev={}
for b,d in cuts.items():
    k=d.replace('-','')
    r={}
    r["stock_value"]=Q(f"select sum(stock_value_usd) from dwh.mv_ier_stock_position_daily where snapshot_date='{d}'")[0][0]
    for s in ["Stockout","Critical","Below safety stock","Healthy","Overstock"]:
        r["n_"+s]=Q(f"select count(*) from dwh.mv_ier_stock_position_daily where snapshot_date='{d}' and stock_status='{s}'")[0][0]
    r["lines"]=Q(f"select count(*) from dwh.mv_ier_stock_position_daily where snapshot_date='{d}'")[0][0]
    r["overstock_value"]=Q(f"select coalesce(sum(stock_value_usd),0) from dwh.mv_ier_stock_position_daily where snapshot_date='{d}' and stock_status='Overstock'")[0][0]
    r["avg_risk"]=Q(f"select round(avg(stockout_risk_pct),1) from dwh.mv_ier_stock_position_daily where snapshot_date='{d}'")[0][0]
    for bk in ["Expired","0-30 days","31-60 days","61-90 days"]:
        r["exp_"+bk]=Q(f"select coalesce(sum(value_at_risk_usd),0) from dwh.mv_ier_expiry_risk where snapshot_date='{d}' and expiry_bucket='{bk}'")[0][0]
    r["below_min_packs"]=Q(f"select coalesce(sum(below_min_shelf_life_packs),0) from dwh.mv_ier_expiry_risk where snapshot_date='{d}'")[0][0]
    r["fefo30"]=Q(f"select round(100.0*sum(compliant_lines)/sum(pick_lines),2) from dwh.mv_ier_fefo_daily where snapshot_date > date '{d}'-30 and snapshot_date<='{d}'")[0][0]
    r["skip30"]=Q(f"select sum(skip_lot_lines) from dwh.mv_ier_fefo_daily where snapshot_date > date '{d}'-30 and snapshot_date<='{d}'")[0][0]
    r["otif_cum"]=Q(f"select round(100.0*sum(otif_lines)/sum(shipment_lines),1) from dwh.mv_ier_replenishment_monthly where month_start<='{d}'")[0][0]
    r["otif_q"]=Q(f"select round(100.0*sum(otif_lines)/sum(shipment_lines),1) from dwh.mv_ier_replenishment_monthly where month_start> date '{d}' - interval '3 months' and month_start<='{d}'")[0][0]
    r["cycle_q"]=Q(f"select round(sum(total_order_to_receipt_days)::numeric/nullif(sum(lines_with_cycle),0),1) from dwh.mv_ier_replenishment_monthly where month_start> date '{d}' - interval '3 months' and month_start<='{d}'")[0][0]
    r["rows_snap"]=Q(f"select count(*) from dwh.fact_inventory_snapshot where snapshot_date_key<={k}")[0][0]
    r["rows_prod"]=Q(f"select count(*) from dwh.fact_batch_production where source_batch_id in ({','.join(repr(x) for x in list(cuts)[:list(cuts).index(b)+1])})")[0][0]
    r["rows_rep"]=Q(f"select count(*) from dwh.fact_replenishment where source_batch_id in ({','.join(repr(x) for x in list(cuts)[:list(cuts).index(b)+1])})")[0][0]
    r["partitions"]=Q(f"select count(*) from pg_inherits i join pg_class c on c.oid=i.inhrelid where inhparent='dwh.fact_inventory_snapshot'::regclass and c.relname <= 'fact_inventory_snapshot_{k[:6]}'")[0][0]
    ev[b]={k2:(float(v) if hasattr(v,'as_integer_ratio') or str(type(v)).find('Decimal')>0 else v) for k2,v in r.items()}
errs=Q("select batch_id, widget, variant, left(error_message,90), count(*) from ops.query_log where not success group by 1,2,3,4 order by 1,2")
loads=Q("select batch_id, sum(rows_read), sum(rows_loaded), sum(rows_rejected), round(sum(duration_s),1) from ops.batch_load_log group by 1 order by 1")
bench=Q("select batch_id, round(avg(duration_ms) filter (where variant='base' and widget like 'I%'),1), round(avg(duration_ms) filter (where variant='optimized' and widget like 'I%'),2), count(*) filter (where widget like 'I%'), count(*) filter (where not success and widget like 'I%') from ops.query_log group by 1 order by 1")
tl=Q("select batch_id, round(sum(duration_s)::numeric,2) from ops.transform_log where step like '%ier%' or step in ('ensure_snapshot_partitions','fact_inventory_snapshot','fact_batch_production','fact_replenishment','dim_plant_scd1','dim_carrier_scd1','dim_batch_scd1','dim_inventory_profile_junk','dim_medicine_policy_scd1') group by 1 order by 1")
print("M3JSON=" + json.dumps({"ev": ev, "errors": errs, "loads": loads, "bench": bench, "ier_transform_s": tl}, default=str))
