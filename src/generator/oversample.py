"""Oversampling / synthetic data generator for the 7 Pharma Cold Chain source files.

Strategy (see report section 5):
  * Each refresh adds one calendar quarter of new business (R1 = 2026-Q1, R2 = 2026-Q2).
  * Volume per file = volume in the SAME quarter one year earlier x 6% growth, which keeps the
    seasonality of the source data (e.g. the December/January sales peak).
  * Rows are not random noise: every new record is cloned from a real 2025 "template" record,
    shifted one year forward, given new surrogate IDs, scaled, and then its derived columns are
    recomputed (revenue, margin, closing stock, breach flags, days-to-expiry ...).
  * Lineage is preserved end to end: new manufacturing batch -> its shipment lines -> the
    warehouse lots they create -> daily lot snapshots -> pharmacy deliveries and sales, and IoT
    readings for every new shipment and every warehouse storage zone.
  * Records that fall after the refresh window (e.g. a batch ordered in March but shipped in
    April) are kept in a pending state file and emitted by the next refresh.
  * 0.4% of rows are deliberately corrupted (null keys, negative prices, impossible dates,
    non-numeric measures, duplicate keys) so the ingestion validation layer has real work.
  * Master data changes prices for a few SKUs each refresh -> exercises SCD Type 2.

Usage:  python -m src.generator.oversample --refresh R1
"""
import argparse
import json
import re
from pathlib import Path

import numpy as np
import pandas as pd

from src.pipeline import config
from src.pipeline.schemas import SOURCES, columns

STATE_DIR = config.DATA_DIR / "generator_state"
FILES = list(SOURCES.keys())
ONE_YEAR = pd.DateOffset(years=1)


# ----------------------------------------------------------------------------- helpers
def read_src(path):
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])


def next_seq(series, pattern):
    """Highest numeric suffix found in IDs matching regex `pattern` (one capture group)."""
    nums = series.dropna().astype(str).str.extract(pattern)[0].dropna().astype(int)
    return int(nums.max()) if len(nums) else 0


def fmt_date(s):
    return pd.to_datetime(s).dt.strftime("%Y-%m-%d")


def fmt_ts(s):
    return pd.to_datetime(s, utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def shift_year(df, cols, years=1):
    for c in cols:
        if c not in df:
            continue
        if c.endswith("TimestampUTC"):
            df[c] = fmt_ts(pd.to_datetime(df[c], utc=True) + pd.DateOffset(years=years))
        else:
            df[c] = fmt_date(pd.to_datetime(df[c]) + pd.DateOffset(years=years))
    return df


class Oversampler:
    def __init__(self, refresh_key):
        self.key = refresh_key
        self.cfg = config.REFRESHES[refresh_key]
        self.label = self.cfg["label"]
        self.start = pd.Timestamp(self.cfg["start"])
        self.end = pd.Timestamp(self.cfg["end"])
        self.rng = np.random.default_rng(self.cfg["seed"])
        self.out_dir = config.OVERSAMPLED_DIR / self.label
        self.out_dir.mkdir(parents=True, exist_ok=True)
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        self.stats = {"refresh": self.label, "window": [self.cfg["start"], self.cfg["end"]], "files": {}}
        self._load_history()

    # ------------------------------------------------------------------ history
    def _load_history(self):
        """History = provided raw files + every earlier refresh already generated."""
        self.hist = {}
        earlier = [r["label"] for k, r in config.REFRESHES.items() if k < self.key]
        for f in FILES:
            parts = [read_src(config.RAW_DIR / f"{f}.csv")]
            for lbl in earlier:
                p = config.OVERSAMPLED_DIR / lbl / f"{f}__{lbl}.csv"
                if p.exists():
                    d = read_src(p)
                    parts.append(d)
            self.hist[f] = pd.concat(parts, ignore_index=True)
        self.raw = {f: read_src(config.RAW_DIR / f"{f}.csv") for f in FILES}
        state_file = STATE_DIR / "state.json"
        self.state = json.loads(state_file.read_text()) if state_file.exists() and self.key != "R1" else {}
        self.pending = {}
        for f in FILES:
            p = STATE_DIR / f"pending_{f}.csv"
            self.pending[f] = read_src(p) if p.exists() and self.key != "R1" else pd.DataFrame(columns=columns(f))

    def _counter(self, name, init):
        if name not in self.state:
            self.state[name] = init
        return self.state[name]

    def _take(self, name, n, init):
        start = self._counter(name, init) + 1
        self.state[name] = start + n - 1
        return np.arange(start, start + n)

    # ------------------------------------------------------------------ 01 master (SCD2 driver)
    def gen_master(self):
        m = self.hist["01_master_data"].drop_duplicates("MedicineID", keep="last").copy()
        n_change = 8 if self.key == "R1" else 5
        changed = self.rng.choice(m.index, size=n_change, replace=False)
        pct = 1.04 if self.key == "R1" else 1.03
        for col in ["WholesalePriceUSD", "RecommendedRetailPriceUSD"]:
            m.loc[changed, col] = (m.loc[changed, col].astype(float) * pct).round(2).astype(str)
        m.loc[changed, "UnitManufacturingCostUSD"] = (m.loc[changed, "UnitManufacturingCostUSD"].astype(float) * 1.02).round(2).astype(str)
        m.loc[changed, "EffectiveFromDate"] = self.cfg["start"]
        self.master = m
        self.stats["scd2_price_changes"] = sorted(m.loc[changed, "MedicineID"].tolist())
        return m

    # ------------------------------------------------------------------ 02 manufacturing
    def gen_manufacturing(self):
        h = self.raw["02_manufacturing_data"]
        od = pd.to_datetime(h["OrderDate"])
        tmpl_pool = h[(od >= self.start - ONE_YEAR) & (od <= self.end - ONE_YEAR)]
        n = int(round(len(tmpl_pool) * config.GROWTH_YOY))
        tmpl = tmpl_pool.sample(n=n, replace=n > len(tmpl_pool), random_state=self.cfg["seed"]).copy()
        tmpl = tmpl.sort_values("OrderDate").reset_index(drop=True)
        new = tmpl.copy()
        new["_template_batch"] = tmpl["ProductionBatchID"].values
        new["_scale"] = self.rng.uniform(0.92, 1.10, n).round(4)
        mo = self._take("mo_seq", n, next_seq(self.hist["02_manufacturing_data"]["ManufacturingOrderID"], r"MO-\d{4}-(\d+)"))
        bt = self._take("batch_seq", n, next_seq(self.hist["02_manufacturing_data"]["ProductionBatchID"], r"B\d{2}-PLT\d{2}-(\d+)"))
        new = shift_year(new, ["OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate",
                               "ActualCompletionDate", "QualitySampleDate", "BatchReleaseDate", "ExpiryDate",
                               "RecordCreatedTimestampUTC"])
        yr = pd.to_datetime(new["OrderDate"]).dt.year.astype(str)
        new["ManufacturingOrderID"] = [f"MO-{y}-{i:05d}" for y, i in zip(yr, mo)]
        new["ProductionBatchID"] = [f"B{y[2:]}-{p}-{i:06d}" for y, p, i in zip(yr, new["PlantID"], bt)]
        s = new["_scale"].astype(float)
        for c in ["PlannedQuantityPacks", "ActualQuantityPacks", "RejectedQuantityPacks", "ReleasedQuantityPacks"]:
            new[c] = (new[c].astype(float) * s).round().astype(int)
        for c in ["MaterialCostUSD", "OverheadCostUSD", "LaborCostUSD"]:
            new[c] = (new[c].astype(float) * s * self.rng.uniform(0.98, 1.04, n)).round(2)
        new["TotalManufacturingCostUSD"] = (new["MaterialCostUSD"] + new["OverheadCostUSD"] + new["LaborCostUSD"]).round(2)
        rel = new["ReleasedQuantityPacks"].astype(float)
        new["CostPerReleasedPackUSD"] = np.where(rel > 0, (new["TotalManufacturingCostUSD"] / rel.replace(0, np.nan)).round(4), np.nan)
        act = new["ActualQuantityPacks"].astype(float)
        new["YieldPct"] = np.where(new["BatchStatus"] == "Released", (rel / act * 100).round(1), 0.0)
        new["RunHours"] = (new["RunHours"].astype(float) * s).round(1)
        self.new_batches = new
        return new

    # ------------------------------------------------------------------ 03 deliveries
    def gen_delivery(self):
        d = self.raw["03_manufacturer_delivery_data"]
        nb = self.new_batches
        tmpl = d.merge(nb[["_template_batch", "ProductionBatchID", "ManufacturingOrderID", "_scale"]],
                       left_on="ProductionBatchID", right_on="_template_batch", suffixes=("_old", ""))
        tmpl = tmpl.sort_values(["DispatchDate", "ShipmentID", "ShipmentLineNumber"]).reset_index(drop=True)
        tmpl["_template_shipment"] = tmpl["ShipmentID"]
        # one new shipment per (template shipment, new batch-set); keep multi-line structure
        key = tmpl["ShipmentID"] + "|" + tmpl["DispatchDate"]
        uniq = key.drop_duplicates().tolist()
        ship_no = self._take("ship_seq", len(uniq), next_seq(self.hist["03_manufacturer_delivery_data"]["ShipmentID"], r"MFG-SHP-(\d+)"))
        smap = dict(zip(uniq, ship_no))
        sscc_base = self._counter("sscc_seq", next_seq(self.hist["03_manufacturer_delivery_data"]["SSCC18"], r"95060010008(\d{6})"))
        tmpl["_ship_no"] = key.map(smap)
        tmpl["ShipmentID"] = tmpl["_ship_no"].map(lambda i: f"MFG-SHP-{i:07d}")
        tmpl["ShipmentLineNumber"] = tmpl.groupby("ShipmentID").cumcount() + 1
        tmpl["SSCC18"] = tmpl["_ship_no"].map(lambda i: f"95060010008{(sscc_base + i) % 1_000_000:06d}")
        tmpl["SealNumber"] = tmpl["_ship_no"].map(lambda i: f"SEAL-{(800000 + i) % 10**8:08d}")
        self.state["sscc_seq"] = sscc_base
        tmpl = shift_year(tmpl, ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"])
        s = tmpl["_scale"].astype(float)
        for c in ["ShippedQuantityPacks", "ReceivedQuantityPacks"]:
            tmpl[c] = (tmpl[c].astype(float) * s).round().astype(int)
        tmpl["FreightCostUSD"] = (tmpl["FreightCostUSD"].astype(float) * (1 + (s - 1) * 0.5) * 1.03).round(2)
        tmpl["FreightCostPerPackUSD"] = (tmpl["FreightCostUSD"] / tmpl["ShippedQuantityPacks"]).round(4)
        self.new_delivery = tmpl
        return tmpl

    # ------------------------------------------------------------------ 04 warehouse snapshots
    def gen_warehouse(self):
        w = self.raw["04_warehouse_data"]
        qty_cols = [c for c in w.columns if c.endswith("QuantityPacks")]
        frames = []
        # (a) brand-new lots: clone the template lot that came from the template shipment line
        dl = self.new_delivery
        # match the template lot by (template shipment, medicine)
        tlines = w.drop_duplicates("WarehouseLotID")[["WarehouseLotID", "MedicineID", "InboundShipmentID"]]
        link = dl.merge(tlines, left_on=["_template_shipment", "MedicineID"], right_on=["InboundShipmentID", "MedicineID"], how="inner")
        link = link.drop_duplicates(["ShipmentID", "ShipmentLineNumber"])
        lot_no = self._take("lot_seq", len(link), next_seq(self.hist["04_warehouse_data"]["WarehouseLotID"], r"WHLOT-(\d+)"))
        link["_new_lot"] = [f"WHLOT-{i:07d}" for i in lot_no]
        exp_map = self.new_batches.set_index("ProductionBatchID")["ExpiryDate"]
        for _, r in link.iterrows():
            snaps = w[w["WarehouseLotID"] == r["WarehouseLotID"]].copy()
            snaps = shift_year(snaps, ["SnapshotDate", "BatchExpiryDate"])
            sc = float(r["_scale"])
            for c in qty_cols:
                snaps[c] = (snaps[c].astype(float) * sc).round().astype(int)
            snaps["AllocatedBinCapacityPacks"] = (snaps["AllocatedBinCapacityPacks"].astype(float) * max(sc, 1)).round().astype(int)
            snaps["WarehouseLotID"] = r["_new_lot"]
            snaps["InboundShipmentID"] = r["ShipmentID"]
            snaps["InboundShipmentLineNumber"] = r["ShipmentLineNumber"]
            snaps["ProductionBatchID"] = r["ProductionBatchID"]
            snaps["BatchExpiryDate"] = exp_map.get(r["ProductionBatchID"], snaps["BatchExpiryDate"].iloc[0])
            frames.append(snaps)
        # (b) lots still holding stock at the end of the history -> simulate their depletion
        frames.append(self._continue_open_lots(w if self.key == "R1" else None))
        new = pd.concat([f for f in frames if f is not None and len(f)], ignore_index=True)
        new = self._recompute_snapshot_flags(new)
        new = new.sort_values(["SnapshotDate", "WarehouseLotID"]).reset_index(drop=True)
        # cloned / simulated rows need their own surrogate snapshot IDs
        ids = self._take("inv_seq", len(new), next_seq(self.hist["04_warehouse_data"]["InventorySnapshotID"], r"INV-(\d+)"))
        new["InventorySnapshotID"] = [f"INV-{i:09d}" for i in ids]
        self.new_lots_link = link
        return new

    def _continue_open_lots(self, w):
        """Lots open on the last history day keep being picked until depleted (only for R1;
        from R2 onward their remaining snapshots are already in the pending state)."""
        if w is None:
            return None
        last_day = w["SnapshotDate"].max()
        hist = w.copy()
        hist["ShippedQuantityPacks"] = hist["ShippedQuantityPacks"].astype(int)
        open_lots = hist[(hist["SnapshotDate"] == last_day) & (hist["ClosingQuantityPacks"].astype(int) > 0)]
        recent = hist[pd.to_datetime(hist["SnapshotDate"]) > pd.Timestamp(last_day) - pd.Timedelta(days=21)]
        rate = recent.groupby("WarehouseLotID")["ShippedQuantityPacks"].mean()
        rows = []
        horizon = pd.Timestamp("2026-12-31")
        for _, r in open_lots.iterrows():
            qty = int(r["ClosingQuantityPacks"])
            mu = max(float(rate.get(r["WarehouseLotID"], 60)), 15.0)
            day = pd.Timestamp(last_day) + pd.Timedelta(days=1)
            while qty > 0 and day <= horizon:
                ship = int(min(qty, max(1, round(self.rng.normal(mu, mu * 0.35)))))
                rec = r.copy()
                rec["SnapshotDate"] = day.strftime("%Y-%m-%d")
                rec["OpeningQuantityPacks"] = qty
                for c in ["ReceivedQuantityPacks", "PutawayQuantityPacks", "QuarantineQuantityPacks",
                          "TransferInQuantityPacks", "TransferOutQuantityPacks", "DamagedQuantityPacks",
                          "ExpiredQuantityPacks", "AdjustmentQuantityPacks", "CycleCountVariancePacks"]:
                    rec[c] = 0
                rec["ShippedQuantityPacks"] = ship
                rec["PickedQuantityPacks"] = max(0, ship - int(self.rng.integers(0, 4)))
                qty -= ship
                rec["ClosingQuantityPacks"] = qty
                rec["ReservedQuantityPacks"] = int(min(qty, round(ship * self.rng.uniform(5, 8))))
                rec["AvailableQuantityPacks"] = qty - rec["ReservedQuantityPacks"]
                rec["WarehouseActivityStatus"] = "Pick and dispatch"
                rec["DockToStockHours"] = np.nan
                rec["OrderPickingAccuracyPct"] = round(float(self.rng.uniform(97.5, 100)), 2)
                rec["CycleCountPerformedFlag"] = "Y" if self.rng.random() < 0.035 else "N"
                rec["FEFOComplianceFlag"] = "Y" if self.rng.random() < 0.964 else "N"
                rows.append(rec)
                day += pd.Timedelta(days=1)
        return pd.DataFrame(rows)

    def _recompute_snapshot_flags(self, s):
        for c in ["ClosingQuantityPacks", "OpeningQuantityPacks"]:
            s[c] = s[c].astype(int)
        # keep the daily chain intact after rounding: opening(t) = closing(t-1)
        s = s.sort_values(["WarehouseLotID", "SnapshotDate"])
        prev = s.groupby("WarehouseLotID")["ClosingQuantityPacks"].shift(1)
        s["OpeningQuantityPacks"] = np.where(prev.notna(), prev, s["OpeningQuantityPacks"]).astype(int)
        days = (pd.to_datetime(s["BatchExpiryDate"]) - pd.to_datetime(s["SnapshotDate"])).dt.days
        s["DaysToExpiry"] = days.clip(lower=0).astype(int)
        closing = s["ClosingQuantityPacks"].astype(int)
        s["StockoutFlag"] = np.where(closing == 0, "Y", "N")
        s["NearExpiryFlag"] = np.where((days <= 180) & (closing > 0), "Y", "N")
        quarantined = s["QuarantineQuantityPacks"].astype(int) > 0
        s["InventoryStatus"] = np.select(
            [closing == 0, days <= 0, quarantined, days <= 180],
            ["Depleted", "Expired", "Quarantined", "Near expiry"], default="Available")
        return s

    # ------------------------------------------------------------------ 05 sales
    def gen_sales(self, wh_universe):
        h = self.raw["05_pharmacy_sales_data"]
        sd = pd.to_datetime(h["SalesDate"])
        months = pd.period_range(self.start, self.end, freq="M")
        price = self.master.set_index("MedicineID")
        # lot availability index: (medicine, date) -> lots with stock that day
        wu = wh_universe[["SnapshotDate", "WarehouseLotID", "MedicineID", "WarehouseID", "ProductionBatchID",
                          "BatchExpiryDate", "ClosingQuantityPacks"]].copy()
        wu = wu[wu["ClosingQuantityPacks"].astype(int) > 0]
        frames = []
        for m in months:
            t = h[(sd.dt.year == m.year - 1) & (sd.dt.month == m.month)]
            n = int(round(len(t) * config.GROWTH_YOY))
            s = t.sample(n=n, replace=n > len(t), random_state=self.cfg["seed"] + m.month).copy()
            s = shift_year(s, ["SalesDate", "SalesTimestampUTC", "PharmacyDeliveryDate"])
            # keep day-of-month valid (Feb 29 -> Feb 28 handled by DateOffset)
            frames.append(s)
        s = pd.concat(frames, ignore_index=True).sort_values("SalesTimestampUTC").reset_index(drop=True)
        n = len(s)
        ids = self._take("sale_seq", n, next_seq(self.hist["05_pharmacy_sales_data"]["SalesTransactionID"], r"SALE-(\d+)"))
        s["SalesTransactionID"] = [f"SALE-{i:09d}" for i in ids]
        rx = s["PrescriptionID"].notna()
        rx_ids = self._take("rx_seq", int(rx.sum()), next_seq(self.hist["05_pharmacy_sales_data"]["PrescriptionID"], r"RX-(\d+)"))
        s.loc[rx, "PrescriptionID"] = [f"RX-{i:09d}" for i in rx_ids]

        # pharmacy replenishment delivery: one per (pharmacy, medicine, month), linked to one lot
        s["_month"] = s["SalesDate"].str[:7]
        grp = s.groupby(["PharmacyID", "MedicineID", "_month"], sort=False)
        keys = list(grp.groups.keys())
        pd_ids = self._take("phd_seq", len(keys), next_seq(self.hist["05_pharmacy_sales_data"]["PharmacyDeliveryID"], r"PHD-(\d+)"))
        lot_by_med = {k: g for k, g in wu.groupby("MedicineID")}
        assign = {}
        for (ph, med, mon), pid in zip(keys, pd_ids):
            first_sale = pd.to_datetime(grp.get_group((ph, med, mon))["SalesDate"]).min()
            ddate = first_sale - pd.Timedelta(days=int(self.rng.integers(3, 12)))
            cand = lot_by_med.get(med)
            lot = None
            if cand is not None:
                c = cand[cand["SnapshotDate"] == ddate.strftime("%Y-%m-%d")]
                if c.empty:
                    c = cand[(pd.to_datetime(cand["SnapshotDate"]) >= ddate - pd.Timedelta(days=30)) &
                             (pd.to_datetime(cand["SnapshotDate"]) <= first_sale)]
                if c.empty:
                    c = cand
                lot = c.iloc[int(self.rng.integers(0, len(c)))]
            assign[(ph, med, mon)] = (pid, ddate, lot)
        cols = ["PharmacyOrderID", "PharmacyDeliveryID", "PharmacyDeliveryDate", "WarehouseLotID",
                "SourceWarehouseID", "ProductionBatchID", "BatchExpiryDate", "DeliveryQuantityPacks"]
        vals = {c: [] for c in cols}
        sizes = grp.size()
        for k in zip(s["PharmacyID"], s["MedicineID"], s["_month"]):
            pid, ddate, lot = assign[k]
            vals["PharmacyOrderID"].append(f"PHO-{pid:07d}")
            vals["PharmacyDeliveryID"].append(f"PHD-{pid:07d}")
            vals["PharmacyDeliveryDate"].append(ddate.strftime("%Y-%m-%d"))
            vals["DeliveryQuantityPacks"].append(int(sizes[k] * 1.6 * 10 + 300))
            if lot is not None:
                vals["WarehouseLotID"].append(lot["WarehouseLotID"]); vals["SourceWarehouseID"].append(lot["WarehouseID"])
                vals["ProductionBatchID"].append(lot["ProductionBatchID"]); vals["BatchExpiryDate"].append(lot["BatchExpiryDate"])
            else:
                for c in ["WarehouseLotID", "SourceWarehouseID", "ProductionBatchID", "BatchExpiryDate"]:
                    vals[c].append(None)
        for c in cols:
            s[c] = np.where(pd.Series(vals[c]).notna(), vals[c], s[c])
        s["DaysToExpiryAtSale"] = (pd.to_datetime(s["BatchExpiryDate"]) - pd.to_datetime(s["SalesDate"])).dt.days.clip(lower=1)

        # prices from the CURRENT master version, then recompute all money columns
        qty = s["QuantitySoldPacks"].astype(int)
        retail = s["MedicineID"].map(price["RecommendedRetailPriceUSD"].astype(float))
        whole = s["MedicineID"].map(price["WholesalePriceUSD"].astype(float))
        disc_ratio = (s["DiscountAmountUSD"].astype(float) / s["GrossSalesAmountUSD"].astype(float)).fillna(0)
        tax_ratio = (s["SalesTaxUSD"].astype(float) / s["NetSalesAmountUSD"].astype(float)).fillna(0.06)
        s["UnitRetailPriceUSD"] = retail.round(2)
        s["GrossSalesAmountUSD"] = (qty * retail).round(2)
        s["DiscountAmountUSD"] = (s["GrossSalesAmountUSD"] * disc_ratio).round(2)
        s["NetSalesAmountUSD"] = (s["GrossSalesAmountUSD"] - s["DiscountAmountUSD"]).round(2)
        s["SalesTaxUSD"] = (s["NetSalesAmountUSD"] * tax_ratio).round(2)
        s["CostOfGoodsSoldUSD"] = (qty * whole).round(2)
        s["GrossMarginUSD"] = (s["NetSalesAmountUSD"] - s["CostOfGoodsSoldUSD"]).round(2)
        return s.drop(columns=["_month"])

    # ------------------------------------------------------------------ 06 hospital demand
    def gen_hospital(self):
        h = self.hist["06_hospital_demand_data"]
        raw = self.raw["06_hospital_demand_data"]
        months = pd.date_range(self.start, self.end, freq="MS")
        if "hospital_closing" in self.state and self.key != "R1":
            closing = {tuple(k.split("|")): v for k, v in self.state["hospital_closing"].items()}
        else:  # opening stock of the first new month = closing stock of Dec-2025
            last_month = raw["DemandMonth"].max()
            closing = raw[raw["DemandMonth"] == last_month].set_index(["HospitalID", "MedicineID"])["ClosingStockPacks"].astype(int).to_dict()
        frames = []
        for m in months:
            t = raw[raw["DemandMonth"] == (m - ONE_YEAR).strftime("%Y-%m-%d")].copy()
            t["DemandMonth"] = m.strftime("%Y-%m-%d")
            g = config.GROWTH_YOY * self.rng.normal(1.0, 0.04, len(t))
            for c in ["EstimatedDiseaseCases", "DiseaseRelatedAdmissions", "OutpatientEncounters", "ForecastDemandPacks",
                      "RequestedQuantityPacks", "ApprovedQuantityPacks", "ReceivedQuantityPacks", "DispensedQuantityPacks",
                      "ConsumedQuantityPacks"]:
                t[c] = (t[c].astype(float) * g).round().astype(int)
            # forecast is made BEFORE the month -> no growth noise, plus a small planner bias
            t["ForecastDemandPacks"] = (t["ForecastDemandPacks"] / g * config.GROWTH_YOY * self.rng.normal(0.99, 0.05, len(t))).round().astype(int)
            t["DemandTrendIndex"] = (t["DemandTrendIndex"].astype(float) * config.GROWTH_YOY).round(2)
            opening = [closing.get((hh, mm), 0) for hh, mm in zip(t["HospitalID"], t["MedicineID"])]
            t["OpeningStockPacks"] = opening
            avail = t["OpeningStockPacks"] + t["ReceivedQuantityPacks"]
            need = t["DispensedQuantityPacks"] + t["WastageQuantityPacks"].astype(int)
            short = (need - avail).clip(lower=0)
            t["DispensedQuantityPacks"] = (t["DispensedQuantityPacks"] - short).clip(lower=0)
            t["UnfulfilledDemandPacks"] = t["UnfulfilledDemandPacks"].astype(int) + short
            t["ClosingStockPacks"] = (avail - t["DispensedQuantityPacks"] - t["WastageQuantityPacks"].astype(int)).clip(lower=0)
            t["StockoutDays"] = np.where(short > 0, np.maximum(t["StockoutDays"].astype(int), 1), t["StockoutDays"].astype(int))
            demand = t["DispensedQuantityPacks"] + t["UnfulfilledDemandPacks"]
            t["ServiceLevelPct"] = (100 * t["DispensedQuantityPacks"] / demand.replace(0, np.nan)).fillna(100).round(2)
            t["MedicationRequestStatus"] = np.where(t["UnfulfilledDemandPacks"] > 0, "Partially fulfilled", "Completed")
            closing = t.set_index(["HospitalID", "MedicineID"])["ClosingStockPacks"].to_dict()
            frames.append(t)
        self.state["hospital_closing"] = {f"{a}|{b}": int(v) for (a, b), v in closing.items()}
        new = pd.concat(frames, ignore_index=True)
        ids = self._take("hdem_seq", len(new), next_seq(h["HospitalDemandRecordID"], r"HDEM-(\d+)"))
        new["HospitalDemandRecordID"] = [f"HDEM-{i:08d}" for i in ids]
        return new

    # ------------------------------------------------------------------ 07 IoT
    def gen_iot(self):
        raw = self.raw["07_iot_streaming_data"]
        ev = pd.to_datetime(raw["EventTimestampUTC"], utc=True)
        frames = []
        # warehouse zones: mirror the same quarter last year for every zone device
        start_u = (self.start - ONE_YEAR).tz_localize("UTC")
        end_u = (self.end - ONE_YEAR + pd.Timedelta(days=1)).tz_localize("UTC")
        wz = raw[(raw["AssetType"] == "WarehouseZone") & (ev >= start_u) & (ev < end_u)].copy()
        frames.append(wz)
        # shipments: the template shipment's sensor trace, re-labelled to the new shipment
        dl = self.new_delivery.drop_duplicates("ShipmentID")
        ship = raw[raw["AssetType"] == "Shipment"]
        for _, r in dl.iterrows():
            tr = ship[ship["ShipmentID"] == r["_template_shipment"]].copy()
            if tr.empty:
                continue
            tr["ShipmentID"] = r["ShipmentID"]
            tr["SSCC18"] = r["SSCC18"]
            tr["DeviceID"] = tr["DeviceID"].str.replace(r["_template_shipment"].replace("MFG-SHP-", ""), r["ShipmentID"].replace("MFG-SHP-", ""), regex=False)
            frames.append(tr)
        new = pd.concat(frames, ignore_index=True)
        new = shift_year(new, ["EventTimestampUTC"])
        n = len(new)
        new["TemperatureC"] = (new["TemperatureC"].astype(float) + self.rng.normal(0, 0.3, n)).round(2)
        new["RelativeHumidityPct"] = (new["RelativeHumidityPct"].astype(float) + self.rng.normal(0, 1.0, n)).round(2)
        lat = self.rng.choice(new["DataLatencySeconds"].astype(int).values, size=n)
        new["DataLatencySeconds"] = lat
        new["IngestionTimestampUTC"] = fmt_ts(pd.to_datetime(new["EventTimestampUTC"], utc=True) + pd.to_timedelta(lat, unit="s"))
        t = new["TemperatureC"]; lo = new["StorageMinTempC"].astype(float); hi = new["StorageMaxTempC"].astype(float)
        dev = (t - hi).clip(lower=0) + (lo - t).clip(lower=0)
        shock = new["ShockG"].astype(float)
        tb = (t > hi) | (t < lo)
        hb = new["RelativeHumidityPct"] > new["MaxHumidityPct"].astype(float)
        new["TemperatureBreachFlag"] = np.where(tb, "Y", "N")
        new["HumidityBreachFlag"] = np.where(hb, "Y", "N")
        new["ThresholdBreachFlag"] = np.where(tb | hb, "Y", "N")
        new["AlertSeverity"] = np.select([(dev >= 3) | (shock >= 3.5), tb | hb | (shock >= 2.5)], ["Critical", "Warning"], "Normal")
        new["LateArrivalFlag"] = np.where(new["DataLatencySeconds"] > 300, "Y", "N")
        new = new.sort_values("EventTimestampUTC").reset_index(drop=True)
        ids = self._take("iot_seq", n, next_seq(self.hist["07_iot_streaming_data"]["SensorReadingID"], r"IOTR-(\d+)"))
        new["SensorReadingID"] = [f"IOTR-{i:010d}" for i in ids]
        new["EventSequenceNumber"] = new.groupby("DeviceID").cumcount() + 1
        return new

    # ------------------------------------------------------------------ dirty rows
    def inject_dirty(self, df, f):
        """Corrupt a small share of rows. Returns df and a dict of what was injected."""
        df = df.astype(object).where(df.notna(), None)
        n = len(df)
        k = max(1, int(round(n * config.DIRTY_RATE))) if n else 0
        if k == 0 or f == "01_master_data":
            return df, {}
        idx = self.rng.choice(n, size=k, replace=False)
        kinds = self.rng.choice(["null_key", "bad_date", "bad_number", "negative_value"], size=k)
        pk = SOURCES[f]["primary_key"][0]
        date_col = next(c for c, t in SOURCES[f]["columns"] if t in ("DATE", "TIMESTAMPTZ"))
        num_cols = [c for c, t in SOURCES[f]["columns"] if t in ("BIGINT", "DOUBLE PRECISION")]
        neg_col = {"05_pharmacy_sales_data": "UnitRetailPriceUSD", "06_hospital_demand_data": "ForecastDemandPacks",
                   "07_iot_streaming_data": "BatteryLevelPct", "04_warehouse_data": "ClosingQuantityPacks",
                   "03_manufacturer_delivery_data": "ShippedQuantityPacks", "02_manufacturing_data": "ActualQuantityPacks"}[f]
        key_col = "MedicineID" if "MedicineID" in df.columns else pk
        log = {}
        for i, kind in zip(idx, kinds):
            if kind == "null_key":
                df.iat[i, df.columns.get_loc(key_col)] = None
            elif kind == "bad_date":
                df.iat[i, df.columns.get_loc(date_col)] = "2026-02-30" if not date_col.endswith("UTC") else "2026-02-30T25:61:00Z"
            elif kind == "bad_number":
                df.iat[i, df.columns.get_loc(num_cols[int(self.rng.integers(0, len(num_cols)))])] = "N/A"
            else:
                df.iat[i, df.columns.get_loc(neg_col)] = -abs(float(df.iat[i, df.columns.get_loc(neg_col)] or 1))
            log[kind] = log.get(kind, 0) + 1
        # plus one duplicated primary key per file
        dup = df.iloc[[int(self.rng.integers(0, n))]].copy()
        df = pd.concat([df, dup], ignore_index=True)
        log["duplicate_key"] = 1
        return df, log

    # ------------------------------------------------------------------ orchestration
    def _window(self, df, f, col):
        """Split df into rows inside this refresh window and rows that belong to later refreshes."""
        if col.endswith("UTC"):
            d = pd.to_datetime(df[col], utc=True).dt.tz_localize(None)
        else:
            d = pd.to_datetime(df[col])
        inside = d <= self.end + pd.Timedelta(hours=23, minutes=59, seconds=59)
        return df[inside], df[~inside]

    def write(self, f, df):
        df = df[columns(f)]
        path = self.out_dir / f"{f}__{self.label}.csv"
        df.to_csv(path, index=False)
        return path

    def run(self):
        win_col = {"02_manufacturing_data": "OrderDate", "03_manufacturer_delivery_data": "DispatchDate",
                   "04_warehouse_data": "SnapshotDate", "05_pharmacy_sales_data": "SalesDate",
                   "06_hospital_demand_data": "DemandMonth", "07_iot_streaming_data": "EventTimestampUTC"}
        produced = {"01_master_data": self.gen_master()}
        produced["02_manufacturing_data"] = self.gen_manufacturing()
        produced["03_manufacturer_delivery_data"] = self.gen_delivery()
        wh_new = self.gen_warehouse()
        produced["04_warehouse_data"] = wh_new
        wh_universe = pd.concat([self.pending["04_warehouse_data"], wh_new], ignore_index=True)
        produced["05_pharmacy_sales_data"] = self.gen_sales(wh_universe)
        produced["06_hospital_demand_data"] = self.gen_hospital()
        produced["07_iot_streaming_data"] = self.gen_iot()

        self.stats["lineage"] = {
            "new_batches": int(len(self.new_batches)),
            "new_shipment_lines": int(len(self.new_delivery)),
            "new_shipments": int(self.new_delivery["ShipmentID"].nunique()),
            "new_warehouse_lots": int(len(self.new_lots_link)),
        }
        for f in FILES:
            df = produced[f]
            if f != "01_master_data":
                df = pd.concat([self.pending[f], df[columns(f)]], ignore_index=True)
                inside, later = self._window(df, f, win_col[f])
                later[columns(f)].to_csv(STATE_DIR / f"pending_{f}.csv", index=False)
            else:
                inside, later = df, df.iloc[0:0]
            clean_rows = len(inside)
            dirty, log = self.inject_dirty(inside[columns(f)], f)
            path = self.write(f, dirty)
            self.stats["files"][f] = {
                "file": path.name, "rows_written": int(len(dirty)), "clean_rows": int(clean_rows),
                "dirty_rows_injected": int(sum(log.values())), "dirty_breakdown": log,
                "carried_to_next_refresh": int(len(later)),
                "size_mb": round(path.stat().st_size / 1e6, 2),
                "base_rows_2023_2025": int(len(self.raw[f])),
            }
        (STATE_DIR / "state.json").write_text(json.dumps(self.state, indent=1))
        (self.out_dir / f"generation_stats__{self.label}.json").write_text(json.dumps(self.stats, indent=1))
        return self.stats


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--refresh", required=True, choices=list(config.REFRESHES))
    a = ap.parse_args()
    stats = Oversampler(a.refresh).run()
    print(json.dumps(stats, indent=1))


if __name__ == "__main__":
    main()
