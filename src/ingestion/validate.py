"""Row-level data-quality rules applied before anything reaches staging.

Generic rules (every file):
  R1  primary key present and unique inside the file
  R2  every non-empty date / timestamp parses to a real calendar date
  R3  every non-empty numeric column parses as a number
  R4  MedicineID present and known in the medicine master (referential integrity)
Domain rules (from the project brief: price > 0, valid dates, non-null SKU IDs):
  R5  sales: UnitRetailPriceUSD > 0, QuantitySoldPacks > 0, SalesDate present
  R6  quantities (*QuantityPacks) are not negative (adjustment / variance columns excepted)
  R7  hospital demand: DemandMonth present; IoT: BatteryLevelPct within 0-100, EventTimestamp present
Rows failing any rule are written to staging.rejected_records with the reason(s).
"""
import numpy as np
import pandas as pd

from src.pipeline.schemas import SOURCES

SIGNED_COLS = {"AdjustmentQuantityPacks", "CycleCountVariancePacks"}
REQUIRED_DATE = {
    "02_manufacturing_data": "OrderDate", "03_manufacturer_delivery_data": "DispatchDate",
    "04_warehouse_data": "SnapshotDate", "05_pharmacy_sales_data": "SalesDate",
    "06_hospital_demand_data": "DemandMonth", "07_iot_streaming_data": "EventTimestampUTC",
    "01_master_data": "EffectiveFromDate",
}


def validate(df: pd.DataFrame, key: str, known_medicines=None):
    """Return (clean_df, rejects_df). `df` must be read with dtype=str."""
    src = SOURCES[key]
    reasons = pd.Series([""] * len(df), index=df.index, dtype=object)

    def flag(mask, text):
        nonlocal reasons
        mask = mask.fillna(False) if hasattr(mask, "fillna") else mask
        reasons = reasons.where(~mask, reasons + text + "; ")

    # R1 primary key
    pk = src["primary_key"]
    flag(df[pk].isna().any(axis=1), "R1 null primary key")
    flag(df.duplicated(subset=pk, keep="first") & df[pk].notna().all(axis=1), "R1 duplicate primary key")

    for col, typ in src["columns"]:
        s = df[col]
        present = s.notna() & (s.astype(str).str.strip() != "")
        if typ == "DATE":
            ok = pd.to_datetime(s, format="%Y-%m-%d", errors="coerce").notna()
            flag(present & ~ok, f"R2 invalid date in {col}")
        elif typ == "TIMESTAMPTZ":
            ok = pd.to_datetime(s, format="%Y-%m-%dT%H:%M:%SZ", errors="coerce", utc=True).notna()
            flag(present & ~ok, f"R2 invalid timestamp in {col}")
        elif typ in ("BIGINT", "DOUBLE PRECISION"):
            num = pd.to_numeric(s, errors="coerce")
            flag(present & num.isna(), f"R3 non-numeric value in {col}")
            if col.endswith("QuantityPacks") and col not in SIGNED_COLS:
                flag(num < 0, f"R6 negative quantity in {col}")

    req = REQUIRED_DATE.get(key)
    if req:
        flag(df[req].isna(), f"R2 missing {req}")

    # R4 referential integrity on the medicine (SKU) key
    if "MedicineID" in df.columns:
        flag(df["MedicineID"].isna(), "R4 null MedicineID")
        if known_medicines is not None and key != "01_master_data":
            flag(df["MedicineID"].notna() & ~df["MedicineID"].isin(known_medicines), "R4 unknown MedicineID")

    # domain rules
    if key == "05_pharmacy_sales_data":
        flag(pd.to_numeric(df["UnitRetailPriceUSD"], errors="coerce") <= 0, "R5 price <= 0")
        flag(pd.to_numeric(df["QuantitySoldPacks"], errors="coerce") <= 0, "R5 quantity <= 0")
    if key == "06_hospital_demand_data":
        flag(pd.to_numeric(df["ForecastDemandPacks"], errors="coerce") < 0, "R7 negative forecast")
        flag(df["HospitalID"].isna(), "R7 null HospitalID")
    if key == "07_iot_streaming_data":
        b = pd.to_numeric(df["BatteryLevelPct"], errors="coerce")
        flag((b < 0) | (b > 100), "R7 battery out of range")
    if key == "02_manufacturing_data":
        flag(pd.to_numeric(df["ActualQuantityPacks"], errors="coerce") < 0, "R6 negative quantity in ActualQuantityPacks")

    bad = reasons != ""
    rejects = df[bad].copy()
    rejects["_reason"] = reasons[bad].str.rstrip("; ")
    rejects["_row_number"] = rejects.index + 2  # +1 header, +1 one-based
    return df[~bad], rejects


def validate_row(row: dict, key: str, known_medicines=None):
    """Single-record check used by the stream consumer inside a try/except block.
    Raises ValueError with the reason when the record is malformed."""
    src = SOURCES[key]
    for c in src["primary_key"]:
        v = row.get(c)
        if v is None or (isinstance(v, float) and np.isnan(v)) or str(v).strip() == "":
            raise ValueError(f"null key {c}")
    for col, typ in src["columns"]:
        v = row.get(col)
        if v in (None, "") or (isinstance(v, float) and np.isnan(v)):
            continue
        if typ == "TIMESTAMPTZ":
            pd.Timestamp(v)  # raises on impossible timestamps
            if pd.isna(pd.to_datetime(v, format="%Y-%m-%dT%H:%M:%SZ", errors="coerce")):
                raise ValueError(f"bad timestamp {col}")
        elif typ in ("BIGINT", "DOUBLE PRECISION"):
            float(v)
    b = float(row.get("BatteryLevelPct") or 0)
    if not 0 <= b <= 100:
        raise ValueError("battery out of range")
    if not row.get("EventTimestampUTC"):
        raise ValueError("missing event timestamp")
    return True
