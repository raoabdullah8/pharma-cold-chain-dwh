"""Repair a source CSV that was opened and re-saved in Excel before ingestion.

Excel silently changed two things in 05_pharmacy_sales_data.csv, which made the validator reject
all 500,000 rows:
  * ISO dates (2023-11-12) became DD/MM/YYYY (12/11/2023)
  * 13/14-digit GS1 keys became scientific notation (9.506E+11), losing digits and leading zeros

Both are restored deterministically:
  * dates are parsed as DD/MM/YYYY and checked against the UTC timestamp of the same row
  * GTIN14 comes from the master data (MedicineID -> GTIN14)
  * PharmacyGLN is rebuilt from the GS1 numbering scheme used in the dataset
    (company prefix 09506003 + 4-digit pharmacy number + GS1 mod-10 check digit),
    and verified against the GLNs present in the oversampled refresh files

    python scripts/repair_excel_csv.py data/raw/05_pharmacy_sales_data.csv
"""
import glob
import shutil
import sys
from pathlib import Path

import pandas as pd

DATE_COLS = ["SalesDate", "PharmacyDeliveryDate", "BatchExpiryDate"]


def gs1_check_digit(body: str) -> str:
    total = sum(int(d) * (3 if i % 2 == 0 else 1) for i, d in enumerate(reversed(body)))
    return str((10 - total % 10) % 10)


def pharmacy_gln(pharmacy_id: str) -> str:
    body = "09506003" + pharmacy_id.replace("PHR", "").zfill(4)
    return body + gs1_check_digit(body)


def main(path):
    path = Path(path)
    root = path.parents[2] if path.parent.name == "raw" else Path(".")
    master = pd.read_csv(root / "data" / "raw" / "01_master_data.csv", dtype=str)
    gtin = dict(zip(master["MedicineID"], master["GTIN14"].str.zfill(14)))

    # known-good GLNs from the refresh files, to verify the rebuilt ones
    known = {}
    for f in glob.glob(str(root / "data" / "oversampled" / "*" / "05_pharmacy_sales_data__*.csv")):
        k = pd.read_csv(f, dtype=str, usecols=["PharmacyID", "PharmacyGLN"]).drop_duplicates()
        known.update(dict(zip(k["PharmacyID"], k["PharmacyGLN"])))
    bad = {p: g for p, g in known.items() if pharmacy_gln(p) != g}
    if bad:
        raise SystemExit(f"GLN rule does not match the refresh files: {list(bad.items())[:5]}")

    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    if not df["SalesDate"].str.contains("/").any():
        print("file already in ISO format - nothing to repair")
        return
    for c in DATE_COLS:
        parsed = pd.to_datetime(df[c].where(df[c] != ""), format="%d/%m/%Y", errors="raise")
        df[c] = parsed.dt.strftime("%Y-%m-%d").fillna("")
    mism = (df["SalesDate"] != df["SalesTimestampUTC"].str[:10]).sum()
    if mism:
        raise SystemExit(f"{mism} rows: SalesDate does not match SalesTimestampUTC after repair")
    df["GTIN14"] = df["MedicineID"].map(gtin)
    df["PharmacyGLN"] = df["PharmacyID"].map(pharmacy_gln)
    if df["GTIN14"].isna().any():
        raise SystemExit("unknown MedicineID while rebuilding GTIN14")

    backup = path.parent / "_excel_mangled" / path.name
    backup.parent.mkdir(exist_ok=True)
    if not backup.exists():
        shutil.copy2(path, backup)
    df.to_csv(path, index=False)
    print(f"repaired {len(df):,} rows -> {path} (original kept in {backup}); "
          f"{len(known)} pharmacy GLNs verified against refresh files")


if __name__ == "__main__":
    main(sys.argv[1])
