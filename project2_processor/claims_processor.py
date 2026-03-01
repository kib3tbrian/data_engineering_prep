"""
Claims File Processor: Messy CSV → Clean Parquet
--------------------------------------------------
Simulates automating the manual Excel reconciliation Brian did at Penda Health.
Ingests raw claims export, cleans it, outputs analytics-ready Parquet.

Run:
    pip install pandas pyarrow
    python claims_processor.py
"""

import logging
import pandas as pd
from datetime import datetime
from pathlib import Path
import io

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("claims_processor.log")]
)
log = logging.getLogger(__name__)


# ── Generate messy raw data (simulates an export from Slade360) ───────────────
def generate_raw_claims() -> str:
    """
    Produces a messy CSV string mimicking a raw Slade360 / Excel export.
    Issues: mixed dates, inconsistent status labels, nulls, duplicates,
            negative amounts, extra whitespace, duplicate columns.
    """
    import random, csv
    from datetime import timedelta
    random.seed(99)

    rows = []
    schemes   = ["NHIF", "nhif", "AAR", "aar ", "Jubilee", "JUBILEE", "Britam"]
    statuses  = ["Approved", "approved", "APPROVED", "Rejected", "rejected",
                 "Pending", "PENDING", "N/A", None]
    c_types   = ["Outpatient", "Inpatient", "Pharmacy", "OUTPATIENT", "inpatient"]
    date_fmts = ["%Y-%m-%d", "%d/%m/%Y", "%m-%d-%Y"]

    for i in range(1, 401):
        date = datetime(2023, 1, 1) + timedelta(days=random.randint(0, 700))
        rows.append({
            "claim_id":       i if i % 20 != 0 else None,
            "patient_name":   f"Patient {i}" if i % 15 != 0 else None,
            "scheme":         random.choice(schemes),
            "claim_type":     random.choice(c_types),
            "submission_date": date.strftime(random.choice(date_fmts)),
            "status":         random.choice(statuses),
            "total_amount":   round(random.uniform(-500, 150000), 2) if i % 30 != 0 else "unknown",
            "approved_amount": round(random.uniform(0, 150000), 2) if i % 25 != 0 else None,
            "provider_region": f"  {random.choice(['Nairobi','Mombasa','Kisumu','Nakuru'])}  ",
            "claim_id":       i,  # intentional duplicate column key (last wins in dict, but CSV writer will dupe)
        })

    # Add 15 duplicate rows
    for _ in range(15):
        rows.append(random.choice(rows))

    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()) + ["claim_id"])  # force duplicate col
    writer.writeheader()
    for r in rows:
        row_with_dup = dict(r)
        row_with_dup["claim_id_dup"] = r.get("claim_id")  # simulate dup col in export
        writer.writerow({**r, **{"claim_id": r.get("claim_id")}})

    # Write to file
    with open("raw_claims_export.csv", "w") as f:
        for i, row in enumerate(rows):
            if i == 0:
                f.write(",".join(list(row.keys()) + ["claim_id_duplicate"]) + "\n")
            vals = [str(v) if v is not None else "" for v in row.values()]
            vals.append(str(row.get("claim_id", "")))
            f.write(",".join(vals) + "\n")

    log.info(f"Generated raw_claims_export.csv with {len(rows)} rows (messy!)")
    return "raw_claims_export.csv"


# ══════════════════════════════════════════════════════════════════════════════
# EXTRACT
# ══════════════════════════════════════════════════════════════════════════════
def extract(filepath: str) -> pd.DataFrame:
    df = pd.read_csv(filepath)
    log.info(f"Extracted {len(df)} rows, {len(df.columns)} columns from {filepath}")
    return df


# ══════════════════════════════════════════════════════════════════════════════
# TRANSFORM
# ══════════════════════════════════════════════════════════════════════════════
def drop_duplicate_columns(df: pd.DataFrame) -> pd.DataFrame:
    before = len(df.columns)
    df = df.loc[:, ~df.columns.duplicated()]
    log.info(f"Columns: {before} → {len(df.columns)} (removed {before - len(df.columns)} duplicates)")
    return df

def drop_duplicate_rows(df: pd.DataFrame) -> pd.DataFrame:
    before = len(df)
    df = df.drop_duplicates()
    log.info(f"Duplicate rows removed: {before - len(df)}")
    return df

def drop_missing_ids(df: pd.DataFrame) -> pd.DataFrame:
    before = len(df)
    df = df.dropna(subset=["claim_id"])
    df["claim_id"] = df["claim_id"].astype(int)
    log.info(f"Dropped {before - len(df)} rows with null claim_id")
    return df

def normalize_status(df: pd.DataFrame) -> pd.DataFrame:
    """Standardize status values to approved / rejected / pending / unknown."""
    df["status"] = df["status"].str.strip().str.lower()
    mapping = {
        "approved": "approved",
        "rejected": "rejected",
        "pending":  "pending",
    }
    df["status"] = df["status"].map(mapping).fillna("unknown")
    log.info(f"Normalized status column — value counts:\n{df['status'].value_counts().to_string()}")
    return df

def normalize_text_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Strip whitespace and title-case text fields."""
    for col in ["scheme", "claim_type", "provider_region", "patient_name"]:
        if col in df.columns:
            df[col] = df[col].str.strip().str.title()
    log.info("Normalized text columns (scheme, claim_type, provider_region, patient_name)")
    return df

def parse_dates(df: pd.DataFrame) -> pd.DataFrame:
    """Handle mixed date formats."""
    def try_parse(val):
        if pd.isna(val):
            return pd.NaT
        for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%m-%d-%Y"):
            try:
                return datetime.strptime(str(val).strip(), fmt)
            except ValueError:
                continue
        return pd.NaT

    before = len(df)
    df["submission_date"] = df["submission_date"].apply(try_parse)
    df = df.dropna(subset=["submission_date"])
    log.info(f"Date parsing: dropped {before - len(df)} unparseable rows")
    return df

def clean_amounts(df: pd.DataFrame) -> pd.DataFrame:
    """Coerce amounts to numeric, drop non-numeric, remove negatives."""
    df["total_amount"]    = pd.to_numeric(df["total_amount"],    errors="coerce")
    df["approved_amount"] = pd.to_numeric(df["approved_amount"], errors="coerce")

    before = len(df)
    df = df.dropna(subset=["total_amount"])
    log.info(f"Dropped {before - len(df)} rows with non-numeric total_amount")

    before = len(df)
    df = df[df["total_amount"] >= 0]
    log.info(f"Dropped {before - len(df)} rows with negative total_amount")

    # For approved amounts, fill null with 0 for pending/rejected
    df["approved_amount"] = df.apply(
        lambda r: 0.0 if r["status"] in ("rejected", "unknown") and pd.isna(r["approved_amount"])
                  else r["approved_amount"],
        axis=1
    )
    return df

def add_derived_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Add useful derived columns for analytics."""
    df["year_month"]       = df["submission_date"].dt.to_period("M").astype(str)
    df["processing_month"] = df["submission_date"].dt.month
    df["deduction_amount"] = (df["total_amount"] - df["approved_amount"].fillna(0)).round(2)
    df["approval_flag"]    = (df["status"] == "approved").astype(int)
    log.info("Added derived columns: year_month, processing_month, deduction_amount, approval_flag")
    return df

def transform(df: pd.DataFrame) -> pd.DataFrame:
    log.info("--- TRANSFORM START ---")
    df = drop_duplicate_columns(df)
    df = drop_duplicate_rows(df)
    df = drop_missing_ids(df)
    df = normalize_status(df)
    df = normalize_text_columns(df)
    df = parse_dates(df)
    df = clean_amounts(df)
    df = add_derived_columns(df)
    log.info(f"--- TRANSFORM COMPLETE: {len(df)} clean rows ---")
    return df


# ══════════════════════════════════════════════════════════════════════════════
# LOAD
# ══════════════════════════════════════════════════════════════════════════════
def load(df: pd.DataFrame, output_path: str) -> None:
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(output_path, index=False, engine="pyarrow", compression="snappy")
    verify = pd.read_parquet(output_path)
    log.info(f"Saved to {output_path} — verified {len(verify)} rows")
    log.info(f"Schema:\n{verify.dtypes.to_string()}")


# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    raw_path    = generate_raw_claims()
    raw_df      = extract(raw_path)
    clean_df    = transform(raw_df.copy())
    load(clean_df, "output/clean_claims.parquet")

    print("\n" + "="*55)
    print("  CLAIMS PROCESSING SUMMARY")
    print("="*55)
    print(f"  Raw rows:        {len(raw_df)}")
    print(f"  Clean rows:      {len(clean_df)}")
    print(f"  Rows removed:    {len(raw_df) - len(clean_df)}")
    print(f"  Status breakdown:\n{clean_df['status'].value_counts().to_string()}")
    print(f"  Schemes:         {sorted(clean_df['scheme'].dropna().unique())}")
    print(f"  Date range:      {clean_df['submission_date'].min().date()} → {clean_df['submission_date'].max().date()}")
    print(f"  Total submitted: KES {clean_df['total_amount'].sum():,.2f}")
    print(f"  Total approved:  KES {clean_df['approved_amount'].sum():,.2f}")
    print("="*55)
    print("\n✅ Done! Check output/clean_claims.parquet and claims_processor.log")
