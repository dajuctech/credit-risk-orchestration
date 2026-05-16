"""
One-time data prep: split the Lending Club 2015-2016 CSV into 24 monthly gzipped files.
Run once:
    uv run python scripts/split_lending_club_monthly.py
"""

import sys
from pathlib import Path
import pandas as pd

# ── Path to your Module 01 CSV (already on disk via Module 1) ─────
SOURCE_CSV = Path(
    "/Users/daniel/Documents/Projects/Data Engineer Tools/"
    "DataTalksClub/01-docker-terraform/credit-pipeline/"
    "data/lending_club_2015_2016.csv"
)

# ── Output folder — same one Kestra has mounted at /app/data ───────
OUTPUT_DIR = Path(__file__).parent.parent / "data"
OUTPUT_DIR.mkdir(exist_ok=True)

if not SOURCE_CSV.exists():
    sys.exit(f"Source CSV not found: {SOURCE_CSV}")

print(f"Reading {SOURCE_CSV} …")
df = pd.read_csv(SOURCE_CSV, low_memory=False)
print(f"Loaded {len(df):,} rows")

# `issue_d` is a string like 'Jan-2015'. Convert to a real timestamp
# so we can sort and group by year-month consistently.
df["issue_d_parsed"] = pd.to_datetime(
    df["issue_d"], format="%b-%Y", errors="coerce"
)
df = df.dropna(subset=["issue_d_parsed"])

# Group rows by their year-month label (e.g. '2015-01') and write
# one gzipped CSV per group.
groups = df.groupby(df["issue_d_parsed"].dt.strftime("%Y-%m"))

print(f"\nWriting {len(groups)} monthly files to: {OUTPUT_DIR}")
for ym, chunk in groups:
    out_path = OUTPUT_DIR / f"loans_{ym}.csv.gz"
    chunk.drop(columns=["issue_d_parsed"]).to_csv(
        out_path, index=False, compression="gzip"
    )
    print(f"  {out_path.name:<25}  {len(chunk):>7,} rows")

print(f"\nDone. {len(groups)} files written.")
