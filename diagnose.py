#!/usr/bin/env python3
import pandas as pd
from pathlib import Path

BASE = Path("/home/ec2-user/lag_arb_rs/state/logs")
df = pd.read_csv(BASE / "phase5/orders_2026-04-30.csv", nrows=20)
df.columns = [c.strip().lower() for c in df.columns]

print("=== First 5 rows (key columns) ===")
show = ["market_slug","side","response_status","error_class","error",
        "notional_pusd","size_shares","timestamp_ms"]
show = [c for c in show if c in df.columns]
print(df[show].to_string())

print("\n=== error_class value counts (full file) ===")
full = pd.read_csv(BASE / "phase5/orders_2026-04-30.csv", low_memory=False)
full.columns = [c.strip().lower() for c in full.columns]
if "error_class" in full.columns:
    print(full["error_class"].value_counts(dropna=False).head(20))
if "response_status" in full.columns:
    print("\n=== response_status value counts ===")
    print(full["response_status"].value_counts(dropna=False).head(20))