#!/usr/bin/env python3
"""
Pacing analysis v3 — correct filter for actual CSV schema.

Filled orders: error_class == "none" (lowercase string), response_status == "paper"
Rejected rows: error_class == "rejected" — excluded from analysis

Run:
    cd /home/ec2-user/lag_arb_rs
    python3 analyze_pacing.py
"""

import pandas as pd
import numpy as np
from pathlib import Path
import sys

BASE = Path("/home/ec2-user/lag_arb_rs/state/logs")
ORDER_FILES = [
    BASE / "phase5/orders_2026-04-30.csv",
    BASE / "phase5/orders_2026-05-01.csv",
]
RESOLUTION_FILES = [
    BASE / "resolution_audit/resolution_2026-04-30.csv",
    BASE / "resolution_audit/resolution_2026-05-01.csv",
]

WINDOW_SEC        = 300
TRADABLE_HEAD_SEC = 60
TRADABLE_SPAN_SEC = float(WINDOW_SEC - TRADABLE_HEAD_SEC)  # 240.0
SLUG_PREFIX       = "btc-updown-5m-"

# ── Load ──────────────────────────────────────────────────────────────────────
def load(paths):
    frames = []
    for p in paths:
        p = Path(p)
        if not p.exists():
            print(f"  MISSING: {p}"); continue
        print(f"  {p.name}  ({p.stat().st_size // 1024} KB)")
        frames.append(pd.read_csv(p, low_memory=False))
    if not frames:
        sys.exit("No files found.")
    df = pd.concat(frames, ignore_index=True)
    df.columns = [c.strip().lower() for c in df.columns]
    return df

print("\n=== Loading ===")
raw    = load(ORDER_FILES)
res_df = load(RESOLUTION_FILES)
print(f"  {len(raw)} order rows | {len(res_df)} resolution rows")

# ── Filter: keep only filled (paper) orders ───────────────────────────────────
orders = raw[raw["error_class"].astype(str).str.strip().str.lower() == "none"].copy()
rejects = len(raw) - len(orders)
print(f"\nFilled orders: {len(orders)}  |  Rejected/skipped dropped: {rejects}")

if orders.empty:
    sys.exit("No filled orders after filter.")

# ── Derive tau_s and elapsed_s from slug epoch + order timestamp ──────────────
def slug_epoch(slug):
    try:
        return int(str(slug).replace(SLUG_PREFIX, ""))
    except Exception:
        return np.nan

orders["slug_epoch_s"] = orders["market_slug"].apply(slug_epoch)
orders["order_ts_s"]   = orders["timestamp_ms"] / 1000.0
orders["tau_s"]        = (orders["slug_epoch_s"] + WINDOW_SEC) - orders["order_ts_s"]
orders["elapsed_s"]    = (TRADABLE_SPAN_SEC - orders["tau_s"]).clip(lower=0, upper=TRADABLE_SPAN_SEC)

print(f"tau_s range:     {orders['tau_s'].min():.1f}s  to  {orders['tau_s'].max():.1f}s")
print(f"elapsed_s range: {orders['elapsed_s'].min():.1f}s  to  {orders['elapsed_s'].max():.1f}s")

# ── buy_count: 0-indexed sequential trade number within each market ───────────
orders = orders.sort_values(["market_slug", "timestamp_ms"]).reset_index(drop=True)
orders["buy_count"] = orders.groupby("market_slug").cumcount()

print(f"\nTrades per market distribution:")
tpm = orders.groupby("market_slug")["buy_count"].max() + 1
print(tpm.value_counts().sort_index().rename("# markets").to_string())

# ── max_buys: use observed max per market as lower-bound proxy ────────────────
mmax = orders.groupby("market_slug")["buy_count"].max().rename("max_buys_obs")
orders = orders.merge(mmax, on="market_slug", how="left")
orders["max_buys"] = (orders["max_buys_obs"] + 1).clip(lower=1)

# ── ahead_count under the FIXED 240s formula ─────────────────────────────────
slot_len              = TRADABLE_SPAN_SEC / orders["max_buys"]
slot_idx              = (orders["elapsed_s"] / slot_len).astype(int)
orders["ahead_count"] = (orders["buy_count"] - slot_idx).clip(lower=0)
orders["is_burst"]    = orders["ahead_count"] > 0

print(f"\nTotal filled: {len(orders)}")
print(f"  On-pace:    {(~orders['is_burst']).sum()}")
print(f"  Burst:      {orders['is_burst'].sum()}")

# ── Merge resolution outcome ──────────────────────────────────────────────────
print(f"\nResolution columns: {list(res_df.columns)}")

# Find the resolved-side column
side_col = None
for c in ["gamma_side", "provisional_side", "resolved_side", "outcome"]:
    if c in res_df.columns:
        side_col = c
        break

if side_col is None:
    print(f"WARNING: no outcome column found in resolution CSV — win/pnl skipped.")
    orders["won"] = np.nan
    orders["pnl"] = np.nan
else:
    print(f"Using resolution column: '{side_col}'")
    res_slim = (
        res_df.dropna(subset=[side_col])
              .drop_duplicates(subset=["market_slug"], keep="last")
              [["market_slug", side_col]]
              .rename(columns={side_col: "resolved_side"})
    )
    orders = orders.merge(res_slim, on="market_slug", how="left")
    orders["side_norm"]     = orders["side"].astype(str).str.strip().str.lower()
    orders["resolved_norm"] = orders["resolved_side"].astype(str).str.strip().str.lower()
    orders["won"]           = orders["side_norm"] == orders["resolved_norm"]

    notional = pd.to_numeric(orders["notional_pusd"], errors="coerce").fillna(0)
    shares   = pd.to_numeric(orders["size_shares"],   errors="coerce").fillna(0)
    orders["pnl"] = np.where(orders["won"], shares - notional, -notional)

    matched = orders["resolved_side"].notna().sum()
    print(f"Matched to outcome: {matched}/{len(orders)}")
    if matched > 0:
        print(f"Overall WR:  {orders.loc[orders['resolved_side'].notna(), 'won'].mean()*100:.1f}%")
        print(f"Overall PnL: {orders['pnl'].sum():+.4f} pUSD")

# ── Helper ────────────────────────────────────────────────────────────────────
def stats(df, label=""):
    resolved = df[df["resolved_side"].notna()] if "resolved_side" in df.columns else df
    n   = len(df)
    nr  = len(resolved)
    wr  = resolved["won"].mean() * 100 if nr > 0 else float("nan")
    tot = resolved["pnl"].sum()
    avg = resolved["pnl"].mean() if nr > 0 else float("nan")
    return dict(label=label, n=n, nr=nr, wr=wr, total_pnl=tot, avg_pnl=avg)

on_pace = orders[~orders["is_burst"]]
burst   = orders[orders["is_burst"]]

SEP = "=" * 78
DIV = "-" * 78

# ── MAIN TABLE ────────────────────────────────────────────────────────────────
print(f"\n{SEP}")
print("  MAIN SPLIT: on-pace vs burst")
print(f"{SEP}")
print(f"  {'Label':<40} {'N':>5} {'Res':>5} {'WR%':>7} {'Total PnL':>11} {'Avg PnL':>9}")
print(DIV)
for s in [stats(orders,  "ALL filled trades"),
          stats(on_pace, "On-pace  (pass fixed filter)"),
          stats(burst,   "Burst    (blocked by fix)")]:
    wr_s = f"{s['wr']:.1f}%" if not np.isnan(s['wr']) else "n/a"
    print(f"  {s['label']:<40} {s['n']:>5} {s['nr']:>5} {wr_s:>7} "
          f"{s['total_pnl']:>11.4f} {s['avg_pnl']:>9.4f}")
print(SEP)

# ── SIMULATED OUTCOME ─────────────────────────────────────────────────────────
pnl_actual    = orders["pnl"].sum()
pnl_simulated = on_pace["pnl"].sum()
pnl_delta     = pnl_simulated - pnl_actual
wr_actual     = orders[orders["resolved_side"].notna()]["won"].mean() * 100 if "resolved_side" in orders.columns else float("nan")
wr_simulated  = on_pace[on_pace["resolved_side"].notna()]["won"].mean() * 100 if "resolved_side" in orders.columns else float("nan")

print(f"\n{'SIMULATED OUTCOME: what if burst trades had been blocked':^78}")
print(DIV)
print(f"  Actual PnL    (all trades):    {pnl_actual:>+10.4f} pUSD")
print(f"  Simulated PnL (on-pace only):  {pnl_simulated:>+10.4f} pUSD")
verdict = "BETTER ✓" if pnl_delta > 0 else "WORSE ✗"
print(f"  PnL delta:                     {pnl_delta:>+10.4f} pUSD  ← {verdict}")
print(f"\n  Actual WR:     {wr_actual:.1f}%")
print(f"  Simulated WR:  {wr_simulated:.1f}%")
print(f"  WR delta:      {wr_simulated - wr_actual:+.1f}pp")

# ── BY AHEAD_COUNT ────────────────────────────────────────────────────────────
print(f"\n{'BY AHEAD_COUNT LEVEL':^78}")
print(f"  {'ahead':>5}  {'N':>5}  {'WR%':>6}  {'Total PnL':>11}  {'Avg PnL':>9}  Note")
print(DIV)
for ac in sorted(orders["ahead_count"].unique()):
    sub = orders[orders["ahead_count"] == ac]
    s   = stats(sub)
    wr_s = f"{s['wr']:.1f}%" if not np.isnan(s['wr']) else "n/a"
    note = "← on-pace" if ac == 0 else f"← {int(ac)} ahead of slot"
    print(f"  {int(ac):>5}  {s['n']:>5}  {wr_s:>6}  "
          f"{s['total_pnl']:>11.4f}  {s['avg_pnl']:>9.4f}  {note}")

# ── BURST TIMING ──────────────────────────────────────────────────────────────
print(f"\n{'WHERE IN THE 240s WINDOW DO BURSTS FIRE?':^78}")
bins   = [0, 30, 60, 90, 120, 150, 180, 210, 241]
blabels= ["0-30s","30-60s","60-90s","90-120s","120-150s","150-180s","180-210s","210-240s"]
if len(burst) > 0:
    bc = burst.copy()
    oc = on_pace.copy()
    bc["bin"] = pd.cut(bc["elapsed_s"], bins=bins, labels=blabels, right=False)
    oc["bin"] = pd.cut(oc["elapsed_s"], bins=bins, labels=blabels, right=False)
    print(f"  {'Bin':>10}  {'Burst N':>8}  {'Burst WR%':>10}  {'Pace N':>7}  {'Pace WR%':>9}")
    print("  " + "-" * 56)
    for lbl in blabels:
        b = bc[bc["bin"] == lbl]
        o = oc[oc["bin"] == lbl]
        bwr = f"{b['won'].mean()*100:.1f}%" if len(b) > 0 and b['won'].notna().any() else "-"
        owr = f"{o['won'].mean()*100:.1f}%" if len(o) > 0 and o['won'].notna().any() else "-"
        print(f"  {lbl:>10}  {len(b):>8}  {bwr:>10}  {len(o):>7}  {owr:>9}")

# ── INTER-TRADE GAP: how fast are burst trades coming in? ─────────────────────
print(f"\n{'BURST TRADE TIMING: inter-trade gap within same market':^78}")
orders_s = orders.sort_values(["market_slug", "timestamp_ms"])
orders_s["prev_ts"]  = orders_s.groupby("market_slug")["timestamp_ms"].shift(1)
orders_s["gap_ms"]   = orders_s["timestamp_ms"] - orders_s["prev_ts"]

burst_gaps  = orders_s.loc[orders_s["is_burst"],  "gap_ms"].dropna()
pace_gaps   = orders_s.loc[~orders_s["is_burst"], "gap_ms"].dropna()

if len(burst_gaps) > 0:
    print(f"\n  Burst trades — gap from previous trade in same market:")
    print(f"    median: {burst_gaps.median():.0f} ms")
    print(f"    mean:   {burst_gaps.mean():.0f} ms")
    print(f"    min:    {burst_gaps.min():.0f} ms")
    print(f"    max:    {burst_gaps.max():.0f} ms")
    print(f"    < 1s:   {(burst_gaps < 1000).sum()} trades  ({(burst_gaps < 1000).mean()*100:.0f}%)")
    print(f"    < 5s:   {(burst_gaps < 5000).sum()} trades  ({(burst_gaps < 5000).mean()*100:.0f}%)")

# ── FIRST vs FOLLOW-ON ────────────────────────────────────────────────────────
print(f"\n{'FIRST TRADE vs FOLLOW-ON (simple cross-check)':^78}")
print(DIV)
for sub, lbl in [
    (orders[orders["buy_count"] == 0], "First trade in market  (buy_count=0)"),
    (orders[orders["buy_count"] >  0], "Follow-on trades       (buy_count>0)"),
]:
    s    = stats(sub)
    wr_s = f"{s['wr']:.1f}%" if not np.isnan(s['wr']) else "n/a"
    print(f"  {lbl:<42} n={s['n']:>4}  WR={wr_s}  PnL={s['total_pnl']:+.4f}")

print("\nDone.")