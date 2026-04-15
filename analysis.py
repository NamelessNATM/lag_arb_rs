"""
Paper Trading Analysis — Trade-level P&L breakdown
====================================================
Reads crash_trades.csv and answers:

1. Win rate and EV by fill price bucket
2. Win rate and EV by side (YES vs NO)
3. Win rate and EV by time_remaining at entry
4. Win rate and EV by liq_ratio at entry
5. Loss pattern — what do losing trades have in common?
6. Win pattern — what do winning trades have in common?
7. Streak analysis — are losses clustered or random?
8. Fill price distribution of wins vs losses
"""

import polars as pl
import numpy as np
from scipy import stats

TRADES_CSV = "crash_trades.csv"
FEE_RATE   = 0.25
FEE_EXP    = 2

def net_shares_per_dollar(p):
    return 1.0 / p - FEE_RATE * (p * (1.0 - p)) ** FEE_EXP

def breakeven_wr(p):
    return 1.0 / net_shares_per_dollar(p)

print("=" * 70)
print("PAPER TRADING ANALYSIS")
print("=" * 70)

# Load trades — skip pending_manual
df = pl.read_csv(TRADES_CSV).filter(
    pl.col("resolved") != "pending_manual"
)

n = len(df)
print(f"\n  Total resolved trades : {n}")

if n == 0:
    print("  No resolved trades yet.")
    import sys; sys.exit(0)

# Add derived columns
df = df.with_columns([
    (pl.col("resolved") == "Up").cast(pl.Int8).alias("resolved_up"),
    pl.when(
        ((pl.col("side") == "yes") & (pl.col("resolved") == "Up")) |
        ((pl.col("side") == "no")  & (pl.col("resolved") == "Down"))
    ).then(1).otherwise(0).cast(pl.Int8).alias("won"),
])

wins     = df["won"].sum()
losses   = n - wins
win_rate = wins / n
total_pnl = df["pnl_usdc"].sum()

print(f"  Wins / Losses         : {wins} / {losses}")
print(f"  Win rate              : {win_rate:.4f}  ({win_rate*100:.1f}%)")
print(f"  Total P&L             : ${total_pnl:+.2f}")
print(f"  Avg P&L per trade     : ${total_pnl/n:+.4f}")

# ── 1. BY FILL PRICE BUCKET ──
print(f"\n{'─'*70}")
print("1. WIN RATE AND EV BY FILL PRICE BUCKET")
print(f"{'─'*70}")

fp_bins = [(0.0,0.1),(0.1,0.2),(0.2,0.3),(0.3,0.4),(0.4,0.5),
           (0.5,0.6),(0.6,0.7),(0.7,0.8),(0.8,0.9),(0.9,1.0)]

print(f"\n  {'bucket':<12}  {'n':>4}  {'wr':>7}  {'be_wr':>7}  "
      f"{'edge':>8}  {'avg_pnl':>9}  {'total_pnl':>10}")

for lo, hi in fp_bins:
    sub = df.filter(
        (pl.col("fill_price") >= lo) & (pl.col("fill_price") < hi)
    )
    if len(sub) == 0:
        continue
    sub_n    = len(sub)
    sub_wr   = sub["won"].mean()
    sub_bwr  = breakeven_wr(sub["fill_price"].mean())
    sub_pnl  = sub["pnl_usdc"].mean()
    sub_tot  = sub["pnl_usdc"].sum()
    print(f"  [{lo:.1f},{hi:.1f})  {sub_n:>4}  {sub_wr:>7.4f}  {sub_bwr:>7.4f}  "
          f"{sub_wr-sub_bwr:>+8.4f}  {sub_pnl:>+9.4f}  {sub_tot:>+10.4f}")

# ── 2. BY SIDE ──
print(f"\n{'─'*70}")
print("2. WIN RATE AND EV BY SIDE (YES vs NO)")
print(f"{'─'*70}")

print(f"\n  {'side':<6}  {'n':>4}  {'wr':>7}  {'avg_fill':>9}  "
      f"{'avg_pnl':>9}  {'total_pnl':>10}")
for side in ["yes", "no"]:
    sub = df.filter(pl.col("side") == side)
    if len(sub) == 0:
        continue
    print(f"  {side:<6}  {len(sub):>4}  {sub['won'].mean():>7.4f}  "
          f"{sub['fill_price'].mean():>9.4f}  "
          f"{sub['pnl_usdc'].mean():>+9.4f}  "
          f"{sub['pnl_usdc'].sum():>+10.4f}")

# ── 3. BY TIME REMAINING AT ENTRY ──
print(f"\n{'─'*70}")
print("3. WIN RATE BY TIME REMAINING AT ENTRY")
print(f"{'─'*70}")

tr_bins = [(0,5000),(5000,10000),(10000,15000),(15000,20000),(20000,25000)]
print(f"\n  {'bin_s':<12}  {'n':>4}  {'wr':>7}  {'avg_fill':>9}  {'avg_pnl':>9}")
for lo, hi in tr_bins:
    sub = df.filter(
        (pl.col("time_remaining_ms") >= lo) &
        (pl.col("time_remaining_ms") < hi)
    )
    if len(sub) == 0:
        continue
    lo_s = lo // 1000
    hi_s = hi // 1000
    print(f"  {lo_s}s–{hi_s}s       {len(sub):>4}  {sub['won'].mean():>7.4f}  "
          f"{sub['fill_price'].mean():>9.4f}  "
          f"{sub['pnl_usdc'].mean():>+9.4f}")

# ── 4. BY LIQ RATIO AT ENTRY ──
print(f"\n{'─'*70}")
print("4. WIN RATE BY LIQUIDITY RATIO AT ENTRY")
print(f"{'─'*70}")

print(f"\n  {'ratio_bucket':<20}  {'n':>4}  {'wr':>7}  {'avg_fill':>9}  {'avg_pnl':>9}")
ratio_bins = [
    ("< 0.05",    0.0,   0.05),
    ("0.05–0.10", 0.05,  0.10),
    ("10–20",    10.0,  20.0),
    ("20–50",    20.0,  50.0),
    ("50–100",   50.0, 100.0),
    ("100+",    100.0, 9999.0),
]
for label, lo, hi in ratio_bins:
    sub = df.filter(
        (pl.col("liq_ratio_at_entry") >= lo) &
        (pl.col("liq_ratio_at_entry") < hi)
    )
    if len(sub) == 0:
        continue
    print(f"  {label:<20}  {len(sub):>4}  {sub['won'].mean():>7.4f}  "
          f"{sub['fill_price'].mean():>9.4f}  "
          f"{sub['pnl_usdc'].mean():>+9.4f}")

# ── 5. LOSS PATTERN ──
print(f"\n{'─'*70}")
print("5. LOSS PATTERN — what do losing trades have in common?")
print(f"{'─'*70}")

losses_df = df.filter(pl.col("won") == 0)
wins_df   = df.filter(pl.col("won") == 1)

print(f"\n  {'Metric':<30}  {'Losses':>12}  {'Wins':>12}")
for col, fmt in [
    ("fill_price",        ".4f"),
    ("liq_ratio_at_entry",".4f"),
    ("time_remaining_ms", ".0f"),
]:
    l_med = float(losses_df[col].median())
    w_med = float(wins_df[col].median())
    print(f"  {col:<30}  {l_med:>12{fmt}}  {w_med:>12{fmt}}")

print(f"\n  Side breakdown in losses:")
for side in ["yes", "no"]:
    n_side = (losses_df["side"] == side).sum()
    print(f"    {side}: {n_side} losses  "
          f"({n_side/len(losses_df)*100:.1f}%)")

print(f"\n  Fill price distribution of losses:")
for lo, hi in fp_bins:
    count = ((losses_df["fill_price"] >= lo) &
             (losses_df["fill_price"] < hi)).sum()
    if count > 0:
        print(f"    [{lo:.1f},{hi:.1f}): {count}")

# ── 6. STREAK ANALYSIS ──
print(f"\n{'─'*70}")
print("6. STREAK ANALYSIS — are losses clustered?")
print(f"{'─'*70}")

outcomes = df["won"].to_list()
max_loss_streak = 0
max_win_streak  = 0
cur_loss = 0
cur_win  = 0
streaks  = []

for o in outcomes:
    if o == 0:
        cur_loss += 1
        cur_win   = 0
    else:
        cur_win  += 1
        cur_loss  = 0
    max_loss_streak = max(max_loss_streak, cur_loss)
    max_win_streak  = max(max_win_streak,  cur_win)

print(f"\n  Max consecutive losses : {max_loss_streak}")
print(f"  Max consecutive wins   : {max_win_streak}")

# Run test: are losses independent?
# Compare observed loss clustering to binomial expectation
n_losses  = int((np.array(outcomes) == 0).sum())
p_loss    = n_losses / n
# Expected runs of 2+ losses by chance
exp_consec = n * p_loss ** 2
obs_consec = sum(1 for i in range(len(outcomes)-1)
                 if outcomes[i]==0 and outcomes[i+1]==0)
print(f"  Consecutive loss pairs observed  : {obs_consec}")
print(f"  Expected by chance (p={p_loss:.3f})  : {exp_consec:.1f}")
if obs_consec > exp_consec * 1.5:
    print(f"  NOTE: Losses appear more clustered than random")
else:
    print(f"  NOTE: Loss clustering is consistent with random")

print("\n" + "=" * 70)
print("ANALYSIS COMPLETE")
print("=" * 70)