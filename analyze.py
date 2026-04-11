import pandas as pd
import numpy as np
from scipy import stats

df = pd.read_csv('trades.csv')
df['won'] = (df['exit_reason'] == 'TP').astype(int)
df['hour'] = pd.to_datetime(df['timestamp']).dt.hour

features = [
    'mid', 'spread', 'abs_move', 'move_pct',
    'ask_liquidity', 'bid_liquidity', 'time_left_secs',
    'oracle_lag', 'entry_price', 'duration_ms', 'hour'
]

print(f"Total trades: {len(df)}")
print(f"TP rate: {df['won'].mean():.1%}")
print(f"Total PnL: ${df['pnl'].sum():.4f}")
print()

print("=== CORRELATION WITH PnL ===")
correlations = []
for f in features:
    r, p = stats.pearsonr(df[f], df['pnl'])
    correlations.append((f, r, p))

correlations.sort(key=lambda x: abs(x[1]), reverse=True)
for f, r, p in correlations:
    sig = "***" if p < 0.001 else "**" if p < 0.01 else "*" if p < 0.05 else ""
    print(f"  {f:<20} r={r:+.3f}  p={p:.4f} {sig}")

print()
print("=== CORRELATION WITH WIN/LOSS ===")
correlations2 = []
for f in features:
    r, p = stats.pearsonr(df[f], df['won'])
    correlations2.append((f, r, p))

correlations2.sort(key=lambda x: abs(x[1]), reverse=True)
for f, r, p in correlations2:
    sig = "***" if p < 0.001 else "**" if p < 0.01 else "*" if p < 0.05 else ""
    print(f"  {f:<20} r={r:+.3f}  p={p:.4f} {sig}")

print()
print("=== TP RATE BY HOUR ===")
hourly = df.groupby('hour').agg(
    trades=('won', 'count'),
    tp_rate=('won', 'mean'),
    pnl=('pnl', 'sum')
).sort_index()
print(hourly.to_string())

print()
print("=== TP RATE BY ABS_MOVE QUARTILE ===")
df['move_quartile'] = pd.qcut(df['abs_move'], 4, labels=['Q1','Q2','Q3','Q4'])
print(df.groupby('move_quartile').agg(
    trades=('won','count'),
    tp_rate=('won','mean'),
    pnl=('pnl','sum')
).to_string())