"""
analyze.py — What predicts market resolution direction (Up vs Down)?

Merges ALL THREE CSVs:
  - crash_context.csv  : richest columns, but only when liq_ratio is extreme
  - crash_signals.csv  : every evaluation (ratio_in_range, no_book, etc.)
  - crash_trades.csv   : ground truth resolution for traded markets

Resolution hierarchy:
  1. Trades CSV → ground truth (highest priority)
  2. Context CSV → btc_price >= strike_price at closest-to-expiry snapshot
  3. Signals CSV → yes_ask proxy (yes_ask >= 0.90 → Up, <= 0.10 → Down)

Feature hierarchy:
  1. Context CSV → full feature set (btc_distance, momentum, oracle, etc.)
  2. Signals CSV → limited features (yes_ask, no_ask, liq_ratio only)

Handles all documented logging bugs:
  - Signals CSV column shift (10 cols instead of 13 on non-traded rows)
  - Signals CSV duplicate traded rows
  - Context CSV column shift (strict=False casting)
  - Context CSV liq_ratio_max_in_window uncapped values
  - Trades CSV side/resolved case mismatch

Usage: python3 analyze.py
"""

import polars as pl
import numpy as np
from itertools import combinations
from sklearn.tree import DecisionTreeClassifier, export_text
from sklearn.feature_selection import mutual_info_classif
from sklearn.metrics import accuracy_score
from sklearn.model_selection import LeaveOneOut, cross_val_score
import warnings
warnings.filterwarnings("ignore")

TRADES_FILE  = "crash_trades.csv"
CONTEXT_FILE = "crash_context.csv"
SIGNALS_FILE = "crash_signals.csv"

def section(title):
    print(f"\n{'═'*70}")
    print(f"  {title}")
    print(f"{'═'*70}")

def subsection(title):
    print(f"\n  ── {title} {'─'*(60-len(title))}")

# ── Load and merge all three CSVs ─────────────────────────────────────────────

def load_signals():
    """Load signals CSV with column shift bug handling."""
    # Signals logging occasionally emits corrupted/concatenated lines (ragged rows).
    # We prefer dropping those lines over failing the entire analysis run.
    try:
        signals = pl.read_csv(
            SIGNALS_FILE,
            infer_schema_length=0,
        )
    except Exception:
        signals = pl.read_csv(
            SIGNALS_FILE,
            infer_schema_length=0,
            truncate_ragged_lines=True,
            ignore_errors=True,
        )

    signals = signals.with_columns([
        pl.col("fill_price").cast(pl.Float64, strict=False),
        pl.col("fill_liquidity").cast(pl.Float64, strict=False),
        pl.col("liq_ratio").cast(pl.Float64, strict=False),
        pl.col("yes_ask").cast(pl.Float64, strict=False),
        pl.col("yes_ask_liquidity").cast(pl.Float64, strict=False),
        pl.col("no_ask").cast(pl.Float64, strict=False),
        pl.col("no_ask_liquidity").cast(pl.Float64, strict=False),
        pl.col("fill_usdc").cast(pl.Float64, strict=False),
        pl.col("time_remaining_ms").cast(pl.Float64, strict=False),
    ])

    # Fix column shift bug: when reason is null, real reason is in no_ask_liquidity
    signals = signals.with_columns(
        pl.when(pl.col("reason").is_null())
          .then(pl.col("no_ask_liquidity").cast(pl.Utf8, strict=False))
          .otherwise(pl.col("reason"))
          .alias("reason_fixed")
    )

    # When reason was shifted, no_ask_liquidity contains the reason string,
    # not a number — null it out for those rows
    signals = signals.with_columns(
        pl.when(pl.col("reason").is_null())
          .then(pl.lit(None).cast(pl.Float64))
          .otherwise(pl.col("no_ask_liquidity"))
          .alias("no_ask_liquidity")
    ).drop("reason").rename({"reason_fixed": "reason"})

    # Drop duplicate traded rows — trades CSV is source of truth
    # Keep first row per market_slug per reason (dedup already_traded repeats)
    signals = signals.sort("timestamp").group_by(["market_slug", "reason"]).first()

    return signals


def load_context():
    """Load context CSV with all documented bug fixes.
    Handles both Session 4 (25 cols) and Session 5 (35 cols) formats."""
    try:
        context = pl.read_csv(CONTEXT_FILE, infer_schema_length=0)
    except Exception:
        context = pl.read_csv(
            CONTEXT_FILE,
            infer_schema_length=0,
            truncate_ragged_lines=True,
            ignore_errors=True,
        )

    # Core columns (always present)
    cast_cols = [
        pl.col("btc_price").cast(pl.Float64, strict=False),
        pl.col("strike_price").cast(pl.Float64, strict=False),
        pl.col("btc_distance_from_strike").cast(pl.Float64, strict=False),
        pl.col("btc_change_5s").cast(pl.Float64, strict=False),
        pl.col("btc_change_10s").cast(pl.Float64, strict=False),
        pl.col("oracle_price").cast(pl.Float64, strict=False),
        pl.col("oracle_lag").cast(pl.Float64, strict=False),
        pl.col("yes_ask").cast(pl.Float64, strict=False),
        pl.col("yes_bid").cast(pl.Float64, strict=False),
        pl.col("yes_mid").cast(pl.Float64, strict=False),
        pl.col("no_ask").cast(pl.Float64, strict=False),
        pl.col("no_bid").cast(pl.Float64, strict=False),
        pl.col("no_mid").cast(pl.Float64, strict=False),
        pl.col("yes_ask_liquidity").cast(pl.Float64, strict=False),
        pl.col("no_ask_liquidity").cast(pl.Float64, strict=False),
        pl.col("liq_ratio").cast(pl.Float64, strict=False),
        pl.col("liq_ratio_max_in_window").cast(pl.Float64, strict=False).clip(0, 9999),
        pl.col("flood_duration_ms").cast(pl.Float64, strict=False),
        pl.col("fill_price").cast(pl.Float64, strict=False),
        pl.col("fill_usdc").cast(pl.Float64, strict=False),
        pl.col("time_remaining_ms").cast(pl.Float64, strict=False),
    ]
    context = context.with_columns(cast_cols)

    # Session 5 columns (may not exist in older data)
    s5_cols = {
        "binance_volume_5s": pl.Float64,
        "buyer_ratio_5s": pl.Float64,
        "up_total_bid_depth": pl.Float64,
        "up_total_ask_depth": pl.Float64,
        "up_bid_levels": pl.Float64,
        "up_ask_levels": pl.Float64,
        "down_total_bid_depth": pl.Float64,
        "down_total_ask_depth": pl.Float64,
        "down_bid_levels": pl.Float64,
        "down_ask_levels": pl.Float64,
    }
    for col_name, col_type in s5_cols.items():
        if col_name in context.columns:
            context = context.with_columns(
                pl.col(col_name).cast(col_type, strict=False)
            )
        else:
            context = context.with_columns(
                pl.lit(None).cast(col_type).alias(col_name)
            )

    # Derived depth features (only meaningful when depth data exists)
    context = context.with_columns([
        # Total depth ratio: up bid depth vs down bid depth
        (pl.col("up_total_bid_depth") / (pl.col("down_total_bid_depth") + 1e-9))
          .alias("depth_bid_ratio"),
        # Ask depth imbalance: which side has more sell pressure
        (pl.col("up_total_ask_depth") / (pl.col("down_total_ask_depth") + 1e-9))
          .alias("depth_ask_ratio"),
        # Level count asymmetry for UP token
        (pl.col("up_ask_levels") - pl.col("up_bid_levels")).alias("up_level_imbalance"),
    ])

    context = context.with_columns(
        pl.col("timestamp").str.slice(11, 2).cast(pl.Int32, strict=False).alias("utc_hour")
    )
    return context


def load_trades():
    """Load trades CSV with correct win derivation."""
    trades = pl.read_csv(TRADES_FILE, infer_schema_length=0).with_columns([
        pl.col("fill_price").cast(pl.Float64, strict=False),
        pl.col("pnl_usdc").cast(pl.Float64, strict=False),
        pl.col("cost_usdc").cast(pl.Float64, strict=False),
        pl.col("liq_ratio_at_entry").cast(pl.Float64, strict=False),
        pl.col("time_remaining_ms").cast(pl.Float64, strict=False),
        pl.col("shares_bought").cast(pl.Float64, strict=False),
        pl.col("fill_liquidity").cast(pl.Float64, strict=False),
    ])
    resolved = trades.filter(pl.col("resolved").is_in(["Up", "Down"]))
    resolved = resolved.with_columns([
        pl.when(pl.col("resolved") == "Up")
          .then(pl.lit(1)).otherwise(pl.lit(0))
          .alias("resolved_up"),
        pl.when(
            ((pl.col("side") == "yes") & (pl.col("resolved") == "Up")) |
            ((pl.col("side") == "no")  & (pl.col("resolved") == "Down"))
        ).then(pl.lit(1)).otherwise(pl.lit(0)).alias("win")
    ])
    return resolved


def build_combined():
    """
    Merge all three CSVs into one market-level dataframe.

    For each market_slug we produce one row with:
      - Best available features (context > signals)
      - Best available resolution (trades > context > signals)
      - Source tags so we know where each value came from
    """
    signals = load_signals()
    context = load_context()
    trades  = load_trades()

    # ── Context — closest to expiry per market (for resolution) ──────
    ctx_resolution = (
        context
        .filter(pl.col("btc_price").is_not_null() & (pl.col("btc_price") > 0) &
                pl.col("strike_price").is_not_null() & (pl.col("strike_price") > 0))
        .sort(["market_slug", "time_remaining_ms", "timestamp"],
              descending=[False, False, True])
        .group_by("market_slug").first()
        .with_columns(
            pl.when(pl.col("btc_price") >= pl.col("strike_price"))
              .then(pl.lit(1)).otherwise(pl.lit(0))
              .alias("ctx_resolved_up")
        )
        .select(["market_slug", "ctx_resolved_up",
                 pl.col("time_remaining_ms").alias("ctx_final_tr_ms")])
    )

    # ── Context — entry-time features per market ─────────────────────
    # Prefer traded/partial_fill rows (actual entry conditions)
    ctx_traded = (
        context
        .filter(pl.col("reason").is_in(["traded", "partial_fill"]))
        .sort(["market_slug", "timestamp"])
        .group_by("market_slug").first()
    )
    ctx_other = (
        context
        .filter(~pl.col("market_slug").is_in(ctx_traded["market_slug"]))
        .sort(["market_slug", "timestamp"])
        .group_by("market_slug").first()
    )
    ctx_features = pl.concat([ctx_traded, ctx_other])
    ctx_features = ctx_features.with_columns(pl.lit("context").alias("feature_source"))

    # ── Signals — closest to expiry per market (for resolution) ──────
    sig_resolution = (
        signals
        .filter(pl.col("yes_ask").is_not_null())
        .sort(["market_slug", "time_remaining_ms", "timestamp"],
              descending=[False, False, True])
        .group_by("market_slug").first()
        .with_columns(
            pl.when(pl.col("yes_ask") >= 0.90).then(pl.lit(1))
              .when(pl.col("yes_ask") <= 0.10).then(pl.lit(0))
              .when(pl.col("yes_ask") > 0.50).then(pl.lit(1))
              .otherwise(pl.lit(0))
              .alias("sig_resolved_up"),
            (pl.col("yes_ask") - 0.5).abs().alias("sig_resolution_confidence"),
        )
        .select(["market_slug", "sig_resolved_up", "sig_resolution_confidence",
                 pl.col("time_remaining_ms").alias("sig_final_tr_ms")])
    )

    # ── Signals — entry features for signals-only markets ────────────
    sig_features = (
        signals
        .filter(~pl.col("market_slug").is_in(ctx_features["market_slug"]))
        .sort(["market_slug", "timestamp"])
        .group_by("market_slug").first()
        .with_columns(pl.lit("signals").alias("feature_source"))
    )

    sig_reasons = (
        signals
        .filter(pl.col("market_slug").is_in(sig_features["market_slug"]))
        .sort(["market_slug", "timestamp"])
        .group_by("market_slug").first()
        .select(["market_slug", pl.col("reason").alias("sig_reason")])
    )

    # ── Trades — ground truth resolution ─────────────────────────────
    trade_resolution = trades.select([
        "market_slug",
        pl.col("resolved_up").alias("trade_resolved_up"),
        "win", "side", "pnl_usdc",
        pl.col("fill_price").alias("trade_fill_price"),
    ]).rename({"side": "trade_side"})

    # ── Assemble: one row per market ─────────────────────────────────

    # Context features with all columns
    ctx_out = ctx_features.select([
        "market_slug", "yes_ask", "no_ask", "yes_ask_liquidity",
        "no_ask_liquidity", "liq_ratio", "time_remaining_ms",
        "fill_price", "feature_source", "reason",
        "btc_price", "strike_price", "btc_distance_from_strike",
        "btc_change_5s", "btc_change_10s",
        "oracle_price", "oracle_lag",
        "yes_bid", "yes_mid", "no_bid", "no_mid",
        "liq_ratio_max_in_window", "flood_duration_ms", "fill_usdc",
        "utc_hour",
        # Session 5 columns
        "binance_volume_5s", "buyer_ratio_5s",
        "up_total_bid_depth", "up_total_ask_depth",
        "up_bid_levels", "up_ask_levels",
        "down_total_bid_depth", "down_total_ask_depth",
        "down_bid_levels", "down_ask_levels",
        # Derived depth
        "depth_bid_ratio", "depth_ask_ratio", "up_level_imbalance",
    ])

    # Signals features: shared cols + nulls for context-exclusive columns
    sig_out = sig_features.select([
        "market_slug", "yes_ask", "no_ask", "yes_ask_liquidity",
        "no_ask_liquidity", "liq_ratio", "time_remaining_ms",
        "fill_price", "feature_source", "reason",
    ]).with_columns([
        pl.lit(None).cast(pl.Float64).alias("btc_price"),
        pl.lit(None).cast(pl.Float64).alias("strike_price"),
        pl.lit(None).cast(pl.Float64).alias("btc_distance_from_strike"),
        pl.lit(None).cast(pl.Float64).alias("btc_change_5s"),
        pl.lit(None).cast(pl.Float64).alias("btc_change_10s"),
        pl.lit(None).cast(pl.Float64).alias("oracle_price"),
        pl.lit(None).cast(pl.Float64).alias("oracle_lag"),
        pl.lit(None).cast(pl.Float64).alias("yes_bid"),
        pl.lit(None).cast(pl.Float64).alias("yes_mid"),
        pl.lit(None).cast(pl.Float64).alias("no_bid"),
        pl.lit(None).cast(pl.Float64).alias("no_mid"),
        pl.lit(None).cast(pl.Float64).alias("liq_ratio_max_in_window"),
        pl.lit(None).cast(pl.Float64).alias("flood_duration_ms"),
        pl.lit(None).cast(pl.Float64).alias("fill_usdc"),
        pl.lit(None).cast(pl.Int32).alias("utc_hour"),
        # Session 5 columns
        pl.lit(None).cast(pl.Float64).alias("binance_volume_5s"),
        pl.lit(None).cast(pl.Float64).alias("buyer_ratio_5s"),
        pl.lit(None).cast(pl.Float64).alias("up_total_bid_depth"),
        pl.lit(None).cast(pl.Float64).alias("up_total_ask_depth"),
        pl.lit(None).cast(pl.Float64).alias("up_bid_levels"),
        pl.lit(None).cast(pl.Float64).alias("up_ask_levels"),
        pl.lit(None).cast(pl.Float64).alias("down_total_bid_depth"),
        pl.lit(None).cast(pl.Float64).alias("down_total_ask_depth"),
        pl.lit(None).cast(pl.Float64).alias("down_bid_levels"),
        pl.lit(None).cast(pl.Float64).alias("down_ask_levels"),
        pl.lit(None).cast(pl.Float64).alias("depth_bid_ratio"),
        pl.lit(None).cast(pl.Float64).alias("depth_ask_ratio"),
        pl.lit(None).cast(pl.Float64).alias("up_level_imbalance"),
    ])

    combined = pl.concat([ctx_out, sig_out], how="diagonal_relaxed")

    # Join all resolution sources
    combined = (
        combined
        .join(ctx_resolution, on="market_slug", how="left")
        .join(sig_resolution, on="market_slug", how="left")
        .join(trade_resolution, on="market_slug", how="left")
        .join(sig_reasons, on="market_slug", how="left")
    )

    # Resolution: trades > context > signals
    combined = combined.with_columns(
        pl.when(pl.col("trade_resolved_up").is_not_null())
          .then(pl.col("trade_resolved_up"))
          .when(pl.col("ctx_resolved_up").is_not_null())
          .then(pl.col("ctx_resolved_up"))
          .when(pl.col("sig_resolved_up").is_not_null())
          .then(pl.col("sig_resolved_up"))
          .otherwise(pl.lit(None))
          .alias("resolved_up"),

        pl.when(pl.col("trade_resolved_up").is_not_null())
          .then(pl.lit("trades_csv"))
          .when(pl.col("ctx_resolved_up").is_not_null())
          .then(pl.lit("context_btc_vs_strike"))
          .when(pl.col("sig_resolved_up").is_not_null())
          .then(pl.lit("signals_yes_ask_proxy"))
          .otherwise(pl.lit("unknown"))
          .alias("resolution_source"),
    )

    # Fix reason for signals-only markets
    combined = combined.with_columns(
        pl.when(pl.col("reason").is_null() & pl.col("sig_reason").is_not_null())
          .then(pl.col("sig_reason"))
          .otherwise(pl.col("reason"))
          .alias("reason")
    )

    combined = combined.with_columns(
        pl.col("trade_resolved_up").is_not_null().alias("was_traded"),
        pl.col("btc_distance_from_strike").abs().alias("abs_btc_distance"),
    )

    # ── Derived features: volatility, acceleration, prev market ──────

    # 1. Volatility — absolute magnitude of recent price change
    combined = combined.with_columns([
        pl.col("btc_change_5s").abs().alias("btc_volatility_5s"),
        pl.col("btc_change_10s").abs().alias("btc_volatility_10s"),
    ])

    # 2. Acceleration — is momentum increasing or decreasing?
    #    btc_change_5s is the move in last 5s
    #    btc_change_10s is the move in last 10s
    #    If 5s change is larger in same direction as 10s, BTC is accelerating
    #    acceleration = btc_change_5s - (btc_change_10s / 2)
    #    Positive = speeding up in positive direction (or decelerating downward)
    combined = combined.with_columns(
        (pl.col("btc_change_5s") - pl.col("btc_change_10s") / 2.0)
          .alias("btc_acceleration")
    )

    # 3. Momentum direction aligned with position
    #    Are btc_distance and btc_change_5s pointing the same way?
    #    +1 = both positive or both negative (momentum reinforcing position)
    #    -1 = opposing (momentum fighting position)
    #     0 = either is zero/null
    combined = combined.with_columns(
        pl.when(
            (pl.col("btc_distance_from_strike") > 0) & (pl.col("btc_change_5s") > 0)
        ).then(pl.lit(1.0))
        .when(
            (pl.col("btc_distance_from_strike") < 0) & (pl.col("btc_change_5s") < 0)
        ).then(pl.lit(1.0))
        .when(
            (pl.col("btc_distance_from_strike") > 0) & (pl.col("btc_change_5s") < 0)
        ).then(pl.lit(-1.0))
        .when(
            (pl.col("btc_distance_from_strike") < 0) & (pl.col("btc_change_5s") > 0)
        ).then(pl.lit(-1.0))
        .otherwise(pl.lit(0.0))
        .alias("momentum_alignment")
    )

    # 4. Previous market resolution
    #    market_slug = btc-updown-5m-{unix_start}
    #    Previous market = slug_unix - 300
    #    Look up whether it resolved Up or Down
    combined = combined.with_columns(
        pl.col("market_slug").str.extract(r"(\d+)$").cast(pl.Int64, strict=False)
          .alias("slug_unix")
    )
    combined = combined.with_columns(
        (pl.col("slug_unix") - 300).alias("prev_slug_unix")
    )
    combined = combined.with_columns(
        (pl.lit("btc-updown-5m-") + pl.col("prev_slug_unix").cast(pl.Utf8))
          .alias("prev_market_slug")
    )

    # Build lookup: market_slug → resolved_up
    resolution_lookup = combined.select([
        "market_slug", "resolved_up"
    ]).rename({"market_slug": "prev_market_slug",
              "resolved_up": "prev_resolved_up"})

    combined = combined.join(resolution_lookup, on="prev_market_slug", how="left")

    # Streak: did the previous market resolve in the same direction as distance implies?
    # If prev resolved Up and current btc > strike, trend is continuing
    combined = combined.with_columns(
        pl.when(pl.col("prev_resolved_up").is_null())
          .then(pl.lit(None).cast(pl.Float64))
          .when(pl.col("prev_resolved_up") == 1)
          .then(pl.lit(1.0))
          .otherwise(pl.lit(0.0))
          .alias("prev_was_up")
    )

    has_resolution = combined.filter(pl.col("resolved_up").is_not_null())
    no_resolution  = combined.filter(pl.col("resolved_up").is_null())

    return has_resolution, no_resolution


# ── Feature sets ──────────────────────────────────────────────────────────────

# Available from BOTH context and signals CSVs
UNIVERSAL_FEATURES = [
    "yes_ask", "no_ask",
    "yes_ask_liquidity", "no_ask_liquidity",
    "liq_ratio",
    "time_remaining_ms",
]

# Only available from context CSV
CONTEXT_ONLY_FEATURES = [
    "btc_distance_from_strike",
    "btc_change_5s", "btc_change_10s",
    "oracle_lag",
    "yes_bid", "yes_mid", "no_bid", "no_mid",
    "liq_ratio_max_in_window", "flood_duration_ms",
]

# Causal candidates — could independently predict resolution
CAUSAL_FEATURES = [
    "btc_distance_from_strike",
    "btc_change_5s", "btc_change_10s",
    "liq_ratio",
    "time_remaining_ms",
]

# NEW: Derived features — computed from existing columns, no code change needed
DERIVED_FEATURES = [
    "btc_volatility_5s",       # abs(btc_change_5s) — magnitude not direction
    "btc_volatility_10s",      # abs(btc_change_10s)
    "btc_acceleration",        # btc_change_5s - btc_change_10s/2
    "momentum_alignment",      # +1 if distance and momentum point same way, -1 if opposing
    "prev_was_up",             # previous market resolved Up (1) or Down (0)
]

# SESSION 5: New data from Binance and orderbook depth
SESSION5_FEATURES = [
    "binance_volume_5s",       # rolling 5s trade volume (BTC quantity)
    "buyer_ratio_5s",          # fraction of buyer-initiated trades in last 5s
    "up_total_bid_depth",      # total bid depth across ALL levels (YES token)
    "up_total_ask_depth",      # total ask depth across ALL levels (YES token)
    "down_total_bid_depth",    # total bid depth across ALL levels (NO token)
    "down_total_ask_depth",    # total ask depth across ALL levels (NO token)
    "depth_bid_ratio",         # up_bid_depth / down_bid_depth
    "depth_ask_ratio",         # up_ask_depth / down_ask_depth
    "up_level_imbalance",      # up_ask_levels - up_bid_levels
]

# Combined causal + derived + session5 for testing
EXTENDED_FEATURES = CAUSAL_FEATURES + DERIVED_FEATURES + SESSION5_FEATURES

ALL_FEATURES = UNIVERSAL_FEATURES + CONTEXT_ONLY_FEATURES


def build_matrix(df, features):
    """Build numpy matrix, replacing nulls/NaNs with 0.0"""
    rows = []
    for row in df.iter_rows(named=True):
        r = []
        for f in features:
            v = row.get(f, None)
            try:
                val = float(v) if v is not None else 0.0
                r.append(val if np.isfinite(val) else 0.0)
            except:
                r.append(0.0)
        rows.append(r)
    X = np.array(rows)
    y = np.array(df["resolved_up"].to_list())
    return X, y


# ── Analysis ──────────────────────────────────────────────────────────────────

def run():
    df, no_res = build_combined()
    n = len(df)
    n_up   = int(df["resolved_up"].sum())
    n_down = n - n_up
    n_traded = int(df["was_traded"].sum())
    n_ctx  = int((df["feature_source"] == "context").sum())
    n_sig  = int((df["feature_source"] == "signals").sum())

    # ══════════════════════════════════════════════════════════════════
    section("DATASET OVERVIEW — ALL THREE CSVs MERGED")
    # ══════════════════════════════════════════════════════════════════
    print(f"  Total unique markets with resolution : {n}")
    print(f"  Resolved Up                          : {n_up}")
    print(f"  Resolved Down                        : {n_down}")
    print(f"  Base rate (Up)                       : {n_up/n:.1%}")
    print(f"")
    print(f"  Feature source breakdown:")
    print(f"    From context CSV (full features)    : {n_ctx}")
    print(f"    From signals CSV (limited features) : {n_sig}")
    print(f"    Bot traded                          : {n_traded}")
    if len(no_res) > 0:
        print(f"  Markets with no resolution (dropped)  : {len(no_res)}")

    subsection("RESOLUTION SOURCE")
    for row in (df.group_by("resolution_source")
                .agg(pl.len().alias("n"))
                .sort("n", descending=True)
                .iter_rows(named=True)):
        print(f"    {row['resolution_source']:<30} n={row['n']}")

    subsection("REASON CODE BREAKDOWN (all markets)")
    reasons = df.group_by("reason").agg([
        pl.len().alias("n"),
        pl.col("resolved_up").mean().alias("up_pct"),
        pl.col("feature_source").first().alias("source"),
    ]).sort("n", descending=True)
    for row in reasons.iter_rows(named=True):
        up_pct = row["up_pct"] if row["up_pct"] is not None else 0
        reason = row["reason"] or "(null)"
        src = row["source"] or "?"
        print(f"    {reason:<28} n={row['n']:<5} Up%={up_pct:>5.1%}  [{src}]")

    # ══════════════════════════════════════════════════════════════════
    section("VALIDATION — Resolution Accuracy by Source")
    # ══════════════════════════════════════════════════════════════════
    traded_df = df.filter(pl.col("was_traded"))

    ctx_traded = traded_df.filter(pl.col("ctx_resolved_up").is_not_null())
    if len(ctx_traded) > 0:
        ctx_match = ctx_traded.filter(
            pl.col("ctx_resolved_up") == pl.col("trade_resolved_up")
        )
        print(f"  Context (btc >= strike) vs trades CSV:")
        print(f"    Agreement: {len(ctx_match)}/{len(ctx_traded)} ({len(ctx_match)/len(ctx_traded):.1%})")

        mismatches = ctx_traded.filter(pl.col("ctx_resolved_up") != pl.col("trade_resolved_up"))
        if len(mismatches) > 0:
            print(f"    Mismatches: {len(mismatches)} (BTC crossed strike in final seconds)")
            for row in mismatches.select([
                "market_slug", "btc_distance_from_strike", "ctx_final_tr_ms"
            ]).iter_rows(named=True):
                dist = row["btc_distance_from_strike"]
                dist_str = f"{dist:+.1f}" if dist is not None else "N/A"
                tr = row["ctx_final_tr_ms"]
                tr_str = f"{tr:.0f}" if tr is not None else "N/A"
                print(f"      {row['market_slug']}  btc_dist={dist_str}  final_tr={tr_str}ms")

    sig_traded = traded_df.filter(pl.col("sig_resolved_up").is_not_null())
    if len(sig_traded) > 0:
        sig_match = sig_traded.filter(
            pl.col("sig_resolved_up") == pl.col("trade_resolved_up")
        )
        print(f"\n  Signals (yes_ask proxy) vs trades CSV:")
        print(f"    Agreement: {len(sig_match)}/{len(sig_traded)} ({len(sig_match)/len(sig_traded):.1%})")

        high_conf = sig_traded.filter(pl.col("sig_resolution_confidence") >= 0.40)
        if len(high_conf) > 0:
            hc_match = high_conf.filter(
                pl.col("sig_resolved_up") == pl.col("trade_resolved_up")
            )
            print(f"    High confidence (|yes_ask-0.5| >= 0.40): "
                  f"{len(hc_match)}/{len(high_conf)} ({len(hc_match)/len(high_conf):.1%})")

        low_conf = sig_traded.filter(pl.col("sig_resolution_confidence") < 0.40)
        if len(low_conf) > 0:
            lc_match = low_conf.filter(
                pl.col("sig_resolved_up") == pl.col("trade_resolved_up")
            )
            print(f"    Low confidence  (|yes_ask-0.5| <  0.40): "
                  f"{len(lc_match)}/{len(low_conf)} ({len(lc_match)/len(low_conf):.1%})")

    # ══════════════════════════════════════════════════════════════════
    section("UNIVERSAL FEATURES MI — All {} Markets".format(n))
    # ══════════════════════════════════════════════════════════════════
    print("  Features available for ALL markets (context + signals-only).")
    print()

    X_uni, y = build_matrix(df, UNIVERSAL_FEATURES)
    mi_uni = mutual_info_classif(X_uni, y, random_state=42, n_neighbors=3)
    mi_uni_pairs = sorted(zip(UNIVERSAL_FEATURES, mi_uni), key=lambda x: x[1], reverse=True)

    print(f"  {'Variable':<30} {'MI Score':>10}")
    print(f"  {'-'*42}")
    for feat, score in mi_uni_pairs:
        bar = "█" * int(score * 40)
        sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
        print(f"  {feat:<30} {score:>10.4f}  {sig} {bar}")

    # ══════════════════════════════════════════════════════════════════
    section("FULL FEATURES MI — Context Markets Only (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    print("  Full feature set — only markets with context CSV data.")
    print()

    df_ctx = df.filter(pl.col("feature_source") == "context")
    X_full, y_ctx = build_matrix(df_ctx, ALL_FEATURES)
    mi_full = mutual_info_classif(X_full, y_ctx, random_state=42, n_neighbors=3)
    mi_full_pairs = sorted(zip(ALL_FEATURES, mi_full), key=lambda x: x[1], reverse=True)

    def category(feat):
        if feat in CAUSAL_FEATURES: return "CAUSAL"
        if feat in ["yes_ask", "yes_bid", "yes_mid", "no_ask", "no_bid", "no_mid"]:
            return "OB_PROXY"
        if feat in ["yes_ask_liquidity", "no_ask_liquidity", "liq_ratio_max_in_window",
                     "flood_duration_ms"]: return "LIQUIDITY"
        if feat in SESSION5_FEATURES: return "SESSION5"
        if feat in DERIVED_FEATURES: return "DERIVED"
        return "OTHER"

    print(f"  {'Rank':<5} {'Variable':<30} {'MI Score':>10} {'Category':<12}")
    print(f"  {'-'*60}")
    for i, (feat, score) in enumerate(mi_full_pairs, 1):
        cat = category(feat)
        sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
        bar = "█" * int(score * 40)
        print(f"  {i:<5} {feat:<30} {score:>10.4f} {cat:<12} {sig} {bar}")

    # ══════════════════════════════════════════════════════════════════
    section("CAUSAL FEATURES — Context Markets (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    X_causal, y_ctx = build_matrix(df_ctx, CAUSAL_FEATURES)
    mi_causal = mutual_info_classif(X_causal, y_ctx, random_state=42, n_neighbors=3)
    mi_causal_pairs = sorted(zip(CAUSAL_FEATURES, mi_causal), key=lambda x: x[1], reverse=True)

    print(f"  {'Variable':<30} {'MI Score':>10}")
    print(f"  {'-'*42}")
    for feat, score in mi_causal_pairs:
        bar = "█" * int(score * 40)
        print(f"  {feat:<30} {score:>10.4f}  {bar}")

    # ══════════════════════════════════════════════════════════════════
    section("DERIVED FEATURES — New Variables (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    print("  Computed from existing columns. Testing if they carry new information.")
    print("  btc_volatility_5s    = |btc_change_5s|  (magnitude, not direction)")
    print("  btc_volatility_10s   = |btc_change_10s|")
    print("  btc_acceleration     = btc_change_5s - btc_change_10s/2")
    print("  momentum_alignment   = +1 if distance & momentum same dir, -1 if opposing")
    print("  prev_was_up          = previous market resolved Up (1) or Down (0)")
    print()

    X_derived, _ = build_matrix(df_ctx, DERIVED_FEATURES)
    mi_derived = mutual_info_classif(X_derived, y_ctx, random_state=42, n_neighbors=3)
    mi_derived_pairs = sorted(zip(DERIVED_FEATURES, mi_derived), key=lambda x: x[1], reverse=True)

    print(f"  {'Variable':<30} {'MI Score':>10}")
    print(f"  {'-'*42}")
    for feat, score in mi_derived_pairs:
        bar = "█" * int(score * 40)
        sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
        print(f"  {feat:<30} {score:>10.4f}  {sig} {bar}")

    # Coverage check: how many markets have prev_was_up data?
    prev_coverage = df_ctx.filter(pl.col("prev_was_up").is_not_null())
    print(f"\n  prev_was_up coverage: {len(prev_coverage)}/{n_ctx} markets "
          f"({len(prev_coverage)/n_ctx:.1%})")

    # ══════════════════════════════════════════════════════════════════
    section("SESSION 5 FEATURES — Binance Volume + Orderbook Depth (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    print("  New data captured in Session 5:")
    print("  binance_volume_5s    = rolling 5s BTC trade volume")
    print("  buyer_ratio_5s       = fraction buyer-initiated trades in 5s")
    print("  up/down depth        = total bid/ask depth across ALL book levels")
    print("  depth_bid/ask_ratio  = depth asymmetry between UP and DOWN tokens")
    print("  up_level_imbalance   = ask_levels - bid_levels for UP token")
    print()

    # Check if Session 5 data actually exists (non-null)
    s5_coverage = df_ctx.filter(
        pl.col("binance_volume_5s").is_not_null() &
        (pl.col("binance_volume_5s") != 0)
    )
    print(f"  Session 5 data coverage: {len(s5_coverage)}/{n_ctx} markets "
          f"({len(s5_coverage)/n_ctx:.1%})")

    if len(s5_coverage) >= 10:
        X_s5, y_s5 = build_matrix(
            df_ctx.filter(pl.col("binance_volume_5s").is_not_null()),
            SESSION5_FEATURES
        )
        mi_s5 = mutual_info_classif(X_s5, y_s5, random_state=42, n_neighbors=3)
        mi_s5_pairs = sorted(zip(SESSION5_FEATURES, mi_s5), key=lambda x: x[1], reverse=True)

        print(f"\n  {'Variable':<30} {'MI Score':>10}")
        print(f"  {'-'*42}")
        for feat, score in mi_s5_pairs:
            bar = "█" * int(score * 40)
            sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
            print(f"  {feat:<30} {score:>10.4f}  {sig} {bar}")
    else:
        print(f"\n  Insufficient Session 5 data — need trades with new columns populated.")
        print(f"  (This is expected when running on Session 4 data)")

    # ══════════════════════════════════════════════════════════════════
    section("EXTENDED FEATURES — Causal + Derived + Session5 (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    print("  All causal + derived + session5 features ranked together.")
    print()

    X_ext, _ = build_matrix(df_ctx, EXTENDED_FEATURES)
    mi_ext = mutual_info_classif(X_ext, y_ctx, random_state=42, n_neighbors=3)
    mi_ext_pairs = sorted(zip(EXTENDED_FEATURES, mi_ext), key=lambda x: x[1], reverse=True)

    print(f"  {'Rank':<5} {'Variable':<30} {'MI Score':>10} {'Type'}")
    print(f"  {'-'*55}")
    for i, (feat, score) in enumerate(mi_ext_pairs, 1):
        if feat in SESSION5_FEATURES:
            ftype = "S5 NEW"
        elif feat in DERIVED_FEATURES:
            ftype = "derived"
        else:
            ftype = "original"
        sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
        bar = "█" * int(score * 40)
        print(f"  {i:<5} {feat:<30} {score:>10.4f} {ftype:<10} {sig} {bar}")

    # ══════════════════════════════════════════════════════════════════
    section("DEAD ZONE BREAKERS — Derived Features in |dist| < $20 Only")
    # ══════════════════════════════════════════════════════════════════
    print("  Testing ALL features specifically inside the dead zone (|btc_dist| < $20)")
    print("  where btc_distance alone fails. Can any derived feature crack it?")
    print()

    btc_dist_idx = CAUSAL_FEATURES.index("btc_distance_from_strike")
    btc_dist_vals = X_causal[:, btc_dist_idx]
    abs_dist_vals = np.abs(btc_dist_vals)

    dead_zone_mask = abs_dist_vals < 20.0
    n_dz = dead_zone_mask.sum()
    if n_dz >= 10:
        X_dz = build_matrix(
            df_ctx.with_row_index("_idx").filter(
                pl.col("_idx").is_in(list(np.where(dead_zone_mask)[0]))
            ).drop("_idx"),
            EXTENDED_FEATURES
        )[0]
        y_dz = y_ctx[dead_zone_mask]
        n_dz_up = int(y_dz.sum())
        n_dz_down = int(n_dz - n_dz_up)

        print(f"  Dead zone: n={n_dz}  Up={n_dz_up} Down={n_dz_down}  Up%={n_dz_up/n_dz:.1%}")
        print()

        if n_dz_up > 0 and n_dz_down > 0:
            mi_dz = mutual_info_classif(X_dz, y_dz, random_state=42,
                                       n_neighbors=min(3, min(n_dz_up, n_dz_down)))
            mi_dz_pairs = sorted(zip(EXTENDED_FEATURES, mi_dz), key=lambda x: x[1], reverse=True)

            print(f"  {'Variable':<30} {'MI Score':>10} {'Signal?'}")
            print(f"  {'-'*50}")
            for feat, score in mi_dz_pairs:
                ftype = " [S5]" if feat in SESSION5_FEATURES else (" [NEW]" if feat in DERIVED_FEATURES else "")
                sig = "★ ZONE BREAKER" if score > 0.10 else ("~ weak" if score > 0.02 else "✗ dead")
                print(f"  {feat:<30} {score:>10.4f}  {sig}{ftype}")

            # Pairwise inside dead zone — extended features
            print(f"\n  Top pairs inside dead zone (LOO CV):")
            dz_pair_results = []
            base_dz = max(n_dz_up/n_dz, n_dz_down/n_dz)

            # Test top-MI features in pairs
            top_dz_feats = [f for f, s in mi_dz_pairs if s > 0.01][:6]
            if len(top_dz_feats) >= 2:
                for f1, f2 in combinations(top_dz_feats, 2):
                    idx1 = EXTENDED_FEATURES.index(f1)
                    idx2 = EXTENDED_FEATURES.index(f2)
                    X_pair = X_dz[:, [idx1, idx2]]
                    t = DecisionTreeClassifier(max_depth=2, min_samples_leaf=2, random_state=42)
                    if n_dz <= 200:
                        scores = cross_val_score(t, X_pair, y_dz, cv=LeaveOneOut(), scoring="accuracy")
                    else:
                        scores = cross_val_score(t, X_pair, y_dz, cv=10, scoring="accuracy")
                    dz_pair_results.append((f1, f2, scores.mean()))

                dz_pair_results.sort(key=lambda x: x[2], reverse=True)
                print(f"  {'Var 1':<28} {'Var 2':<28} {'CV Acc':>8}")
                print(f"  {'-'*66}")
                for f1, f2, acc in dz_pair_results[:8]:
                    flag = " ★" if dz_pair_results and acc == dz_pair_results[0][2] else ""
                    print(f"  {f1:<28} {f2:<28} {acc:>7.1%}{flag}")
                print(f"\n  Dead zone base rate: {base_dz:.1%}")
    else:
        print(f"  Dead zone too small (n={n_dz}) for analysis.")

    # ══════════════════════════════════════════════════════════════════
    section("PREV MARKET ANALYSIS — Does Trend Persist Across Windows?")
    # ══════════════════════════════════════════════════════════════════
    prev_df = df_ctx.filter(pl.col("prev_was_up").is_not_null())
    n_prev = len(prev_df)
    if n_prev >= 20:
        print(f"  Markets with previous market data: {n_prev}")
        print()

        # When prev resolved Up, how often does current resolve Up?
        prev_up = prev_df.filter(pl.col("prev_was_up") == 1.0)
        prev_down = prev_df.filter(pl.col("prev_was_up") == 0.0)

        if len(prev_up) > 0:
            up_then_up = prev_up["resolved_up"].mean()
            print(f"  Prev=Up   (n={len(prev_up)}):  current Up%={up_then_up:.1%}")
        if len(prev_down) > 0:
            down_then_up = prev_down["resolved_up"].mean()
            print(f"  Prev=Down (n={len(prev_down)}):  current Up%={down_then_up:.1%}")

        if len(prev_up) > 0 and len(prev_down) > 0:
            diff = up_then_up - down_then_up
            direction = "CONTINUATION" if diff > 0 else "REVERSAL" if diff < 0 else "NEUTRAL"
            print(f"\n  Pattern: {direction} (diff={diff:+.1%})")
            print(f"  If continuation > 10%, prev market outcome predicts current direction.")
            print(f"  If reversal, mean reversion dominates over trend persistence.")

        # Dead zone specifically
        prev_dz = prev_df.filter(pl.col("abs_btc_distance") < 20)
        n_prev_dz = len(prev_dz)
        if n_prev_dz >= 10:
            prev_up_dz = prev_dz.filter(pl.col("prev_was_up") == 1.0)
            prev_down_dz = prev_dz.filter(pl.col("prev_was_up") == 0.0)
            print(f"\n  In dead zone (|dist|<$20) specifically:")
            if len(prev_up_dz) > 0:
                print(f"    Prev=Up   (n={len(prev_up_dz)}):  current Up%={prev_up_dz['resolved_up'].mean():.1%}")
            if len(prev_down_dz) > 0:
                print(f"    Prev=Down (n={len(prev_down_dz)}):  current Up%={prev_down_dz['resolved_up'].mean():.1%}")
    else:
        print(f"  Too few markets with previous market data ({n_prev}) for analysis.")

    # ══════════════════════════════════════════════════════════════════
    section("CONDITIONAL MI — Independent Signal After Controlling btc_distance")
    # ══════════════════════════════════════════════════════════════════
    print("  Splits context markets by btc_distance bucket, measures MI within each.")
    print()

    btc_dist_idx = CAUSAL_FEATURES.index("btc_distance_from_strike")
    btc_dist_vals = X_causal[:, btc_dist_idx]
    p33 = np.percentile(btc_dist_vals, 33)
    p67 = np.percentile(btc_dist_vals, 67)

    for label, mask in [("BTC BELOW strike (dist<p33)", btc_dist_vals <= p33),
                        ("BTC NEAR strike (p33<dist<p67)", (btc_dist_vals > p33) & (btc_dist_vals <= p67)),
                        ("BTC ABOVE strike (dist>p67)", btc_dist_vals > p67)]:
        n_bucket = mask.sum()
        if n_bucket < 5:
            print(f"  {label}: n={n_bucket} — too small")
            continue

        X_sub = X_causal[mask]
        y_sub = y_ctx[mask]
        n_up_sub = int(y_sub.sum())
        n_down_sub = int(n_bucket - n_up_sub)

        print(f"  {label}  n={n_bucket}  Up={n_up_sub} Down={n_down_sub}  Up%={n_up_sub/n_bucket:.1%}")

        if n_up_sub == 0 or n_down_sub == 0:
            print(f"    → All same class — resolution is certain here")
        else:
            test_feats = [f for f in EXTENDED_FEATURES if f != "btc_distance_from_strike"]
            X_test = build_matrix(
                df_ctx.with_row_index("_idx").filter(
                    pl.col("_idx").is_in(list(np.where(mask)[0]))
                ).drop("_idx"),
                test_feats
            )[0]
            try:
                mi_sub = mutual_info_classif(X_test, y_sub, random_state=42,
                                            n_neighbors=min(3, min(n_up_sub, n_down_sub)))
                for feat, score in sorted(zip(test_feats, mi_sub), key=lambda x: x[1], reverse=True):
                    ftype = " [S5]" if feat in SESSION5_FEATURES else (" [NEW]" if feat in DERIVED_FEATURES else "")
                    flag = "← INDEPENDENT" if score > 0.05 else ""
                    print(f"    {feat:<30} MI={score:.4f} {flag}{ftype}")
            except:
                print(f"    → MI computation failed (too few samples in minority class)")
        print()

    # ══════════════════════════════════════════════════════════════════
    section("DEAD ZONE — btc_distance Prediction Accuracy (context markets)")
    # ══════════════════════════════════════════════════════════════════
    abs_dist = np.abs(btc_dist_vals)
    thresholds = [0, 2, 5, 10, 20, 50, 100, 500, np.inf]

    print(f"  {'|btc_dist| range':<25} {'n':>5} {'Up%':>8} {'Accuracy':>10} {'Zone'}")
    print(f"  {'-'*60}")

    for i in range(len(thresholds)-1):
        lo, hi = thresholds[i], thresholds[i+1]
        mask = (abs_dist >= lo) & (abs_dist < hi)
        n_b = mask.sum()
        if n_b == 0: continue
        y_b = y_ctx[mask]
        btc_d = btc_dist_vals[mask]
        up_pct = y_b.mean()
        pred = (btc_d > 0).astype(int)
        acc = (pred == y_b).mean()
        hi_str = f"{hi:.0f}" if hi != np.inf else "∞"
        zone = "DEAD ZONE" if acc < 0.65 else ("marginal" if acc < 0.80 else "strong")
        print(f"  ${lo:.0f} – ${hi_str:<18} {n_b:>5} {up_pct:>7.1%} {acc:>9.1%}  {zone}")

    # ══════════════════════════════════════════════════════════════════
    section("DECISION TREE — LOO CV (context markets, causal features)")
    # ══════════════════════════════════════════════════════════════════

    for depth in [1, 2, 3]:
        tree = DecisionTreeClassifier(max_depth=depth, min_samples_leaf=2, random_state=42)
        if n_ctx <= 200:
            scores = cross_val_score(tree, X_causal, y_ctx, cv=LeaveOneOut(), scoring="accuracy")
        else:
            scores = cross_val_score(tree, X_causal, y_ctx, cv=10, scoring="accuracy")
        cv_acc = scores.mean()
        tree.fit(X_causal, y_ctx)
        train_acc = accuracy_score(y_ctx, tree.predict(X_causal))
        cv_type = "LOO" if n_ctx <= 200 else "10-fold"
        overfit = " ← overfit!" if train_acc - cv_acc > 0.15 else ""
        print(f"  Depth {depth}: train={train_acc:.1%}  {cv_type} CV={cv_acc:.1%}{overfit}")

    best_tree = DecisionTreeClassifier(max_depth=2, min_samples_leaf=2, random_state=42)
    best_tree.fit(X_causal, y_ctx)
    print(f"\n  Tree structure (depth=2):")
    for line in export_text(best_tree, feature_names=CAUSAL_FEATURES, max_depth=2).split("\n"):
        if line.strip():
            print(f"    {line}")

    print(f"\n  Feature importance:")
    for feat, imp in sorted(zip(CAUSAL_FEATURES, best_tree.feature_importances_),
                            key=lambda x: x[1], reverse=True):
        if imp > 0:
            bar = "█" * int(imp * 30)
            print(f"    {feat:<30} {imp:.4f}  {bar}")

    # ══════════════════════════════════════════════════════════════════
    section("DECISION TREE — Extended Features LOO CV (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    print("  Same tree analysis but with derived features included.")
    print()

    X_ext, _ = build_matrix(df_ctx, EXTENDED_FEATURES)

    for depth in [1, 2, 3]:
        tree = DecisionTreeClassifier(max_depth=depth, min_samples_leaf=2, random_state=42)
        if n_ctx <= 200:
            scores = cross_val_score(tree, X_ext, y_ctx, cv=LeaveOneOut(), scoring="accuracy")
        else:
            scores = cross_val_score(tree, X_ext, y_ctx, cv=10, scoring="accuracy")
        cv_acc = scores.mean()
        tree.fit(X_ext, y_ctx)
        train_acc = accuracy_score(y_ctx, tree.predict(X_ext))
        cv_type = "LOO" if n_ctx <= 200 else "10-fold"
        overfit = " ← overfit!" if train_acc - cv_acc > 0.15 else ""
        print(f"  Depth {depth}: train={train_acc:.1%}  {cv_type} CV={cv_acc:.1%}{overfit}")

    best_ext_tree = DecisionTreeClassifier(max_depth=2, min_samples_leaf=2, random_state=42)
    best_ext_tree.fit(X_ext, y_ctx)
    print(f"\n  Tree structure (depth=2, extended):")
    for line in export_text(best_ext_tree, feature_names=EXTENDED_FEATURES, max_depth=2).split("\n"):
        if line.strip():
            print(f"    {line}")

    print(f"\n  Feature importance (extended):")
    for feat, imp in sorted(zip(EXTENDED_FEATURES, best_ext_tree.feature_importances_),
                            key=lambda x: x[1], reverse=True):
        if imp > 0:
            ftype = " [S5]" if feat in SESSION5_FEATURES else (" [NEW]" if feat in DERIVED_FEATURES else "")
            bar = "█" * int(imp * 30)
            print(f"    {feat:<30} {imp:.4f}  {bar}{ftype}")

    # ══════════════════════════════════════════════════════════════════
    section("PAIRWISE — Causal Features, LOO CV (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    pair_results = []
    base_rate_ctx = max(int(df_ctx["resolved_up"].sum())/n_ctx,
                        1 - int(df_ctx["resolved_up"].sum())/n_ctx)

    for f1, f2 in combinations(CAUSAL_FEATURES, 2):
        idx1 = CAUSAL_FEATURES.index(f1)
        idx2 = CAUSAL_FEATURES.index(f2)
        X_pair = X_causal[:, [idx1, idx2]]
        t = DecisionTreeClassifier(max_depth=2, min_samples_leaf=2, random_state=42)
        if n_ctx <= 200:
            scores = cross_val_score(t, X_pair, y_ctx, cv=LeaveOneOut(), scoring="accuracy")
        else:
            scores = cross_val_score(t, X_pair, y_ctx, cv=10, scoring="accuracy")
        pair_results.append((f1, f2, scores.mean()))

    pair_results.sort(key=lambda x: x[2], reverse=True)

    print(f"  {'Var 1':<28} {'Var 2':<28} {'CV Acc':>8} {'vs Base':>8}")
    print(f"  {'-'*74}")
    for f1, f2, acc in pair_results[:10]:
        lift = acc - base_rate_ctx
        flag = " ★" if acc == pair_results[0][2] else ""
        print(f"  {f1:<28} {f2:<28} {acc:>7.1%} {lift:>+7.1%}{flag}")
    print(f"\n  Base rate (context markets): {base_rate_ctx:.1%}")

    # ══════════════════════════════════════════════════════════════════
    section("PAIRWISE — Extended Features, LOO CV (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    print("  Includes derived features. Do any new combos beat the best causal pair?")
    print()

    ext_pair_results = []
    for f1, f2 in combinations(EXTENDED_FEATURES, 2):
        idx1 = EXTENDED_FEATURES.index(f1)
        idx2 = EXTENDED_FEATURES.index(f2)
        X_pair = X_ext[:, [idx1, idx2]]
        t = DecisionTreeClassifier(max_depth=2, min_samples_leaf=2, random_state=42)
        if n_ctx <= 200:
            scores = cross_val_score(t, X_pair, y_ctx, cv=LeaveOneOut(), scoring="accuracy")
        else:
            scores = cross_val_score(t, X_pair, y_ctx, cv=10, scoring="accuracy")
        ext_pair_results.append((f1, f2, scores.mean()))

    ext_pair_results.sort(key=lambda x: x[2], reverse=True)

    print(f"  {'Var 1':<28} {'Var 2':<28} {'CV Acc':>8} {'New?'}")
    print(f"  {'-'*74}")
    for f1, f2, acc in ext_pair_results[:15]:
        has_new = "★ S5" if (f1 in SESSION5_FEATURES or f2 in SESSION5_FEATURES) else (
                  "★ NEW" if (f1 in DERIVED_FEATURES or f2 in DERIVED_FEATURES) else "")
        flag = " ← best" if acc == ext_pair_results[0][2] else ""
        print(f"  {f1:<28} {f2:<28} {acc:>7.1%}  {has_new}{flag}")
    print(f"\n  Base rate: {base_rate_ctx:.1%}")

    # Compare best causal vs best extended
    best_causal = pair_results[0][2] if pair_results else 0
    best_ext = ext_pair_results[0][2] if ext_pair_results else 0
    if best_ext > best_causal:
        print(f"\n  ★ Extended best ({ext_pair_results[0][0]} + {ext_pair_results[0][1]}: "
              f"{best_ext:.1%}) beats causal best ({best_causal:.1%})")
    else:
        print(f"\n  No derived feature pair beats the best causal pair ({best_causal:.1%})")

    # ══════════════════════════════════════════════════════════════════
    section("SIMPLE RULE — btc_distance > 0 → Up")
    # ══════════════════════════════════════════════════════════════════
    simple_pred = (btc_dist_vals > 0).astype(int)
    simple_acc = (simple_pred == y_ctx).mean()
    n_at_strike = (btc_dist_vals == 0).sum()

    print(f"  Accuracy (context markets): {simple_acc:.1%} ({int(simple_acc*n_ctx)}/{n_ctx})")
    print(f"  Markets exactly at strike : {n_at_strike}")
    print()
    for label, mask in [("BTC above strike", btc_dist_vals > 0),
                        ("BTC below strike", btc_dist_vals < 0),
                        ("BTC at strike", btc_dist_vals == 0)]:
        cnt = mask.sum()
        if cnt > 0:
            print(f"  {label:<20}: n={cnt:<4}  resolved Up: {y_ctx[mask].mean():.1%}")

    # ══════════════════════════════════════════════════════════════════
    section("BOT ALIGNMENT — Traded Markets (n={})".format(n_traded))
    # ══════════════════════════════════════════════════════════════════
    traded = df.filter(pl.col("was_traded") & pl.col("trade_side").is_not_null())
    n_t = len(traded)

    if n_t > 0:
        aligned = misaligned = no_dist = 0
        for row in traded.iter_rows(named=True):
            dist = row.get("btc_distance_from_strike")
            side = row.get("trade_side", "")
            if dist is None or not np.isfinite(dist):
                no_dist += 1
                continue
            if (dist > 0 and side == "yes") or (dist < 0 and side == "no"):
                aligned += 1
            else:
                misaligned += 1

        denom = aligned + misaligned
        if denom > 0:
            print(f"  Aligned (bot agrees with btc_distance) : {aligned}/{denom} ({aligned/denom:.1%})")
            print(f"  Misaligned (bot fights btc_distance)   : {misaligned}/{denom} ({misaligned/denom:.1%})")
        if no_dist > 0:
            print(f"  No btc_distance available              : {no_dist}")

        for side_label, side_val in [("YES", "yes"), ("NO", "no")]:
            side_df = traded.filter(pl.col("trade_side") == side_val)
            if len(side_df) == 0: continue
            side_aligned = sum(1 for r in side_df.iter_rows(named=True)
                             if r.get("btc_distance_from_strike") is not None
                             and np.isfinite(r["btc_distance_from_strike"])
                             and ((r["btc_distance_from_strike"] > 0 and side_val == "yes") or
                                  (r["btc_distance_from_strike"] < 0 and side_val == "no")))
            side_total = sum(1 for r in side_df.iter_rows(named=True)
                           if r.get("btc_distance_from_strike") is not None
                           and np.isfinite(r["btc_distance_from_strike"]))
            if side_total > 0:
                print(f"  {side_label} trades: {side_aligned}/{side_total} aligned ({side_aligned/side_total:.1%})")

    # ══════════════════════════════════════════════════════════════════
    section("REASON CODE RESOLUTION — Filter Effectiveness")
    # ══════════════════════════════════════════════════════════════════
    print("  Up% by reason code — is any filter throwing away good markets?")
    print()
    for row in (df.group_by("reason")
                .agg([
                    pl.len().alias("n"),
                    pl.col("resolved_up").mean().alias("up_pct"),
                    pl.col("btc_distance_from_strike").mean().alias("avg_dist"),
                    pl.col("btc_distance_from_strike").std().alias("std_dist"),
                    pl.col("feature_source").first().alias("source"),
                ])
                .sort("n", descending=True)
                .iter_rows(named=True)):
        up_pct = row["up_pct"] if row["up_pct"] is not None else 0
        reason = row["reason"] or "(null)"
        avg_d = row["avg_dist"]
        std_d = row["std_dist"]
        dist_str = f"btc_dist={avg_d:>+7.1f}±{std_d:.0f}" if avg_d is not None and std_d is not None else "btc_dist=N/A"
        print(f"  {reason:<28} n={row['n']:<5} Up%={up_pct:>5.1%}  {dist_str}  [{row['source']}]")

    # ══════════════════════════════════════════════════════════════════
    section("SIGNALS-ONLY MARKETS — What Are We Missing?")
    # ══════════════════════════════════════════════════════════════════
    sig_only = df.filter(pl.col("feature_source") == "signals")
    n_sig_only = len(sig_only)

    if n_sig_only > 0:
        print(f"  Markets only in signals CSV (no context data): {n_sig_only}")
        print()
        for row in (sig_only.group_by("reason")
                    .agg([
                        pl.len().alias("n"),
                        pl.col("resolved_up").mean().alias("up_pct"),
                        pl.col("resolution_source").first().alias("res_source"),
                    ])
                    .sort("n", descending=True)
                    .iter_rows(named=True)):
            up_pct = row["up_pct"] if row["up_pct"] is not None else 0
            reason = row["reason"] or "(null)"
            print(f"    {reason:<28} n={row['n']:<5} Up%={up_pct:>5.1%}  resolved via: {row['res_source']}")

        print(f"\n  These markets lack btc_distance, momentum, oracle data.")
        print(f"  Only yes_ask/no_ask/liq_ratio available for prediction.")
        print(f"  Resolution via yes_ask proxy — lower confidence near 0.50.")
    else:
        print(f"  No signals-only markets — context CSV covered everything.")

    # ══════════════════════════════════════════════════════════════════
    section("SESSION 5 DIRECTIONALITY CHECK")
    # ══════════════════════════════════════════════════════════════════
    traded = df.filter(pl.col("was_traded") & pl.col("trade_side").is_not_null())
    n_t = len(traded)
    if n_t > 0:
        print("  Did the directionality fix work? Bot should now ALIGN with btc_distance.")
        print()
        aligned = misaligned = no_dist = 0
        for row in traded.iter_rows(named=True):
            dist = row.get("btc_distance_from_strike")
            side = row.get("trade_side", "")
            if dist is None or not np.isfinite(dist):
                no_dist += 1
                continue
            if (dist > 0 and side == "yes") or (dist < 0 and side == "no"):
                aligned += 1
            else:
                misaligned += 1
        denom = aligned + misaligned
        if denom > 0:
            pct = aligned/denom
            print(f"  Aligned   : {aligned}/{denom} ({pct:.1%})")
            print(f"  Misaligned: {misaligned}/{denom} ({1-pct:.1%})")
            if pct > 0.70:
                print(f"  ✓ Directionality fix confirmed — bot now aligns with btc_distance")
            elif pct < 0.30:
                print(f"  ✗ STILL INVERTED — side selection logic may be wrong")
            else:
                print(f"  ~ Mixed — check dead zone markets (btc_distance ≈ 0)")

    # ══════════════════════════════════════════════════════════════════
    section("SUMMARY")
    # ══════════════════════════════════════════════════════════════════
    print(f"  Total markets analyzed: {n}")
    print(f"    Context CSV (full features): {n_ctx}")
    print(f"    Signals CSV (limited)      : {n_sig}")
    print(f"    Bot traded                 : {n_traded}")
    print()
    print(f"  Top causal predictors (context markets):")
    for i, (feat, score) in enumerate(mi_causal_pairs[:5], 1):
        print(f"    {i}. {feat:<30} MI={score:.4f}")
    print()
    print(f"  Top derived features:")
    for i, (feat, score) in enumerate(mi_derived_pairs[:5], 1):
        sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
        print(f"    {i}. {feat:<30} MI={score:.4f} {sig}")
    if 'mi_s5_pairs' in dir():
        print(f"\n  Top Session 5 features:")
        for i, (feat, score) in enumerate(mi_s5_pairs[:5], 1):
            sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
            print(f"    {i}. {feat:<30} MI={score:.4f} {sig}")
    print()
    if pair_results:
        print(f"  Best causal pair (LOO CV): {pair_results[0][0]} + {pair_results[0][1]}")
        print(f"    Accuracy: {pair_results[0][2]:.1%}  (base: {base_rate_ctx:.1%})")
    if ext_pair_results:
        print(f"  Best extended pair (LOO CV): {ext_pair_results[0][0]} + {ext_pair_results[0][1]}")
        print(f"    Accuracy: {ext_pair_results[0][2]:.1%}")
    print(f"  Simple btc_dist > 0 rule: {simple_acc:.1%}")
    print()

    if n < 100:
        print(f"  ⚠ n={n} — below 100-market threshold.")
    elif n < 500:
        print(f"  ◉ n={n} — preliminary evidence range.")
    else:
        print(f"  ✓ n={n} — evidence-grade sample.")


if __name__ == "__main__":
    run()