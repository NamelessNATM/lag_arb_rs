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

from __future__ import annotations

import csv
import os
import sys
import tempfile
from collections import Counter
from typing import Literal, Optional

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

# ── crash_context.csv schema (must match src/crash_arb.rs header) ─────────────
SESSION4_NUM_FIELDS = 25
SESSION5_NUM_FIELDS = 35
REASON_COL_IDX = 3
SLUG_COL_IDX = 1

SESSION5_COLUMNS = (
    "timestamp",
    "market_slug",
    "time_remaining_ms",
    "reason",
    "btc_price",
    "strike_price",
    "btc_distance_from_strike",
    "btc_change_5s",
    "btc_change_10s",
    "oracle_price",
    "oracle_lag",
    "yes_ask",
    "yes_bid",
    "yes_mid",
    "no_ask",
    "no_bid",
    "no_mid",
    "yes_ask_liquidity",
    "no_ask_liquidity",
    "liq_ratio",
    "liq_ratio_max_in_window",
    "flood_duration_ms",
    "side",
    "fill_price",
    "fill_usdc",
    "binance_volume_5s",
    "buyer_ratio_5s",
    "up_total_bid_depth",
    "up_total_ask_depth",
    "up_bid_levels",
    "up_ask_levels",
    "down_total_bid_depth",
    "down_total_ask_depth",
    "down_bid_levels",
    "down_ask_levels",
)

# Rows where the strategy evaluated entry against actual book state: two executed
# trades; four entry attempts blocked by book conditions (price cap, stale quote,
# thin liquidity, ask outside valid range). All six are decision-relevant snapshots.
ENTRY_SIGNAL_REASONS = frozenset(
    {
        "traded",
        "partial_fill",
        "above_price_cap",
        "signal_stale",
        "insufficient_liquidity",
        "price_out_of_range",
    }
)

ContextReduction = Literal["entry_signal_first", "min_positive_time_remaining"]

AUDIT_MAX_MALFORMED_FRACTION = 0.5
# Plan: flag when unique entry-signal slugs fall far below ~200 (feasibility for MI/LOO).
# Override: AUDIT_MIN_ENTRY_SIGNAL_MARKETS=200
AUDIT_MIN_ENTRY_SIGNAL_MARKETS = int(
    os.environ.get("AUDIT_MIN_ENTRY_SIGNAL_MARKETS", "150")
)


def _is_context_header_row(row: list[str]) -> bool:
    """True if this looks like the crash_context.csv header line."""
    return (
        len(row) >= 2
        and row[0] == "timestamp"
        and row[1] == "market_slug"
    )


def _percentile(sorted_vals: list, q: float) -> float:
    if not sorted_vals:
        return float("nan")
    i = int(round((len(sorted_vals) - 1) * q))
    i = max(0, min(i, len(sorted_vals) - 1))
    return float(sorted_vals[i])


def audit_context_csv(path: str = CONTEXT_FILE) -> dict:
    """Stream crash_context.csv: field counts, reasons, rows/slug; enforce hard gates.

    Does not use truncate_ragged_lines / ignore_errors. Invalid rows are counted only.
    """
    field_hist: Counter = Counter()
    reason_hist: Counter = Counter()
    slug_hist: Counter = Counter()
    lines_total = 0
    structurally_valid = 0
    malformed = 0
    entry_signal_slugs: set[str] = set()

    with open(path, newline="") as f:
        reader = csv.reader(f)
        first = True
        for row in reader:
            lines_total += 1
            if first:
                first = False
                if _is_context_header_row(row):
                    n = len(row)
                    field_hist[n] += 1
                    if n not in (SESSION4_NUM_FIELDS, SESSION5_NUM_FIELDS):
                        malformed += 1
                    continue
            n = len(row)
            field_hist[n] += 1
            if n not in (SESSION4_NUM_FIELDS, SESSION5_NUM_FIELDS):
                malformed += 1
                continue
            structurally_valid += 1
            if n == SESSION4_NUM_FIELDS:
                row = row + [""] * (SESSION5_NUM_FIELDS - SESSION4_NUM_FIELDS)
            reason = (row[REASON_COL_IDX] or "").strip()
            slug = (row[SLUG_COL_IDX] or "").strip()
            reason_hist[reason] += 1
            slug_hist[slug] += 1
            if reason in ENTRY_SIGNAL_REASONS and slug:
                entry_signal_slugs.add(slug)
            if reason and reason.isdigit():
                pass  # numeric-looking reason — rare after strict filter; could log

    malformed_frac = (malformed / lines_total) if lines_total else 0.0
    n_entry_markets = len(entry_signal_slugs)
    per_slug_counts = list(slug_hist.values()) if slug_hist else []
    per_slug_sorted = sorted(per_slug_counts)

    print("\n" + "═" * 70)
    print("  AUDIT — crash_context.csv (strict structural scan)")
    print("═" * 70)
    print(f"  Lines scanned (incl. header)     : {lines_total}")
    print(f"  Structurally valid rows (25/35) : {structurally_valid}")
    print(f"  Malformed rows                   : {malformed}  ({malformed_frac:.1%} of lines)")
    print(f"  Unique market_slug (valid rows)  : {len(slug_hist)}")
    print(f"  Unique slugs w/ entry-signal row : {n_entry_markets}  (reason in ENTRY_SIGNAL_REASONS)")
    print("\n  Field-count distribution (len -> count):")
    for fc, ct in sorted(field_hist.items()):
        print(f"    {fc:>3} fields: {ct:>8}")

    print("\n  Top reason codes (structurally valid rows only):")
    total_r = sum(reason_hist.values()) or 1
    for reason, ct in reason_hist.most_common(25):
        print(f"    {reason[:40]!s:<42} {ct:>8}  ({ct / total_r:.1%})")

    if per_slug_sorted:
        print("\n  Rows per market_slug (valid rows):")
        print(
            f"    min={min(per_slug_sorted)}  max={max(per_slug_sorted)}  "
            f"median={_percentile(per_slug_sorted, 0.5):.1f}  "
            f"p90={_percentile(per_slug_sorted, 0.9):.1f}  "
            f"p99={_percentile(per_slug_sorted, 0.99):.1f}"
        )
        top_slugs = slug_hist.most_common(8)
        print("    Top slugs by row count:")
        for slug, ct in top_slugs:
            print(f"      {slug[:56]!s}  {ct}")

    gate_ok = True
    if malformed_frac > AUDIT_MAX_MALFORMED_FRACTION:
        print(
            f"\n  AUDIT HARD GATE FAILED: malformed fraction {malformed_frac:.1%} "
            f"> {AUDIT_MAX_MALFORMED_FRACTION:.0%} — fix CSV writer or data before analysis."
        )
        gate_ok = False
    if n_entry_markets < AUDIT_MIN_ENTRY_SIGNAL_MARKETS:
        print(
            f"\n  AUDIT HARD GATE FAILED: only {n_entry_markets} markets with entry-signal "
            f"reason rows (< {AUDIT_MIN_ENTRY_SIGNAL_MARKETS}) — insufficient volume for MI / LOO."
        )
        gate_ok = False
    if gate_ok:
        print("\n  Audit gate: OK")

    return {
        "lines_total": lines_total,
        "structurally_valid": structurally_valid,
        "malformed": malformed,
        "malformed_frac": malformed_frac,
        "field_hist": field_hist,
        "reason_hist": reason_hist,
        "slug_hist": slug_hist,
        "n_entry_signal_markets": n_entry_markets,
        "gate_ok": gate_ok,
    }


def _stream_strict_context_to_temp(path: str) -> tuple[str, dict]:
    """Write only 25- and 35-field rows to a temp CSV with canonical SESSION5 header."""
    valid_written = 0
    with open(path, newline="") as f_in, tempfile.NamedTemporaryFile(
        mode="w", suffix=".csv", delete=False, newline=""
    ) as f_out:
        writer = csv.writer(f_out)
        writer.writerow(SESSION5_COLUMNS)
        reader = csv.reader(f_in)
        first = True
        for row in reader:
            if first:
                first = False
                if _is_context_header_row(row):
                    continue
            n = len(row)
            if n == SESSION4_NUM_FIELDS:
                row = row + [""] * (SESSION5_NUM_FIELDS - SESSION4_NUM_FIELDS)
            elif n == SESSION5_NUM_FIELDS:
                pass
            else:
                continue
            writer.writerow(row)
            valid_written += 1
        temp_path = f_out.name
    return temp_path, {"valid_rows_written": valid_written}


def _finalize_context_dataframe(context: pl.DataFrame) -> pl.DataFrame:
    """Casts, Session 5 null-safety, derived depth, utc_hour."""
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
            context = context.with_columns(pl.col(col_name).cast(col_type, strict=False))
        else:
            context = context.with_columns(pl.lit(None).cast(col_type).alias(col_name))

    context = context.with_columns([
        (pl.col("up_total_bid_depth") / (pl.col("down_total_bid_depth") + 1e-9)).alias(
            "depth_bid_ratio"
        ),
        (pl.col("up_total_ask_depth") / (pl.col("down_total_ask_depth") + 1e-9)).alias(
            "depth_ask_ratio"
        ),
        (pl.col("up_ask_levels") - pl.col("up_bid_levels")).alias("up_level_imbalance"),
    ])

    context = context.with_columns(
        pl.col("timestamp").str.slice(11, 2).cast(pl.Int32, strict=False).alias("utc_hour")
    )
    return context


def _apply_context_reduction(df: pl.DataFrame, reduction: ContextReduction) -> pl.DataFrame:
    """One row per market_slug after strike filter."""
    if reduction == "entry_signal_first":
        return (
            df.filter(pl.col("reason").is_in(list(ENTRY_SIGNAL_REASONS)))
            .sort(["market_slug", "timestamp"])
            .group_by("market_slug")
            .first()
        )
    if reduction == "min_positive_time_remaining":
        return (
            df.filter(
                pl.col("time_remaining_ms").is_not_null()
                & (pl.col("time_remaining_ms") > 0)
            )
            .sort(["market_slug", "time_remaining_ms", "timestamp"])
            .group_by("market_slug")
            .first()
        )
    raise ValueError(f"unknown reduction: {reduction!r}")


def load_context(
    path: str = CONTEXT_FILE,
    *,
    reduction: ContextReduction,
    print_stats: bool = True,
) -> pl.DataFrame:
    """Load context CSV via strict 25/35-field filter only (no ragged-line salvage).

    Excluded from entry feature path by definition: outside_window, no_book,
    ratio_in_range, no_strike — rows with those reasons never enter ENTRY_SIGNAL_REASONS.

    Per-market reduction:
      entry_signal_first — first row (min timestamp) among ENTRY_SIGNAL_REASONS per slug.
      min_positive_time_remaining — min positive TR; tie-break min timestamp.
    """
    temp_path, stream_info = _stream_strict_context_to_temp(path)
    try:
        raw = pl.read_csv(temp_path, infer_schema_length=0)
    finally:
        os.unlink(temp_path)

    n_read = len(raw)
    context = _finalize_context_dataframe(raw)
    before_strike = len(context)
    context = context.filter(
        pl.col("strike_price").is_not_null() & (pl.col("strike_price") > 0)
    )
    after_strike = len(context)

    context = _apply_context_reduction(context, reduction)
    after_dedup = len(context)

    if print_stats:
        print("\n  ── load_context() ────────────────────────────────────────────────")
        print(f"  Path                    : {path}")
        print(f"  Reduction               : {reduction}")
        print(f"  Valid rows (strict CSV) : {stream_info['valid_rows_written']}")
        print(f"  Polars rows             : {n_read}")
        print(f"  After strike_price > 0  : {after_strike}  (dropped {before_strike - after_strike})")
        print(f"  After dedup (1/slug)    : {after_dedup}  unique market_slug")

    return context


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

    Context CSV (Approach A): strict 25/35-field rows only. Entry features from
    first ENTRY_SIGNAL_REASONS row per market; resolution from min positive
    time_remaining_ms (tie-break min timestamp). Inner-join on market_slug.
    """
    audit = audit_context_csv(CONTEXT_FILE)
    if not audit["gate_ok"]:
        sys.exit(1)

    signals = load_signals()
    ctx_entry = load_context(CONTEXT_FILE, reduction="entry_signal_first")
    ctx_res = load_context(CONTEXT_FILE, reduction="min_positive_time_remaining")
    trades = load_trades()

    # ── Context — resolution from min-positive-TR snapshot per market ─
    ctx_resolution = (
        ctx_res.filter(
            pl.col("btc_price").is_not_null()
            & (pl.col("btc_price") > 0)
            & pl.col("strike_price").is_not_null()
            & (pl.col("strike_price") > 0)
        )
        .with_columns(
            pl.when(pl.col("btc_price") >= pl.col("strike_price"))
            .then(pl.lit(1))
            .otherwise(pl.lit(0))
            .alias("ctx_resolved_up")
        )
        .select(
            [
                "market_slug",
                "ctx_resolved_up",
                pl.col("time_remaining_ms").alias("ctx_final_tr_ms"),
            ]
        )
    )

    # ── Context — entry features (ENTRY_SIGNAL_REASONS) + resolution cols ─
    ctx_features = (
        ctx_entry.join(ctx_resolution, on="market_slug", how="inner")
        .with_columns(pl.lit("context").alias("feature_source"))
    )
    print(
        f"\n  Context Approach A: entry_slugs={len(ctx_entry)}  "
        f"resolution_slugs={len(ctx_res)}  inner_join={len(ctx_features)}"
    )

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

    # Context features with all columns (+ ctx resolution from inner join)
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
        "ctx_resolved_up", "ctx_final_tr_ms",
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
        pl.lit(None).cast(pl.Int32).alias("ctx_resolved_up"),
        pl.lit(None).cast(pl.Float64).alias("ctx_final_tr_ms"),
    ])

    combined = pl.concat([ctx_out, sig_out], how="diagonal_relaxed")

    # Join resolution sources (ctx_* already on context rows from Approach A join)
    combined = (
        combined.join(sig_resolution, on="market_slug", how="left")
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

    # ── Timezone session bucketing (from market slug epoch seconds) ────────────
    # market_slug format: btc-updown-5m-{epoch_seconds}
    combined = combined.with_columns(
        pl.col("market_slug")
          .str.extract(r"(\d{10,})$")
          .cast(pl.Int64, strict=False)
          .alias("slug_epoch_s")
    )
    _ctx_slug_epoch = combined.filter(pl.col("feature_source") == "context")
    _n_ctx_slug = len(_ctx_slug_epoch)
    _n_slug_epoch_valid = len(
        _ctx_slug_epoch.filter(
            pl.col("slug_epoch_s").is_not_null()
            & (pl.col("slug_epoch_s") >= 1_700_000_000)
            & (pl.col("slug_epoch_s") <= 1_800_000_000)
        )
    )
    _n_slug_epoch_invalid = _n_ctx_slug - _n_slug_epoch_valid
    print(
        f"Slug epoch sanity: {_n_slug_epoch_valid} valid, "
        f"{_n_slug_epoch_invalid} invalid (null or out of range)"
    )
    combined = combined.with_columns(
        ((pl.col("slug_epoch_s") % 86400) // 3600)
          .cast(pl.Int32, strict=False)
          .alias("slug_utc_hour")
    )
    combined = combined.with_columns(
        pl.when(pl.col("slug_utc_hour").is_null())
          .then(pl.lit(None).cast(pl.Utf8))
          .when(pl.col("slug_utc_hour") < 8).then(pl.lit("Asia"))
          .when(pl.col("slug_utc_hour") < 13).then(pl.lit("Europe"))
          .when(pl.col("slug_utc_hour") < 21).then(pl.lit("US"))
          .otherwise(pl.lit("US/Asia overlap"))
          .alias("session")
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
        pl.col("slug_epoch_s").alias("slug_unix")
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

    combined = attach_btc_macro_context_columns(combined)

    has_resolution = combined.filter(pl.col("resolved_up").is_not_null())
    no_resolution  = combined.filter(pl.col("resolved_up").is_null())

    return has_resolution, no_resolution


def attach_btc_macro_context_columns(combined: pl.DataFrame) -> pl.DataFrame:
    """Rolling macro stats from the 6 prior context markets (slug_epoch_s order).

    Window = up to 6 immediately preceding markets; require >=4 finite samples
    (min_samples=4). First 4 rows in global sort have no macro features (null).

    Optional btc_price_approx = btc_distance_from_strike + strike_price when both
    are finite; otherwise omitted (rolling features use distance only).
    """
    macro_names = [
        "btc_trend_30m",
        "btc_macro_vol_30m",
        "btc_range_30m",
        "btc_mean_change_30m",
    ]

    ctx = combined.filter(pl.col("feature_source") == "context")
    if len(ctx) == 0:
        out = combined
        for c in macro_names:
            out = out.with_columns(pl.lit(None).cast(pl.Float64).alias(c))
        return out.with_columns(
            pl.lit(None).cast(pl.Float64).alias("btc_price_approx")
        )

    cols = ["market_slug", "slug_epoch_s", "btc_distance_from_strike", "btc_change_10s"]
    if "strike_price" in ctx.columns:
        cols.append("strike_price")
    work = ctx.select([c for c in cols if c in ctx.columns]).sort(
        "slug_epoch_s", nulls_last=True
    )
    n = len(work)
    slug = work["market_slug"].to_list()
    dist = np.asarray(work["btc_distance_from_strike"].to_numpy(), dtype=float)
    chg = np.asarray(work["btc_change_10s"].to_numpy(), dtype=float)
    strike = None
    if "strike_price" in work.columns:
        strike = np.asarray(work["strike_price"].to_numpy(), dtype=float)

    # Use None (Polars null), not float NaN — NaN is not null in Polars and breaks coverage.
    trend = [None] * n
    macro_vol = [None] * n
    dist_range = [None] * n
    mean_chg = [None] * n
    price_approx = [None] * n if strike is not None else None

    for k in range(n):
        if k < 4:
            continue
        start = max(0, k - 6)
        wd = dist[start:k]
        wc = chg[start:k]
        m_d = np.isfinite(wd)
        if int(m_d.sum()) >= 4:
            vals = wd[m_d]
            trend[k] = float(np.mean(vals))
            macro_vol[k] = float(np.std(vals, ddof=0))
            dist_range[k] = float(np.max(vals) - np.min(vals))
        m_c = np.isfinite(wc)
        if int(m_c.sum()) >= 4:
            mean_chg[k] = float(np.mean(wc[m_c]))
        if strike is not None:
            dk, sk = dist[k], strike[k]
            if np.isfinite(dk) and np.isfinite(sk):
                price_approx[k] = float(dk + sk)

    macro_df = pl.DataFrame({
        "market_slug": slug,
        "btc_trend_30m": trend,
        "btc_macro_vol_30m": macro_vol,
        "btc_range_30m": dist_range,
        "btc_mean_change_30m": mean_chg,
    })
    if price_approx is not None and any(v is not None for v in price_approx):
        macro_df = macro_df.with_columns(
            pl.Series("btc_price_approx", price_approx)
        )

    combined = combined.join(macro_df, on="market_slug", how="left")
    if "btc_price_approx" not in combined.columns:
        combined = combined.with_columns(
            pl.lit(None).cast(pl.Float64).alias("btc_price_approx")
        )
    for c in macro_names:
        if c not in combined.columns:
            combined = combined.with_columns(
                pl.lit(None).cast(pl.Float64).alias(c)
            )
    return combined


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

# Rolling context from 6 prior markets (slug_epoch_s order); see attach_btc_macro_context_columns
MACRO_CONTEXT_FEATURES = [
    "btc_trend_30m",
    "btc_macro_vol_30m",
    "btc_range_30m",
    "btc_mean_change_30m",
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

# Combined causal + derived + macro context + session5 for testing
EXTENDED_FEATURES = (
    CAUSAL_FEATURES + DERIVED_FEATURES + MACRO_CONTEXT_FEATURES + SESSION5_FEATURES
)

ALL_FEATURES = UNIVERSAL_FEATURES + CONTEXT_ONLY_FEATURES


def _ext_feat_tag(feat: str) -> str:
    """Print suffix for extended-feature tables (dead zone, trees, etc.)."""
    if feat in SESSION5_FEATURES:
        return " [S5]"
    if feat in MACRO_CONTEXT_FEATURES:
        return " [MACRO]"
    if feat in DERIVED_FEATURES:
        return " [NEW]"
    return ""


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


def _regime_label_from_top_feature(top_feat: str) -> str:
    if top_feat == "btc_distance_from_strike":
        return "distance"
    if top_feat == "liq_ratio":
        return "structural"
    if top_feat in ("btc_change_5s", "btc_change_10s", "btc_volatility_5s"):
        return "momentum"
    if top_feat == "time_remaining_ms":
        return "time"
    if top_feat == "btc_macro_vol_30m":
        return "macro"
    return "other"


def _cluster_mean_top_feature(
    cluster: list, mi_vec_by_hour: dict, scan_feats: list
) -> str:
    """Mean MI per feature across cluster hours; return name of argmax feature."""
    vecs = np.stack([mi_vec_by_hour[h] for h in cluster], axis=0)
    mean_mi = vecs.mean(axis=0)
    ti = int(np.argmax(mean_mi))
    return scan_feats[ti]


def _cosine_cluster_hours(hours_n10: list, mi_vec_by_hour: dict, thr: float):
    """Complete-linkage clustering on cosine similarity of MI vectors; returns (sim, clusters)."""
    if len(hours_n10) < 2:
        return None, [[h] for h in hours_n10] if hours_n10 else []
    M = np.stack([mi_vec_by_hour[h] for h in hours_n10], axis=0)
    norms = np.linalg.norm(M, axis=1)
    sim = np.zeros((len(hours_n10), len(hours_n10)), dtype=float)
    for i in range(len(hours_n10)):
        for j in range(len(hours_n10)):
            if i == j:
                sim[i, j] = 1.0
            else:
                den = norms[i] * norms[j]
                sim[i, j] = float(np.dot(M[i], M[j]) / den) if den > 0 else 0.0

    remaining = hours_n10.copy()
    clusters = []
    while remaining:
        seed = remaining[0]
        cluster = [seed]
        changed = True
        while changed:
            changed = False
            for cand in list(remaining[1:]):
                i_c = hours_n10.index(cand)
                ok = True
                for h in cluster:
                    i_h = hours_n10.index(h)
                    if sim[i_c, i_h] < thr:
                        ok = False
                        break
                if ok:
                    cluster.append(cand)
                    remaining.remove(cand)
                    changed = True
        remaining.remove(seed)
        clusters.append(sorted(cluster))

    clusters = sorted(clusters, key=lambda x: (len(x), x[0]), reverse=True)
    return sim, clusters


def compute_hourly_mi_regime_clusters(df_ctx, cosine_thr=0.80):
    """
    Hourly MI vectors + cosine clustering (same logic as HOURLY REGIME SCAN).
    Returns dict used by TIME BUCKET × REGIME and by print_hourly_regime_scan_output.
    """
    scan_feats = [
        "btc_distance_from_strike",
        "btc_change_5s",
        "btc_change_10s",
        "btc_volatility_5s",
        "time_remaining_ms",
        "liq_ratio",
        "btc_macro_vol_30m",
    ]
    mi_vec_by_hour = {}
    top3_by_hour = {}
    hour_rows = []
    hour_body_lines = []

    for hr in range(24):
        hr_df = df_ctx.filter(pl.col("slug_utc_hour") == hr)
        n_hr = len(hr_df)
        if n_hr < 10:
            hour_body_lines.append(
                f"  {hr:>2} {n_hr:>4} {'':>7} {'':>9} {'':>8} {'':>7} "
                f"{'(skip: n<10)':<32} {'':<32} {'':<32}"
            )
            continue

        up_pct = float(hr_df["resolved_up"].mean())
        mean_abs = float(hr_df["abs_btc_distance"].mean())
        med_abs = float(hr_df["abs_btc_distance"].median())
        dz_pct = float((hr_df["abs_btc_distance"] < 20).mean())

        n_up_hr = int(hr_df["resolved_up"].sum())
        n_down_hr = int(n_hr - n_up_hr)
        if n_up_hr == 0 or n_down_hr == 0:
            hour_body_lines.append(
                f"  {hr:>2} {n_hr:>4} {up_pct:>6.1%} {mean_abs:>9.1f} {med_abs:>8.1f} {dz_pct:>6.1%} "
                f"{'(MI skip: 1 class)':<32} {'':<32} {'':<32}"
            )
            mi_vec_by_hour[hr] = np.zeros(len(scan_feats), dtype=float)
            continue

        X_hr, y_hr = build_matrix(hr_df, scan_feats)
        mi_hr = mutual_info_classif(
            X_hr,
            y_hr,
            random_state=42,
            n_neighbors=min(3, min(n_up_hr, n_down_hr)),
        )
        mi_vec_by_hour[hr] = np.array([float(x) for x in mi_hr], dtype=float)
        mi_pairs = [(f, float(s)) for f, s in zip(scan_feats, mi_hr) if float(s) > 0]
        mi_pairs.sort(key=lambda x: x[1], reverse=True)
        top3 = mi_pairs[:3]
        top3_by_hour[hr] = [f for f, _ in top3]

        def fmt_feat(pair):
            if pair is None:
                return ""
            f, s = pair
            txt = f"{f}({s:.3f})"
            return txt if len(txt) <= 32 else (txt[:29] + "...")

        t1 = fmt_feat(top3[0] if len(top3) > 0 else None)
        t2 = fmt_feat(top3[1] if len(top3) > 1 else None)
        t3 = fmt_feat(top3[2] if len(top3) > 2 else None)

        hour_body_lines.append(
            f"  {hr:>2} {n_hr:>4} {up_pct:>6.1%} {mean_abs:>9.1f} {med_abs:>8.1f} {dz_pct:>6.1%} "
            f"{t1:<32} {t2:<32} {t3:<32}"
        )

        hour_rows.append(
            {
                "hr": hr,
                "n": n_hr,
                "up_pct": up_pct,
                "mean_abs": mean_abs,
                "median_abs": med_abs,
                "dead_zone_pct": dz_pct,
                "top3": top3,
            }
        )

    hours_n10 = sorted(mi_vec_by_hour.keys())
    sim, clusters = _cosine_cluster_hours(hours_n10, mi_vec_by_hour, cosine_thr)

    return {
        "scan_feats": scan_feats,
        "mi_vec_by_hour": mi_vec_by_hour,
        "top3_by_hour": top3_by_hour,
        "hour_rows": hour_rows,
        "hour_body_lines": hour_body_lines,
        "hours_n10": hours_n10,
        "sim": sim,
        "clusters": clusters,
        "cosine_thr": cosine_thr,
    }


def print_hourly_regime_scan_output(hrc):
    """Print Notes + overlap + cosine clustering (after main hourly table)."""
    top3_by_hour = hrc["top3_by_hour"]
    hours_n10 = hrc["hours_n10"]
    sim = hrc["sim"]
    clusters = hrc["clusters"]
    thr = hrc["cosine_thr"]

    print("\n  Notes:")
    print("  - Up% is within-hour base rate for context markets.")
    print("  - %DZ = fraction with |btc_distance| < $20.")
    print("  - top features are ranked by MI; only MI>0 shown.")

    print("\n  ── Regime similarity matrix (top-3 MI overlap) ───────────────")
    valid_hours = sorted(top3_by_hour.keys())
    if len(valid_hours) < 2:
        print("  Not enough hours with n>=10 (and MI computed) to compare regimes.")
    else:
        same_pairs = []
        diff_pairs = []
        for i in range(len(valid_hours)):
            for j in range(i + 1, len(valid_hours)):
                h1, h2 = valid_hours[i], valid_hours[j]
                s1, s2 = set(top3_by_hour[h1]), set(top3_by_hour[h2])
                overlap = len(s1 & s2)
                if overlap >= 2:
                    same_pairs.append((h1, h2, overlap, sorted(list(s1 & s2))))
                else:
                    diff_pairs.append((h1, h2, overlap))

        for h1, h2, ov, feats in same_pairs:
            feats_str = ", ".join(feats)
            print(f"  {h1:02d}↔{h2:02d}: SAME REGIME (overlap={ov})  [{feats_str}]")
        for h1, h2, ov in diff_pairs:
            print(f"  {h1:02d}↔{h2:02d}: DIFFERENT REGIME (overlap={ov})")

        # ── Cosine matrix + clustering (only when overlap comparison is defined)
        print("\n  ── Cosine similarity matrix (MI vectors, 7 features) ─────────")
        if len(hours_n10) < 2:
            print("  Not enough hours with n>=10 to compute cosine similarities.")
        else:
            header = "     " + " ".join([f"{x:>5}" for x in [f"{x:02d}" for x in hours_n10]])
            print(header)
            for i, h in enumerate(hours_n10):
                row = " ".join([f"{sim[i, j]:>5.2f}" for j in range(len(hours_n10))])
                print(f"  {h:02d}  {row}")

            print(f"\n  ── Regime clustering (complete linkage, cosine>= {thr:.2f}) ─────")

            def mean_within(cl):
                if len(cl) < 2:
                    return None
                idx = [hours_n10.index(h) for h in cl]
                vals = []
                for a in range(len(idx)):
                    for b in range(a + 1, len(idx)):
                        vals.append(sim[idx[a], idx[b]])
                return float(np.mean(vals)) if vals else None

            within_vals = []
            for cl in clusters:
                mw = mean_within(cl)
                if mw is not None:
                    k = len(cl)
                    within_vals.extend([mw] * (k * (k - 1) // 2))
            within_mean = float(np.mean(within_vals)) if within_vals else None

            between = []
            for a in range(len(hours_n10)):
                for b in range(a + 1, len(hours_n10)):
                    ha, hb = hours_n10[a], hours_n10[b]
                    ca = next(i for i, cl in enumerate(clusters) if ha in cl)
                    cb = next(i for i, cl in enumerate(clusters) if hb in cl)
                    if ca != cb:
                        between.append(sim[a, b])
            between_mean = float(np.mean(between)) if between else None

            print("\n  Suggested regime groupings:")
            for cl in clusters:
                hrs = ", ".join([f"{h:02d}" for h in cl])
                mw = mean_within(cl)
                mw_str = f"{mw:.2f}" if mw is not None else "N/A"
                print(f"  - [{hrs}]  (within-mean={mw_str})")
            wm = f"{within_mean:.2f}" if within_mean is not None else "N/A"
            bm = f"{between_mean:.2f}" if between_mean is not None else "N/A"
            print(f"\n  Separation: within-cluster mean sim={wm}  between-cluster mean sim={bm}")


def print_time_bucket_x_regime_cluster(df_ctx, hrc):
    """TIME BUCKET × REGIME CLUSTER breakdown (uses precomputed hourly clusters)."""
    REGIME_LABEL_ORDER = [
        "distance",
        "structural",
        "momentum",
        "time",
        "macro",
        "other",
    ]
    REGIME_TIME_BUCKETS = [
        "0–100ms",
        "100–1000ms",
        "1000–5000ms",
        "5000–20000ms",
        "20000+ms",
    ]
    mi_vec_by_hour = hrc["mi_vec_by_hour"]
    scan_feats = hrc["scan_feats"]
    clusters = hrc["clusters"]

    print(
        "  Context markets with valid btc_macro_vol_30m, time_remaining_ms, "
        "btc_distance_from_strike, and resolved_up."
    )
    print(
        "  Regimes come from hourly MI-vector clusters (mean MI → top feature → label)."
    )
    print(
        "  Markets without an hourly MI vector (n<10 in that UTC hour) are excluded."
    )
    print(
        "  time_remaining_ms buckets (ms): 0–100, 100–1000, 1000–5000, "
        "5000–20000, 20000+."
    )
    print()

    if not mi_vec_by_hour or not clusters:
        print("  Not enough hourly data for regime clustering; skip.")
        return

    print("  Regime assignments (clusters from cosine MI-vector clustering):")
    for cl in clusters:
        top_feat = _cluster_mean_top_feature(cl, mi_vec_by_hour, scan_feats)
        lab = _regime_label_from_top_feature(top_feat)
        hrs = ", ".join([f"{h:02d}" for h in sorted(cl)])
        print(f"  - [{hrs}]  label={lab:<10}  top_feature={top_feat}")
    print()

    hour_to_label = {}
    for cl in clusters:
        top_feat = _cluster_mean_top_feature(cl, mi_vec_by_hour, scan_feats)
        lab = _regime_label_from_top_feature(top_feat)
        for h in cl:
            hour_to_label[int(h)] = lab

    _tr = pl.col("time_remaining_ms")
    reg_time_bucket = (
        pl.when(_tr < 100)
        .then(pl.lit("0–100ms"))
        .when(_tr < 1000)
        .then(pl.lit("100–1000ms"))
        .when(_tr < 5000)
        .then(pl.lit("1000–5000ms"))
        .when(_tr < 20000)
        .then(pl.lit("5000–20000ms"))
        .otherwise(pl.lit("20000+ms"))
        .alias("_reg_time_bucket")
    )

    base = (
        df_ctx.filter(
            pl.col("btc_macro_vol_30m").is_not_null()
            & pl.col("resolved_up").is_not_null()
            & pl.col("time_remaining_ms").is_not_null()
            & (pl.col("time_remaining_ms") >= 0)
            & pl.col("btc_distance_from_strike").is_not_null()
            & pl.col("slug_utc_hour").is_in(list(mi_vec_by_hour.keys()))
        )
        .with_columns(reg_time_bucket)
    )
    hrs_col = base["slug_utc_hour"].to_list()
    regime_col = [hour_to_label[int(h)] for h in hrs_col]
    base = base.with_columns(pl.Series("_regime", regime_col))

    hdr = (
        f"  {'Regime':<12} {'Time bucket':<16} {'n':>5}  "
        f"{'Up%(d>0)':>10}  {'Up%(d≤0)':>10}  {'acc d>0→Up':>12}"
    )
    print(hdr)
    print("  " + "-" * 88)

    def _cell_stats(g: pl.DataFrame):
        n_g = len(g)
        if n_g == 0:
            return None
        g_pos = g.filter(pl.col("btc_distance_from_strike") > 0)
        g_nonpos = g.filter(pl.col("btc_distance_from_strike") <= 0)
        up_pos = (
            f"{float(g_pos['resolved_up'].mean()):.1%}"
            if len(g_pos) > 0
            else "N/A"
        )
        up_nonpos = (
            f"{float(g_nonpos['resolved_up'].mean()):.1%}"
            if len(g_nonpos) > 0
            else "N/A"
        )
        pred = (g["btc_distance_from_strike"] > 0).cast(pl.Int32)
        acc_f = float((pred == g["resolved_up"]).mean())
        acc_s = f"{acc_f:.1%}"
        return n_g, up_pos, up_nonpos, acc_s, acc_f

    any_row = False
    for lab in REGIME_LABEL_ORDER:
        sub = base.filter(pl.col("_regime") == lab)
        if len(sub) == 0:
            continue
        for bkt in REGIME_TIME_BUCKETS:
            g = sub.filter(pl.col("_reg_time_bucket") == bkt)
            st = _cell_stats(g)
            if st is None:
                continue
            n_c, up_p, up_z, acc_s, _acc_f = st
            if n_c < 5:
                continue
            any_row = True
            print(
                f"  {lab:<12} {bkt:<16} {n_c:>5}  "
                f"{up_p:>10}  {up_z:>10}  {acc_s:>12}"
            )

    if not any_row:
        print("  (no cells with n≥5)")
    else:
        print()
        print("  Up%(d>0) / Up%(d≤0) = fraction Up among dist>0 vs dist≤0 rows.")
        print("  acc d>0→Up = accuracy of rule (dist > 0) → Up, else Down.")
        print()
        print("  Highest acc d>0→Up by regime (among buckets with n≥5):")
        for lab in REGIME_LABEL_ORDER:
            sub = base.filter(pl.col("_regime") == lab)
            if len(sub) == 0:
                continue
            best_bkt = None
            best_acc = -1.0
            for bkt in REGIME_TIME_BUCKETS:
                g = sub.filter(pl.col("_reg_time_bucket") == bkt)
                st = _cell_stats(g)
                if st is None:
                    continue
                n_c, _, _, _, acc_f = st
                if n_c < 5:
                    continue
                if acc_f > best_acc:
                    best_acc = acc_f
                    best_bkt = bkt
            if best_bkt is not None:
                print(f"  - {lab:<12} {best_bkt}  ({best_acc:.1%})")


def _safe_float_regime(x):
    if x is None:
        return None
    try:
        v = float(x)
        return v if np.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def _regime_predicted_up_down(regime_label: str, top_feat: str, row: dict) -> Optional[str]:
    """
    Return 'Up', 'Down', or None (skip / no rule).
    momentum → btc_change_5s; structural → liq_ratio; distance → btc_distance_from_strike;
    macro / time → skip; unassigned → skip.
    """
    if regime_label == "unassigned":
        return None
    if regime_label in ("macro", "time"):
        return None

    c5 = _safe_float_regime(row.get("btc_change_5s"))
    liq = _safe_float_regime(row.get("liq_ratio"))
    dist = _safe_float_regime(row.get("btc_distance_from_strike"))
    c10 = _safe_float_regime(row.get("btc_change_10s"))

    if regime_label == "momentum":
        if c5 is None:
            return None
        return "Up" if c5 > 0 else "Down"

    if regime_label == "structural":
        if liq is None:
            return None
        return "Up" if liq > 1 else "Down"

    if regime_label == "distance":
        if dist is None:
            return None
        return "Up" if dist > 0 else "Down"

    if regime_label == "other":
        tf = top_feat or ""
        if tf == "btc_distance_from_strike":
            if dist is None:
                return None
            return "Up" if dist > 0 else "Down"
        if tf == "liq_ratio":
            if liq is None:
                return None
            return "Up" if liq > 1 else "Down"
        if tf == "btc_change_5s":
            if c5 is None:
                return None
            return "Up" if c5 > 0 else "Down"
        if tf == "btc_change_10s":
            if c10 is None:
                return None
            return "Up" if c10 > 0 else "Down"
        if tf == "btc_volatility_5s":
            if c5 is None:
                return None
            return "Up" if c5 > 0 else "Down"
        if tf in ("time_remaining_ms", "btc_macro_vol_30m"):
            return None
        return None

    return None


def print_regime_counterfactual_traded(df, hrc):
    """Regime cluster at trade hour vs simple directional rule for that regime."""
    mi_vec_by_hour = hrc.get("mi_vec_by_hour") or {}
    scan_feats = hrc.get("scan_feats") or []
    clusters = hrc.get("clusters") or []

    print(
        "  UTC hour from slug_epoch_s: (epoch_s % 86400) // 3600 (same as hourly scan). "
        "Regime = cluster label from compute_hourly_mi_regime_clusters (mean MI → top feature). "
        "Hours with n<10 context markets in that UTC hour are unassigned."
    )
    print(
        "  Directional rules: momentum → btc_change_5s>0→Up; structural → liq_ratio>1→Up; "
        "distance → dist>0→Up; macro / time → skip (no directional rule)."
    )
    print()

    if not mi_vec_by_hour or not clusters:
        print("  Not enough hourly regime clustering; skip counterfactual table.")
        return

    hour_to_label = {}
    hour_to_top = {}
    for cl in clusters:
        top_feat = _cluster_mean_top_feature(cl, mi_vec_by_hour, scan_feats)
        lab = _regime_label_from_top_feature(top_feat)
        for h in cl:
            hour_to_label[int(h)] = lab
            hour_to_top[int(h)] = top_feat

    traded = df.filter(pl.col("was_traded") & pl.col("trade_side").is_not_null())
    if len(traded) == 0:
        print("  No traded rows; skip.")
        return

    rows_out = []
    for row in traded.iter_rows(named=True):
        hr = row.get("slug_utc_hour")
        hr_i = None
        if hr is not None:
            try:
                if isinstance(hr, float) and np.isnan(hr):
                    hr_i = None
                else:
                    hr_i = int(hr)
            except (TypeError, ValueError):
                hr_i = None

        if hr_i is None or hr_i not in hour_to_label:
            regime = "unassigned"
            topf = "—"
        else:
            regime = hour_to_label[hr_i]
            topf = hour_to_top[hr_i]

        side_raw = (row.get("trade_side") or "").strip().lower()
        actual_side = "YES" if side_raw == "yes" else ("NO" if side_raw == "no" else "?")

        win_v = row.get("win")
        if win_v is None:
            actual_correct = None
        else:
            actual_correct = int(win_v) == 1

        pred = _regime_predicted_up_down(regime, topf, row)
        if pred is None:
            regime_side_s = "skip"
            regime_correct = None
        else:
            regime_side_s = pred
            ru = row.get("trade_resolved_up")
            if ru is None:
                regime_correct = None
            else:
                out_up = int(ru) == 1
                regime_correct = (pred == "Up") == out_up

        rows_out.append(
            {
                "market_slug": row.get("market_slug"),
                "utc_hour": hr_i,
                "regime": regime,
                "top_feature": topf,
                "actual_side": actual_side,
                "actual_correct": actual_correct,
                "regime_side": regime_side_s,
                "regime_correct": regime_correct,
            }
        )

    def _fmt_bool(v):
        if v is None:
            return "N/A"
        return "yes" if v else "no"

    hdr = (
        f"  {'market_slug':<34} {'utc_hour':>7} {'regime':<12} {'top_feature':<22} "
        f"{'actual_side':>11} {'actual_correct':>14} {'regime_side':>11} {'regime_correct':>14}"
    )
    print(hdr)
    print("  " + "-" * 125)
    for r in rows_out:
        slug = r["market_slug"] or ""
        if len(slug) > 34:
            slug = slug[:31] + "..."
        utc_h = r["utc_hour"]
        utc_s = f"{utc_h:>7}" if utc_h is not None else "    N/A"
        print(
            f"  {slug:<36} {utc_s:>7} {r['regime']:<12} {str(r['top_feature']):<24} "
            f"{r['actual_side']:>11} {_fmt_bool(r['actual_correct']):>11} "
            f"{r['regime_side']:>11} {_fmt_bool(r['regime_correct']):>11}"
        )

    n_all = len(rows_out)
    n_act = sum(1 for r in rows_out if r["actual_correct"] is not None)
    wins_act = sum(1 for r in rows_out if r["actual_correct"] is True)
    n_reg = sum(1 for r in rows_out if r["regime_correct"] is not None)
    wins_reg = sum(1 for r in rows_out if r["regime_correct"] is True)

    print()
    print("  Totals (traded markets):")
    if n_act > 0:
        print(
            f"    Actual bot win rate:     {wins_act}/{n_act} ({wins_act/n_act:.1%})"
        )
    else:
        print("    Actual bot win rate:     N/A (no win column)")
    if n_reg > 0:
        print(
            f"    Regime rule win rate:    {wins_reg}/{n_reg} ({wins_reg/n_reg:.1%}) "
            f"(excludes skip / N/A resolution)"
        )
    else:
        print("    Regime rule win rate:    N/A (no directional regime predictions)")

    print()
    print("  By regime (n = traded in that regime; actual wins; regime-rule wins / regime n with rule):")
    breakdown_order = [
        "unassigned",
        "distance",
        "structural",
        "momentum",
        "time",
        "macro",
        "other",
    ]
    seen = {r["regime"] for r in rows_out}
    reg_keys = [x for x in breakdown_order if x in seen] + sorted(
        x for x in seen if x not in breakdown_order
    )
    print(f"  {'regime':<14} {'n':>4} {'act_wins':>8} {'reg_wins':>8} {'reg_n':>6}")
    print("  " + "-" * 46)
    for lab in reg_keys:
        sub = [r for r in rows_out if r["regime"] == lab]
        nn = len(sub)
        aw = sum(1 for r in sub if r["actual_correct"] is True)
        rsub = [r for r in sub if r["regime_correct"] is not None]
        rn = len(rsub)
        rw = sum(1 for r in rsub if r["regime_correct"] is True)
        print(f"  {lab:<14} {nn:>4} {aw:>8} {rw:>8} {rn:>6}")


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
    shown = reasons.filter(pl.col("n") >= 5)
    suppressed = reasons.filter(pl.col("n") < 5)

    for row in shown.iter_rows(named=True):
        up_pct = row["up_pct"] if row["up_pct"] is not None else 0
        reason = row["reason"] or "(null)"
        src = row["source"] or "?"
        print(f"    {reason:<28} n={row['n']:<5} Up%={up_pct:>5.1%}  [{src}]")
    if len(suppressed) > 0:
        sup_codes = len(suppressed)
        sup_markets = int(suppressed["n"].sum())
        print(f"\n    Suppressed: {sup_codes} reason codes with n<5 ({sup_markets} markets total)")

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
        if feat in MACRO_CONTEXT_FEATURES: return "MACRO"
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
    section("BTC MACRO CONTEXT — Rolling Prior-Market Stats (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    print("  Context markets sorted globally by slug_epoch_s. For each market, rolling")
    print("  stats use the 6 immediately preceding markets (min_samples=4 finite values).")
    print("  btc_trend_30m        = mean(btc_distance_from_strike) over prior window")
    print("  btc_macro_vol_30m    = std of distance over prior window")
    print("  btc_range_30m        = max(distance) - min(distance) over prior window")
    print("  btc_mean_change_30m  = mean(btc_change_10s) over prior window")
    if "btc_price_approx" in df_ctx.columns:
        n_approx = len(df_ctx.filter(pl.col("btc_price_approx").is_not_null()))
        if n_approx > 0:
            print(f"  btc_price_approx     = distance + strike_price ({n_approx}/{n_ctx} rows)")
    print()

    macro_cov_all = df_ctx.filter(
        pl.col("btc_trend_30m").is_not_null()
        & pl.col("btc_macro_vol_30m").is_not_null()
        & pl.col("btc_range_30m").is_not_null()
        & pl.col("btc_mean_change_30m").is_not_null()
    )
    macro_cov_dist = df_ctx.filter(pl.col("btc_trend_30m").is_not_null())
    print(f"  Rolling window coverage (all 4 macro features non-null): "
          f"{len(macro_cov_all)}/{n_ctx} ({len(macro_cov_all)/n_ctx:.1%})")
    print(f"  Distance-window features non-null (trend/vol/range): "
          f"{len(macro_cov_dist)}/{n_ctx} ({len(macro_cov_dist)/n_ctx:.1%})")
    print()

    X_macro, _ = build_matrix(df_ctx, MACRO_CONTEXT_FEATURES)
    mi_macro = mutual_info_classif(X_macro, y_ctx, random_state=42, n_neighbors=3)
    mi_macro_pairs = sorted(
        zip(MACRO_CONTEXT_FEATURES, mi_macro), key=lambda x: x[1], reverse=True
    )

    print(f"  {'Variable':<30} {'MI Score':>10}")
    print(f"  {'-'*42}")
    for feat, score in mi_macro_pairs:
        bar = "█" * int(score * 40)
        sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
        print(f"  {feat:<30} {score:>10.4f}  {sig} {bar}")

    # ── Macro × distance sign: does vol context explain mean reversion? ────────
    subsection("MACRO CONTEXT INTERACTION — Vol regime × distance sign")
    inter = df_ctx.filter(
        pl.col("btc_macro_vol_30m").is_not_null()
        & pl.col("btc_distance_from_strike").is_not_null()
        & pl.col("resolved_up").is_not_null()
    )
    if len(inter) < 8:
        print(f"  Too few rows with macro vol + distance ({len(inter)}); skip 2×2 table.")
    else:
        med_vol = float(inter["btc_macro_vol_30m"].median())
        hi = inter.filter(pl.col("btc_macro_vol_30m") >= med_vol)
        lo = inter.filter(pl.col("btc_macro_vol_30m") < med_vol)

        def fmt_quadrant(b: pl.DataFrame) -> str:
            n_b = len(b)
            if n_b == 0:
                return "n=0"
            up_pct = float(b["resolved_up"].mean())
            pred = (b["btc_distance_from_strike"] > 0).cast(pl.Int32)
            acc = float((pred == b["resolved_up"]).mean())
            return f"n={n_b:4}  Up={up_pct:5.1%}  acc={acc:5.1%}"

        print(f"  Rows with valid prior vol + distance: n={len(inter)}")
        print(f"  Median btc_macro_vol_30m = {med_vol:.4g} (high ≥ median, low < median)")
        print()
        hdr = f"  {'':30} {'dist > 0 (above strike)':>28} {'dist ≤ 0 (at/below)':>28}"
        sep = "  " + "-" * 30 + "  " + "-" * 28 + "  " + "-" * 28
        print(hdr)
        print(sep)
        print(
            f"  {'High prior vol (≥ median)':<30}  {fmt_quadrant(hi.filter(pl.col('btc_distance_from_strike') > 0)):>28}  "
            f"{fmt_quadrant(hi.filter(pl.col('btc_distance_from_strike') <= 0)):>28}"
        )
        print(
            f"  {'Low prior vol (< median)':<30}  {fmt_quadrant(lo.filter(pl.col('btc_distance_from_strike') > 0)):>28}  "
            f"{fmt_quadrant(lo.filter(pl.col('btc_distance_from_strike') <= 0)):>28}"
        )
        print()
        print("  acc = accuracy of rule (dist > 0) → predict Up (1), else Down (0).")

    # ══════════════════════════════════════════════════════════════════
    section("THREE-WAY INTERACTION — Time remaining × macro vol × distance")
    # ══════════════════════════════════════════════════════════════════
    print("  Context markets with valid btc_macro_vol_30m, time_remaining_ms, distance,")
    print("  and resolution. Each row is assigned high/low vs dataset medians (2×2).")
    print()

    inter3 = df_ctx.filter(
        pl.col("btc_macro_vol_30m").is_not_null()
        & pl.col("time_remaining_ms").is_not_null()
        & pl.col("btc_distance_from_strike").is_not_null()
        & pl.col("resolved_up").is_not_null()
    )
    if len(inter3) < 8:
        print(f"  Too few rows for time × vol interaction ({len(inter3)}); skip.")
    else:
        med_tr3 = float(inter3["time_remaining_ms"].median())
        med_vol3 = float(inter3["btc_macro_vol_30m"].median())
        print(f"  n={len(inter3)}  median time_remaining_ms = {med_tr3:.4g} ms")
        print(f"            median btc_macro_vol_30m = {med_vol3:.4g}")
        print()

        def _up_pct_and_acc(g: pl.DataFrame) -> tuple[str, str, str, str]:
            n_g = len(g)
            if n_g == 0:
                return "0", "N/A", "N/A", "N/A"
            g_pos = g.filter(pl.col("btc_distance_from_strike") > 0)
            g_nonpos = g.filter(pl.col("btc_distance_from_strike") <= 0)
            up_pos = (
                f"{float(g_pos['resolved_up'].mean()):.1%}"
                if len(g_pos) > 0
                else "N/A"
            )
            up_nonpos = (
                f"{float(g_nonpos['resolved_up'].mean()):.1%}"
                if len(g_nonpos) > 0
                else "N/A"
            )
            pred = (g["btc_distance_from_strike"] > 0).cast(pl.Int32)
            acc = f"{float((pred == g['resolved_up']).mean()):.1%}"
            return str(n_g), up_pos, up_nonpos, acc

        groups3 = [
            (
                "High time rem. (≥ median) × High vol (≥ median)",
                inter3.filter(
                    (pl.col("time_remaining_ms") >= med_tr3)
                    & (pl.col("btc_macro_vol_30m") >= med_vol3)
                ),
            ),
            (
                "High time rem. (≥ median) × Low vol (< median)",
                inter3.filter(
                    (pl.col("time_remaining_ms") >= med_tr3)
                    & (pl.col("btc_macro_vol_30m") < med_vol3)
                ),
            ),
            (
                "Low time rem. (< median) × High vol (≥ median)",
                inter3.filter(
                    (pl.col("time_remaining_ms") < med_tr3)
                    & (pl.col("btc_macro_vol_30m") >= med_vol3)
                ),
            ),
            (
                "Low time rem. (< median) × Low vol (< median)",
                inter3.filter(
                    (pl.col("time_remaining_ms") < med_tr3)
                    & (pl.col("btc_macro_vol_30m") < med_vol3)
                ),
            ),
        ]
        hdr3 = (
            f"  {'Cell':<50} {'n':>5}  {'Up%(d>0)':>10}  {'Up%(d≤0)':>10}  {'acc d>0→Up':>12}"
        )
        print(hdr3)
        print("  " + "-" * 96)
        for label, g3 in groups3:
            n_s, up_p, up_z, acc_s = _up_pct_and_acc(g3)
            print(f"  {label:<50} {n_s:>5}  {up_p:>10}  {up_z:>10}  {acc_s:>12}")
        print()
        print("  Up%(d>0) / Up%(d≤0) = fraction Up among dist>0 vs dist≤0 rows.")
        print("  acc d>0→Up = accuracy predicting Up iff dist>0 (else Down).")

    # ══════════════════════════════════════════════════════════════════
    section("TIME BUCKET ACCURACY")
    # ══════════════════════════════════════════════════════════════════
    print("  Context markets with valid btc_macro_vol_30m, time_remaining_ms, distance,")
    print("  and resolution. time_remaining_ms buckets (ms): 0–100, 100–500, 500–1000,")
    print("  1000–2000, 2000–5000, 5000–10000, 10000–20000, 20000+.")
    print("  High/low macro vol uses the global median of btc_macro_vol_30m over all")
    print("  context rows with non-null macro vol (same as bot-entry macro section).")
    print()

    tb_ctx_vol = df_ctx.filter(pl.col("btc_macro_vol_30m").is_not_null())
    TIME_BUCKET_ORDER = [
        "0–100ms",
        "100–500ms",
        "500–1000ms",
        "1000–2000ms",
        "2000–5000ms",
        "5000–10000ms",
        "10000–20000ms",
        "20000+ms",
    ]
    _trb = pl.col("time_remaining_ms")
    time_bucket_expr = (
        pl.when(_trb < 100)
        .then(pl.lit("0–100ms"))
        .when(_trb < 500)
        .then(pl.lit("100–500ms"))
        .when(_trb < 1000)
        .then(pl.lit("500–1000ms"))
        .when(_trb < 2000)
        .then(pl.lit("1000–2000ms"))
        .when(_trb < 5000)
        .then(pl.lit("2000–5000ms"))
        .when(_trb < 10000)
        .then(pl.lit("5000–10000ms"))
        .when(_trb < 20000)
        .then(pl.lit("10000–20000ms"))
        .otherwise(pl.lit("20000+ms"))
        .alias("_time_bucket")
    )

    if len(tb_ctx_vol) == 0:
        print("  No context rows with macro vol; skip.")
    else:
        gmed_tb = float(tb_ctx_vol["btc_macro_vol_30m"].median())
        tb_base = (
            df_ctx.filter(
                pl.col("btc_macro_vol_30m").is_not_null()
                & pl.col("resolved_up").is_not_null()
                & pl.col("time_remaining_ms").is_not_null()
                & (pl.col("time_remaining_ms") >= 0)
                & pl.col("btc_distance_from_strike").is_not_null()
            )
            .with_columns(time_bucket_expr)
        )
        print(
            f"  Rows in table (valid vol + tr + dist + resolution, tr≥0): n={len(tb_base)}"
        )
        print(f"  Global median btc_macro_vol_30m = {gmed_tb:.4g} (high ≥, low <)")
        print()

        hdr_tb = (
            f"  {'Time bucket':<16} {'Vol':<24} {'n':>5}  "
            f"{'Up%(d>0)':>10}  {'Up%(d≤0)':>10}  {'acc d>0→Up':>12}"
        )
        print(hdr_tb)
        print("  " + "-" * 92)

        def _tb_cell_stats(g: pl.DataFrame) -> tuple[str, str, str]:
            g_pos = g.filter(pl.col("btc_distance_from_strike") > 0)
            g_nonpos = g.filter(pl.col("btc_distance_from_strike") <= 0)
            up_pos = (
                f"{float(g_pos['resolved_up'].mean()):.1%}"
                if len(g_pos) > 0
                else "N/A"
            )
            up_nonpos = (
                f"{float(g_nonpos['resolved_up'].mean()):.1%}"
                if len(g_nonpos) > 0
                else "N/A"
            )
            pred = (g["btc_distance_from_strike"] > 0).cast(pl.Int32)
            acc = f"{float((pred == g['resolved_up']).mean()):.1%}"
            return up_pos, up_nonpos, acc

        any_printed = False
        for bkt in TIME_BUCKET_ORDER:
            sub = tb_base.filter(pl.col("_time_bucket") == bkt)
            for vol_label, vol_hi in [
                ("High (≥ median)", True),
                ("Low (< median)", False),
            ]:
                g = (
                    sub.filter(pl.col("btc_macro_vol_30m") >= gmed_tb)
                    if vol_hi
                    else sub.filter(pl.col("btc_macro_vol_30m") < gmed_tb)
                )
                n_c = len(g)
                if n_c < 5:
                    continue
                any_printed = True
                up_p, up_z, acc_s = _tb_cell_stats(g)
                print(
                    f"  {bkt:<16} {vol_label:<24} {n_c:>5}  "
                    f"{up_p:>10}  {up_z:>10}  {acc_s:>12}"
                )

        if not any_printed:
            print("  (no cells with n≥5)")
        else:
            print()
            print("  Up%(d>0) / Up%(d≤0) = fraction Up among dist>0 vs dist≤0 rows.")
            print("  acc d>0→Up = accuracy of rule (dist > 0) → Up, else Down.")

    hrc = compute_hourly_mi_regime_clusters(df_ctx)

    # ══════════════════════════════════════════════════════════════════
    section("TIME BUCKET × REGIME CLUSTER")
    # ══════════════════════════════════════════════════════════════════
    print_time_bucket_x_regime_cluster(df_ctx, hrc)

    # ══════════════════════════════════════════════════════════════════
    section("FILL PRICE ANALYSIS — Traded markets by entry price")
    # ══════════════════════════════════════════════════════════════════
    print("  Buckets use trade_fill_price (trades CSV). Win rate from win column.")
    print()

    _fp = pl.col("trade_fill_price")
    fill_bucket = (
        pl.when(_fp.is_null())
        .then(pl.lit(None).cast(pl.Utf8))
        .when(_fp < 0.10)
        .then(pl.lit("0.00–0.10"))
        .when(_fp < 0.20)
        .then(pl.lit("0.10–0.20"))
        .when(_fp < 0.30)
        .then(pl.lit("0.20–0.30"))
        .when(_fp < 0.50)
        .then(pl.lit("0.30–0.50"))
        .otherwise(pl.lit("0.50+"))
        .alias("_fill_bucket")
    )
    FILL_BUCKET_ORDER = ["0.00–0.10", "0.10–0.20", "0.20–0.30", "0.30–0.50", "0.50+"]

    def _print_fill_bucket_table(subdf: pl.DataFrame, empty_msg: str) -> None:
        tdf = subdf.filter(pl.col("was_traded") & pl.col("trade_fill_price").is_not_null())
        if len(tdf) == 0:
            print(f"  {empty_msg}")
            return
        agg = (
            tdf.with_columns(fill_bucket)
            .filter(pl.col("_fill_bucket").is_not_null())
            .group_by("_fill_bucket")
            .agg(
                pl.len().alias("n"),
                pl.col("win").mean().alias("win_rate"),
                pl.col("pnl_usdc").mean().alias("mean_pnl"),
                pl.col("pnl_usdc").sum().alias("total_pnl"),
            )
        )
        print(f"  {'Bucket':<12} {'n':>6} {'win rate':>10} {'mean PnL':>12} {'total PnL':>12}")
        print("  " + "-" * 56)
        row_map = {r["_fill_bucket"]: r for r in agg.iter_rows(named=True)}
        for b in FILL_BUCKET_ORDER:
            if b not in row_map:
                print(f"  {b:<12} {0:>6} {'N/A':>10} {'N/A':>12} {'N/A':>12}")
                continue
            r = row_map[b]
            wr = r["win_rate"]
            mp = r["mean_pnl"]
            tp = r["total_pnl"]
            wr_s = f"{wr:.1%}" if wr is not None and np.isfinite(wr) else "N/A"
            mp_s = f"{mp:+.4f}" if mp is not None and np.isfinite(mp) else "N/A"
            tp_s = f"{tp:+.4f}" if tp is not None and np.isfinite(tp) else "N/A"
            print(
                f"  {b:<12} {r['n']:>6} {wr_s:>10} {mp_s:>12} {tp_s:>12}"
            )

    _print_fill_bucket_table(df, "No traded rows with non-null fill price.")
    print()
    subsection("By session (Asia / Europe / US)")
    for sess_fp in ["Asia", "Europe", "US"]:
        sdf = df.filter(pl.col("session") == sess_fp)
        print(f"\n  [{sess_fp}]")
        _print_fill_bucket_table(
            sdf, "No traded rows with fill price in this session."
        )

    # ══════════════════════════════════════════════════════════════════
    section("BOT ENTRY MACRO CONTEXT — btc_macro_vol_30m at entry vs universe")
    # ══════════════════════════════════════════════════════════════════
    print("  Compare macro vol on traded rows vs all context markets (both require")
    print("  non-null btc_macro_vol_30m). High-vol regime = at or above global median")
    print("  of btc_macro_vol_30m on context markets with valid macro vol.")
    print()

    ctx_vol = df_ctx.filter(pl.col("btc_macro_vol_30m").is_not_null())
    traded_vol = df.filter(
        pl.col("was_traded") & pl.col("btc_macro_vol_30m").is_not_null()
    )
    if len(ctx_vol) == 0:
        print("  No context rows with macro vol; skip.")
    elif len(traded_vol) == 0:
        print("  No traded rows with macro vol; skip.")
    else:
        gmed = float(ctx_vol["btc_macro_vol_30m"].median())
        tv = traded_vol["btc_macro_vol_30m"]
        cv = ctx_vol["btc_macro_vol_30m"]
        n_hi = int((tv >= gmed).sum())
        frac_hi = n_hi / len(traded_vol)
        print(f"  Context markets (valid macro vol): n={len(ctx_vol)}")
        print(
            f"    mean btc_macro_vol_30m = {float(cv.mean()):.4g}   "
            f"median = {float(cv.median()):.4g}"
        )
        print(f"  Traded markets (valid macro vol): n={len(traded_vol)}")
        print(
            f"    mean btc_macro_vol_30m = {float(tv.mean()):.4g}   "
            f"median = {float(tv.median()):.4g}"
        )
        print()
        print(
            f"  Global median (context, valid vol) = {gmed:.4g}"
        )
        print(
            f"  Trades in high-vol regime (vol ≥ that median): {n_hi}/{len(traded_vol)} "
            f"({frac_hi:.1%})"
        )

    # ══════════════════════════════════════════════════════════════════
    section("REGIME COUNTERFACTUAL — Traded Markets")
    # ══════════════════════════════════════════════════════════════════
    print_regime_counterfactual_traded(df, hrc)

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
    section("EXTENDED FEATURES — Causal + Derived + Macro + Session5 (n={})".format(n_ctx))
    # ══════════════════════════════════════════════════════════════════
    print("  All causal + derived + macro context + session5 features ranked together.")
    print()

    X_ext, _ = build_matrix(df_ctx, EXTENDED_FEATURES)
    mi_ext = mutual_info_classif(X_ext, y_ctx, random_state=42, n_neighbors=3)
    mi_ext_pairs = sorted(zip(EXTENDED_FEATURES, mi_ext), key=lambda x: x[1], reverse=True)

    print(f"  {'Rank':<5} {'Variable':<30} {'MI Score':>10} {'Type'}")
    print(f"  {'-'*55}")
    for i, (feat, score) in enumerate(mi_ext_pairs, 1):
        if feat in SESSION5_FEATURES:
            ftype = "S5 NEW"
        elif feat in MACRO_CONTEXT_FEATURES:
            ftype = "macro"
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
                ftype = _ext_feat_tag(feat)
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
                    ftype = _ext_feat_tag(feat)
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
    section("HOURLY REGIME SCAN")
    # ══════════════════════════════════════════════════════════════════
    print("  Uses market slug epoch seconds to derive UTC hour.")
    print("  For each hour (0–23), prints summary + top MI features (if n>=10).")
    print()

    print(f"  {'hr':>2} {'n':>4} {'Up%':>7} {'mean|d|':>9} {'med|d|':>8} {'%DZ':>7} "
          f"{'top1 (MI)':<32} {'top2 (MI)':<32} {'top3 (MI)':<32}")
    print(f"  {'-'*146}")
    for line in hrc["hour_body_lines"]:
        print(line)
    print_hourly_regime_scan_output(hrc)

    # ══════════════════════════════════════════════════════════════════
    section("TIMEZONE SESSION ANALYSIS")
    # ══════════════════════════════════════════════════════════════════
    print("  Session derived from market slug epoch seconds (UTC).")
    print("  Asia: 00–08  Europe: 08–13  US: 13–21  US/Asia overlap: 21–00\n")

    SESSION_ORDER = ["Asia", "Europe", "US", "US/Asia overlap"]
    session_ord = (
        pl.when(pl.col("session") == "Asia").then(pl.lit(0))
          .when(pl.col("session") == "Europe").then(pl.lit(1))
          .when(pl.col("session") == "US").then(pl.lit(2))
          .when(pl.col("session") == "US/Asia overlap").then(pl.lit(3))
          .otherwise(pl.lit(99))
          .alias("_ord")
    )

    # ── Per-session overview (context markets) ────────────────────────
    subsection("Per-session overview (context markets)")
    sessions_df = pl.DataFrame({"session": SESSION_ORDER})
    per_sess_agg = (
        df_ctx
        .filter(pl.col("session").is_not_null())
        .group_by("session")
        .agg([
            pl.len().alias("n"),
            pl.col("resolved_up").mean().alias("up_pct"),
            pl.col("abs_btc_distance").mean().alias("mean_abs_dist"),
            pl.col("abs_btc_distance").median().alias("median_abs_dist"),
            (pl.col("abs_btc_distance") < 20).mean().alias("dead_zone_pct"),
        ])
    )
    per_sess = (
        sessions_df
        .join(per_sess_agg, on="session", how="left")
        .with_columns(pl.col("n").fill_null(0))
    )

    print(f"  {'Session':<18} {'n':>6} {'Up%':>8} {'mean |dist|':>13} {'median |dist|':>15} {'% dead zone':>12}")
    print(f"  {'-'*80}")
    for row in per_sess.iter_rows(named=True):
        if row["n"] == 0:
            print(f"  {row['session']:<18} {0:>6} {'N/A':>8} {'N/A':>13} {'N/A':>15} {'N/A':>12}")
        else:
            print(f"  {row['session']:<18} {row['n']:>6} {row['up_pct']:>7.1%} "
                  f"{row['mean_abs_dist']:>13.1f} {row['median_abs_dist']:>15.1f} {row['dead_zone_pct']:>11.1%}")

    # ── Per-session dead zone accuracy (|dist| < 20) ──────────────────
    subsection("Per-session dead zone accuracy (|dist| < $20 only)")
    dz_ctx = df_ctx.filter(pl.col("session").is_not_null() & (pl.col("abs_btc_distance") < 20))
    if len(dz_ctx) == 0:
        print("  No dead zone context markets found (|btc_distance| < $20).")
    else:
        dz_stats_agg = (
            dz_ctx
            .group_by("session")
            .agg([
                pl.len().alias("n"),
                pl.col("resolved_up").mean().alias("up_pct"),
                (
                    (pl.col("btc_distance_from_strike") > 0).cast(pl.Int32)
                    == pl.col("resolved_up")
                ).mean().alias("acc"),
            ])
        )
        dz_stats = (
            sessions_df
            .join(dz_stats_agg, on="session", how="left")
            .with_columns(pl.col("n").fill_null(0))
        )
        print(f"  {'Session':<18} {'n':>6} {'Up%':>8} {'btc_dist>0 acc':>16}")
        print(f"  {'-'*55}")
        for row in dz_stats.iter_rows(named=True):
            if row["n"] == 0:
                print(f"  {row['session']:<18} {0:>6} {'N/A':>8} {'N/A':>16}")
            else:
                print(f"  {row['session']:<18} {row['n']:>6} {row['up_pct']:>7.1%} {row['acc']:>15.1%}")

    # ── Per-session MI ranking (top 5 causal features) ────────────────
    subsection("Per-session MI ranking (top causal features)")
    mi_feats = [
        "btc_distance_from_strike",
        "btc_change_5s",
        "btc_change_10s",
        "time_remaining_ms",
        "liq_ratio",
    ]
    for sess in SESSION_ORDER:
        df_s = df_ctx.filter(pl.col("session") == sess)
        n_s = len(df_s)
        if n_s == 0:
            print(f"\n  {sess}: n=0")
            continue
        n_up_s = int(df_s["resolved_up"].sum())
        n_down_s = int(n_s - n_up_s)
        print(f"\n  {sess}: n={n_s}  Up={n_up_s} Down={n_down_s}  Up%={n_up_s/n_s:.1%}")
        if n_up_s == 0 or n_down_s == 0 or n_s < 10:
            print("    → MI skipped (too few samples or only one class)")
            continue

        X_s, y_s = build_matrix(df_s, mi_feats)
        try:
            mi_s = mutual_info_classif(
                X_s, y_s,
                random_state=42,
                n_neighbors=min(3, min(n_up_s, n_down_s))
            )
            mi_pairs = sorted(zip(mi_feats, mi_s), key=lambda x: x[1], reverse=True)
            for i, (feat, score) in enumerate(mi_pairs, 1):
                sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
                bar = "█" * int(score * 40)
                print(f"    {i}. {feat:<30} MI={score:.4f}  {sig} {bar}")
        except Exception:
            print("    → MI computation failed (too few effective samples)")

    # ── Per-session fill price distribution (traded markets only) ─────
    subsection("Per-session fill/PNL distribution (traded markets only)")
    traded_sess = df.filter(pl.col("was_traded") & pl.col("session").is_not_null())
    if len(traded_sess) == 0:
        print("  No traded markets with session available.")
    else:
        traded_stats_agg = (
            traded_sess
            .group_by("session")
            .agg([
                pl.len().alias("n_trades"),
                pl.col("trade_fill_price").mean().alias("mean_fill"),
                pl.col("win").mean().alias("win_rate"),
                pl.col("pnl_usdc").sum().alias("total_pnl"),
            ])
        )
        traded_stats = (
            sessions_df
            .join(traded_stats_agg, on="session", how="left")
            .with_columns(pl.col("n_trades").fill_null(0))
        )
        print(f"  {'Session':<18} {'n trades':>8} {'mean fill':>12} {'win rate':>10} {'total PnL':>12}")
        print(f"  {'-'*66}")
        for row in traded_stats.iter_rows(named=True):
            if row["n_trades"] == 0:
                print(f"  {row['session']:<18} {0:>8} {'N/A':>12} {'N/A':>10} {'N/A':>12}")
            else:
                mf = row["mean_fill"]
                tp = row["total_pnl"]
                mf_str = f"{mf:.3f}" if mf is not None else "N/A"
                tp_str = f"{tp:+.2f}" if tp is not None else "N/A"
                print(f"  {row['session']:<18} {row['n_trades']:>8} {mf_str:>12} {row['win_rate']:>9.1%} {tp_str:>12}")

    # ── Dead zone breakers by session (|dist| < 20) ───────────────────
    subsection("DEAD ZONE BREAKERS BY SESSION (|dist| < $20, context markets)")
    print("  MI + pairwise LOO CV computed WITHIN each session's dead-zone subset.")
    print("  Only sessions with n>=15 dead-zone markets are analyzed.\n")

    dz_all = df_ctx.filter(pl.col("session").is_not_null() & (pl.col("abs_btc_distance") < 20))
    top5_overall = []
    if len(dz_all) >= 15 and int(dz_all["resolved_up"].sum()) not in (0, len(dz_all)):
        X_dz_all, y_dz_all = build_matrix(dz_all, EXTENDED_FEATURES)
        mi_dz_all = mutual_info_classif(
            X_dz_all, y_dz_all,
            random_state=42,
            n_neighbors=min(3, min(int(y_dz_all.sum()), int(len(y_dz_all) - y_dz_all.sum())))
        )
        mi_dz_all_pairs = sorted(zip(EXTENDED_FEATURES, mi_dz_all), key=lambda x: x[1], reverse=True)
        top5_overall = [f for f, s in mi_dz_all_pairs if s > 0][:5]

    # Collect per-session MI for comparison table later
    mi_by_session = {sess: {} for sess in SESSION_ORDER}

    for sess in SESSION_ORDER:
        dz_s = df_ctx.filter(
            (pl.col("session") == sess) &
            (pl.col("abs_btc_distance") < 20)
        )
        n_s = len(dz_s)
        if n_s < 15:
            print(f"  {sess}: dead zone n={n_s} — skip (need >=15)")
            continue

        n_up_s = int(dz_s["resolved_up"].sum())
        n_down_s = int(n_s - n_up_s)
        base_s = max(n_up_s / n_s, n_down_s / n_s)
        print(f"\n  {sess}: dead zone n={n_s}  Up={n_up_s} Down={n_down_s}  Up%={n_up_s/n_s:.1%}")

        if n_up_s == 0 or n_down_s == 0:
            print("    → Skip MI/pairs (only one class in this subset)")
            continue

        # MI across ALL extended features (skip zeros)
        X_s, y_s = build_matrix(dz_s, EXTENDED_FEATURES)
        mi_s = mutual_info_classif(
            X_s, y_s,
            random_state=42,
            n_neighbors=min(3, min(n_up_s, n_down_s))
        )
        mi_pairs = [(f, float(s)) for f, s in zip(EXTENDED_FEATURES, mi_s) if s > 0]
        mi_pairs.sort(key=lambda x: x[1], reverse=True)

        print(f"\n    {'Rank':<5} {'Variable':<30} {'MI Score':>10}")
        print(f"    {'-'*50}")
        if len(mi_pairs) == 0:
            print("    (no nonzero MI features)")
        else:
            for i, (feat, score) in enumerate(mi_pairs, 1):
                sig = "★" if score > 0.10 else ("~" if score > 0.02 else "✗")
                bar = "█" * int(score * 40)
                ftype = _ext_feat_tag(feat)
                print(f"    {i:<5} {feat:<30} {score:>10.4f}  {sig} {bar}{ftype}")

        # Store MI for comparison table (only for overall top5 features)
        if top5_overall:
            mi_map = dict(zip(EXTENDED_FEATURES, [float(x) for x in mi_s]))
            for f in top5_overall:
                mi_by_session[sess][f] = mi_map.get(f, 0.0)

        # Pairwise LOO CV: top 5 accuracies (use top MI candidates)
        print(f"\n    Top pairs inside {sess} dead zone (LOO CV):")
        cand = [f for f, s in mi_pairs if s > 0.01][:10]
        if len(cand) < 2:
            print("    (insufficient nonzero-MI features for pairwise testing)")
            print(f"\n    Dead zone base rate: {base_s:.1%}")
            continue

        pair_results = []
        for f1, f2 in combinations(cand, 2):
            idx1 = EXTENDED_FEATURES.index(f1)
            idx2 = EXTENDED_FEATURES.index(f2)
            X_pair = X_s[:, [idx1, idx2]]
            t = DecisionTreeClassifier(max_depth=2, min_samples_leaf=2, random_state=42)
            scores = cross_val_score(t, X_pair, y_s, cv=LeaveOneOut(), scoring="accuracy")
            pair_results.append((f1, f2, scores.mean()))

        pair_results.sort(key=lambda x: x[2], reverse=True)
        print(f"    {'Var 1':<28} {'Var 2':<28} {'CV Acc':>8}")
        print(f"    {'-'*70}")
        for f1, f2, acc in pair_results[:5]:
            flag = " ★" if pair_results and acc == pair_results[0][2] else ""
            print(f"    {f1:<28} {f2:<28} {acc:>7.1%}{flag}")
        print(f"\n    Dead zone base rate: {base_s:.1%}")

    # Cross-session MI comparison for overall top-5 dead zone features
    if top5_overall:
        print(f"\n  ── Top-5 dead-zone feature MI by session ─────────────────────")
        print(f"  {'Feature':<30} {'Asia':>10} {'Europe':>10} {'US':>10} {'US/Asia':>10}")
        print(f"  {'-'*74}")
        for feat in top5_overall:
            def fmt(sess):
                v = mi_by_session.get(sess, {}).get(feat, None)
                return f"{v:>10.4f}" if v is not None else f"{'N/A':>10}"
            asia = fmt("Asia")
            eur = fmt("Europe")
            us = fmt("US")
            usa = fmt("US/Asia overlap")
            print(f"  {feat:<30} {asia} {eur} {us} {usa}")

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
            ftype = _ext_feat_tag(feat)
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
                  "★ NEW" if (f1 in DERIVED_FEATURES or f2 in DERIVED_FEATURES or
                              f1 in MACRO_CONTEXT_FEATURES or f2 in MACRO_CONTEXT_FEATURES)
                  else "")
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
    reason_res = (df.group_by("reason")
                  .agg([
                      pl.len().alias("n"),
                      pl.col("resolved_up").mean().alias("up_pct"),
                      pl.col("btc_distance_from_strike").mean().alias("avg_dist"),
                      pl.col("btc_distance_from_strike").std().alias("std_dist"),
                      pl.col("feature_source").first().alias("source"),
                  ])
                  .sort("n", descending=True))

    shown = reason_res.filter(pl.col("n") >= 5)
    suppressed = reason_res.filter(pl.col("n") < 5)

    for row in shown.iter_rows(named=True):
        up_pct = row["up_pct"] if row["up_pct"] is not None else 0
        reason = row["reason"] or "(null)"
        avg_d = row["avg_dist"]
        std_d = row["std_dist"]
        dist_str = f"btc_dist={avg_d:>+7.1f}±{std_d:.0f}" if avg_d is not None and std_d is not None else "btc_dist=N/A"
        print(f"  {reason:<28} n={row['n']:<5} Up%={up_pct:>5.1%}  {dist_str}  [{row['source']}]")
    if len(suppressed) > 0:
        sup_codes = len(suppressed)
        sup_markets = int(suppressed["n"].sum())
        print(f"\n  Suppressed: {sup_codes} reason codes with n<5 ({sup_markets} markets total)")

    # ══════════════════════════════════════════════════════════════════
    section("SIGNALS-ONLY MARKETS — What Are We Missing?")
    # ══════════════════════════════════════════════════════════════════
    sig_only = df.filter(pl.col("feature_source") == "signals")
    n_sig_only = len(sig_only)

    if n_sig_only > 0:
        print(f"  Markets only in signals CSV (no context data): {n_sig_only}")
        print()
        sig_reasons = (sig_only.group_by("reason")
                       .agg([
                           pl.len().alias("n"),
                           pl.col("resolved_up").mean().alias("up_pct"),
                           pl.col("resolution_source").first().alias("res_source"),
                       ])
                       .sort("n", descending=True))

        shown = sig_reasons.filter(pl.col("n") >= 5)
        suppressed = sig_reasons.filter(pl.col("n") < 5)

        for row in shown.iter_rows(named=True):
            up_pct = row["up_pct"] if row["up_pct"] is not None else 0
            reason = row["reason"] or "(null)"
            print(f"    {reason:<28} n={row['n']:<5} Up%={up_pct:>5.1%}  resolved via: {row['res_source']}")
        if len(suppressed) > 0:
            sup_codes = len(suppressed)
            sup_markets = int(suppressed["n"].sum())
            print(f"\n    Suppressed: {sup_codes} reason codes with n<5 ({sup_markets} markets total)")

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