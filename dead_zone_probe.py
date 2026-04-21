"""
dead_zone_probe.py — Dead zone (|btc_distance| < 20) MI vs trades cross-check.

Loads context via entry-signal-first reduction (same as analyze.py).
Does not run analyze.py main pipeline.
"""

from __future__ import annotations

import math

import numpy as np
import polars as pl
from sklearn.feature_selection import mutual_info_classif

from analyze import (
    CONTEXT_FILE,
    EXTENDED_FEATURES,
    attach_btc_macro_context_columns,
    build_matrix,
    load_context,
    load_trades,
)


def _fmt3(x: float | None) -> str:
    if x is None or (isinstance(x, float) and (math.isnan(x) or math.isinf(x))):
        return "nan"
    return f"{float(x):.3f}"


def _anecdote_note(n: int) -> str:
    return " (anecdote tier: n<10)" if n < 10 else ""


def build_context_entry_feature_frame() -> pl.DataFrame:
    """Entry-signal-first rows + context resolution + derived/macro features (context only)."""
    ctx_entry = load_context(CONTEXT_FILE, reduction="entry_signal_first", print_stats=False)
    ctx_res = load_context(CONTEXT_FILE, reduction="min_positive_time_remaining", print_stats=False)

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

    combined = (
        ctx_entry.join(ctx_resolution, on="market_slug", how="inner")
        .with_columns(
            [
                pl.lit("context").alias("feature_source"),
                pl.col("ctx_resolved_up").alias("resolved_up"),
            ]
        )
    )

    combined = combined.with_columns(
        pl.col("btc_distance_from_strike").abs().alias("abs_btc_distance")
    )

    combined = combined.with_columns(
        pl.col("market_slug")
        .str.extract(r"(\d{10,})$")
        .cast(pl.Int64, strict=False)
        .alias("slug_epoch_s")
    )

    combined = combined.with_columns(
        [
            pl.col("btc_change_5s").abs().alias("btc_volatility_5s"),
            pl.col("btc_change_10s").abs().alias("btc_volatility_10s"),
        ]
    )

    combined = combined.with_columns(
        (pl.col("btc_change_5s") - pl.col("btc_change_10s") / 2.0).alias("btc_acceleration")
    )

    combined = combined.with_columns(
        pl.when((pl.col("btc_distance_from_strike") > 0) & (pl.col("btc_change_5s") > 0))
        .then(pl.lit(1.0))
        .when((pl.col("btc_distance_from_strike") < 0) & (pl.col("btc_change_5s") < 0))
        .then(pl.lit(1.0))
        .when((pl.col("btc_distance_from_strike") > 0) & (pl.col("btc_change_5s") < 0))
        .then(pl.lit(-1.0))
        .when((pl.col("btc_distance_from_strike") < 0) & (pl.col("btc_change_5s") > 0))
        .then(pl.lit(-1.0))
        .otherwise(pl.lit(0.0))
        .alias("momentum_alignment")
    )

    combined = combined.with_columns(pl.col("slug_epoch_s").alias("slug_unix"))
    combined = combined.with_columns((pl.col("slug_unix") - 300).alias("prev_slug_unix"))
    combined = combined.with_columns(
        (pl.lit("btc-updown-5m-") + pl.col("prev_slug_unix").cast(pl.Utf8)).alias("prev_market_slug")
    )

    resolution_lookup = combined.select(["market_slug", "resolved_up"]).rename(
        {"market_slug": "prev_market_slug", "resolved_up": "prev_resolved_up"}
    )

    combined = combined.join(resolution_lookup, on="prev_market_slug", how="left")

    combined = combined.with_columns(
        pl.when(pl.col("prev_resolved_up").is_null())
        .then(pl.lit(None).cast(pl.Float64))
        .when(pl.col("prev_resolved_up") == 1)
        .then(pl.lit(1.0))
        .otherwise(pl.lit(0.0))
        .alias("prev_was_up")
    )

    combined = attach_btc_macro_context_columns(combined)
    return combined


def _mi_for_bucket(df: pl.DataFrame) -> dict[str, float]:
    """MI per feature vs resolved_up; empty bucket -> nan for all."""
    out = {f: float("nan") for f in EXTENDED_FEATURES}
    n = len(df)
    if n == 0:
        return out
    X, y = build_matrix(df, EXTENDED_FEATURES)
    if len(np.unique(y)) < 2:
        for i, f in enumerate(EXTENDED_FEATURES):
            out[f] = 0.0
        return out
    mi = mutual_info_classif(X, y, random_state=42, n_neighbors=3)
    for i, f in enumerate(EXTENDED_FEATURES):
        out[f] = float(mi[i])
    return out


def _bucket_label_counts(df: pl.DataFrame) -> tuple[int, int, int, float]:
    n = len(df)
    if n == 0:
        return 0, 0, 0, float("nan")
    up = int(df.filter(pl.col("resolved_up") == 1).height)
    down = int(df.filter(pl.col("resolved_up") == 0).height)
    pct = 100.0 * up / n if n else float("nan")
    return n, up, down, pct


def _median_split_stats(df: pl.DataFrame, feat: str) -> list[tuple[str, int, float, float]]:
    """Rows: (label, n, win_rate, mean_pnl). Skip arms with n < 3."""
    rows_out: list[tuple[str, int, float, float]] = []
    if feat not in df.columns or len(df) == 0:
        return rows_out
    vals = df[feat].to_numpy()
    pnl = df["pnl_usdc"].to_numpy()
    win = df["win"].to_numpy()
    mask = np.asarray([v is not None and np.isfinite(float(v)) for v in vals])
    if int(mask.sum()) < 3:
        return rows_out
    vfinite = np.asarray([float(x) for x in vals[mask]])
    win_m = win[mask]
    pnl_m = pnl[mask]
    med = float(np.median(vfinite))
    above = vfinite > med
    below = ~above
    for label, sel in (("Above median", above), ("Below median", below)):
        n = int(sel.sum())
        if n < 3:
            continue
        w = win_m[sel]
        p = pnl_m[sel]
        wr = float(np.mean(w)) if n else float("nan")
        mp = float(np.mean(p)) if n else float("nan")
        rows_out.append((label, n, wr, mp))
    return rows_out


def main() -> None:
    ctx_full = build_context_entry_feature_frame()

    dz = ctx_full.filter(pl.col("btc_distance_from_strike").abs() < 20)
    inner_ctx = dz.filter(pl.col("btc_distance_from_strike").abs() < 10)
    outer_ctx = dz.filter(
        pl.col("btc_distance_from_strike").abs() >= 10,
        pl.col("btc_distance_from_strike").abs() < 20,
    )

    # ── Step 1 ─────────────────────────────────────────────────────────────
    print("=== STEP 1 — Context dead zone buckets (entry-signal-first, |dist| < 20) ===")
    n_in, up_in, down_in, pct_in = _bucket_label_counts(inner_ctx)
    n_out, up_out, down_out, pct_out = _bucket_label_counts(outer_ctx)
    print(
        f"Inner  |dist| < 10: n={n_in}{_anecdote_note(n_in)}  Up={up_in}  Down={down_in}  Up%={_fmt3(pct_in)}"
    )
    print(
        f"Outer  10 <= |dist| < 20: n={n_out}{_anecdote_note(n_out)}  Up={up_out}  Down={down_out}  Up%={_fmt3(pct_out)}"
    )

    # ── Step 2 ─────────────────────────────────────────────────────────────
    print()
    print("=== STEP 2 — Mutual information vs resolved_up (extended features) ===")
    mi_inner = _mi_for_bucket(inner_ctx)
    mi_outer = _mi_for_bucket(outer_ctx)

    ranked: list[tuple[str, float, float, float]] = []
    for f in EXTENDED_FEATURES:
        a = mi_inner[f]
        b = mi_outer[f]
        mx = max(
            a if not math.isnan(a) else float("-inf"),
            b if not math.isnan(b) else float("-inf"),
        )
        if math.isinf(mx):
            mx = float("nan")
        ranked.append((f, a, b, mx))

    ranked.sort(key=lambda t: (t[3] if not math.isnan(t[3]) else -1), reverse=True)

    print(f"{'feature':<32} {'MI_inner':>12} {'MI_outer':>12} {'max':>12}  note")
    for f, a, b, mx in ranked:
        hi = (not math.isnan(mx)) and mx > 0.10
        tag = "* [MI>0.10]" if hi else ""
        print(
            f"{f:<32} {_fmt3(a):>12} {_fmt3(b):>12} {_fmt3(mx):>12}  {tag}"
        )

    # Top 3 by max MI for step 4
    top3 = [t[0] for t in ranked[:3] if not (math.isnan(t[3]) or t[3] == float("-inf"))]

    # ── Step 3 — trades ───────────────────────────────────────────────────
    print()
    print("=== STEP 3 — Trades in dead zone (joined to entry-signal-first context) ===")
    trades = load_trades()
    n_tr = len(trades)
    feat_cols = [c for c in EXTENDED_FEATURES if c in ctx_full.columns]
    join_cols = ["market_slug", "btc_distance_from_strike"] + feat_cols
    join_cols = list(dict.fromkeys(join_cols))

    ctx_for_join = ctx_full.select([c for c in join_cols if c in ctx_full.columns])
    tj = trades.join(ctx_for_join, on="market_slug", how="inner")
    n_joined = len(tj)
    print(
        f"Trades rows after load_trades (Up/Down only): n={n_tr}  "
        f"Joined to context (have entry features): n={n_joined}"
    )

    tdz = tj.filter(pl.col("btc_distance_from_strike").abs() < 20)
    t_inner = tdz.filter(pl.col("btc_distance_from_strike").abs() < 10)
    t_outer = tdz.filter(
        pl.col("btc_distance_from_strike").abs() >= 10,
        pl.col("btc_distance_from_strike").abs() < 20,
    )

    def _trade_bucket_print(name: str, dff: pl.DataFrame) -> None:
        n = len(dff)
        if n == 0:
            print(
                f"{name}: n=0{_anecdote_note(n)}  wins=0  win_rate=nan  total_pnl=nan  mean_pnl=nan"
            )
            return
        wins = int(dff.filter(pl.col("win") == 1).height)
        wr = wins / n
        total_pnl = float(dff["pnl_usdc"].sum())
        mean_pnl = float(dff["pnl_usdc"].mean())
        print(
            f"{name}: n={n}{_anecdote_note(n)}  wins={wins}  win_rate={_fmt3(wr)}  "
            f"total_pnl={_fmt3(total_pnl)}  mean_pnl={_fmt3(mean_pnl)}"
        )

    _trade_bucket_print("Inner  |dist| < 10", t_inner)
    _trade_bucket_print("Outer  10 <= |dist| < 20", t_outer)

    # ── Step 4 — median splits for top 3 ─────────────────────────────────
    print()
    print("=== STEP 4 — Median splits (top 3 features by max MI from Step 2) ===")
    for feat in top3:
        for bucket_name, dfb in (
            ("Inner |dist|<10", t_inner),
            ("Outer 10<=|dist|<20", t_outer),
        ):
            bn = len(dfb)
            bucket_note = _anecdote_note(bn)
            rows = _median_split_stats(dfb, feat)
            if not rows:
                print(
                    f"{bucket_name} | {feat} | (no split with n>=3 per arm) "
                    f"(bucket n={bn}){bucket_note}"
                )
                continue
            for label, n_arm, wr, mp in rows:
                arm_note = _anecdote_note(n_arm)
                print(
                    f"{bucket_name} | {feat} | {label} | n={n_arm} | "
                    f"win_rate={_fmt3(wr)} | mean_pnl={_fmt3(mp)}"
                    f"{arm_note}"
                )

    # ── Step 5 — survivors ────────────────────────────────────────────────
    print()
    print("=== STEP 5 — Summary ===")
    survivors: list[str] = []
    for f, a, b, mx in ranked:
        if math.isnan(mx) or mx <= 0.10:
            continue
        ok_any = False
        for dfb in (t_inner, t_outer):
            stats = _median_split_stats(dfb, f)
            if len(stats) < 2:
                continue
            by_label = {s[0]: s for s in stats}
            if "Above median" in by_label and "Below median" in by_label:
                wr_a = by_label["Above median"][2]
                wr_b = by_label["Below median"][2]
                if abs(wr_a - wr_b) > 0.15:
                    ok_any = True
                    break
        if ok_any:
            survivors.append(f)

    print(
        "Candidates surviving both samples: features with MI > 0.10 in context "
        "AND win-rate differential > 15% across median split in trades "
        "(both arms n>=3; |wr_above - wr_below| > 0.15 in at least one bucket)."
    )
    if survivors:
        for s in survivors:
            print(f"  {s}")
    else:
        print("  (none)")


if __name__ == "__main__":
    main()
