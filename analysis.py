"""
session4_monitor.py — Run after every new trade to track Session 4 live.
Usage: python3 session4_monitor.py
"""

import polars as pl
from math import sqrt
from scipy.stats import binomtest
from datetime import datetime, timezone

TRADES_FILE  = "crash_trades.csv"
SIGNALS_FILE = "crash_signals.csv"
CONTEXT_FILE = "crash_context.csv"

def break_even_wr(p):
    fee_share_ratio = p * 0.25 * ((p * (1 - p)) ** 2)
    net = (1.0 - fee_share_ratio) / p
    return 1.0 / (1.0 + net)

def ev_per_dollar(pnl, cost):
    return pnl / cost if cost > 0 else float("nan")

def binom_p(wins, n, be):
    if n == 0: return float("nan")
    return binomtest(wins, n, be, alternative="greater").pvalue

def load_trades():
    df = pl.read_csv(TRADES_FILE, infer_schema_length=0).with_columns([
        pl.col("fill_price").cast(pl.Float64),
        pl.col("pnl_usdc").cast(pl.Float64),
        pl.col("cost_usdc").cast(pl.Float64),
        pl.col("liq_ratio_at_entry").cast(pl.Float64),
        pl.col("time_remaining_ms").cast(pl.Float64),
        pl.col("shares_bought").cast(pl.Float64),
    ])
    resolved = df.filter(pl.col("resolved").is_in(["Up", "Down"]))
    resolved = resolved.with_columns(
        pl.when(
            ((pl.col("side") == "yes") & (pl.col("resolved") == "Up")) |
            ((pl.col("side") == "no")  & (pl.col("resolved") == "Down"))
        ).then(pl.lit(1)).otherwise(pl.lit(0)).alias("win")
    )
    return df, resolved

def load_signals():
    return pl.read_csv(SIGNALS_FILE, infer_schema_length=0).with_columns([
        pl.col("fill_price").cast(pl.Float64, strict=False),
        pl.col("fill_usdc").cast(pl.Float64, strict=False),
        pl.col("liq_ratio").cast(pl.Float64, strict=False),
    ])

def load_context():
    try:
        return pl.read_csv(CONTEXT_FILE, infer_schema_length=0).with_columns([
            pl.col("fill_price").cast(pl.Float64, strict=False),
            pl.col("btc_distance_from_strike").cast(pl.Float64, strict=False),
            pl.col("btc_change_5s").cast(pl.Float64, strict=False),
            pl.col("btc_change_10s").cast(pl.Float64, strict=False),
            pl.col("flood_duration_ms").cast(pl.Float64, strict=False),
            pl.col("liq_ratio").cast(pl.Float64, strict=False),
            pl.col("liq_ratio_max_in_window").cast(pl.Float64, strict=False).clip(0, 9999),
            pl.col("fill_usdc").cast(pl.Float64, strict=False),
        ])
    except:
        return None

def sep(title=""):
    if title:
        print(f"\n{'─'*55}")
        print(f"  {title}")
        print(f"{'─'*55}")
    else:
        print(f"{'─'*55}")

def run():
    df_all, resolved = load_trades()
    signals = load_signals()
    context = load_context()

    n_total    = len(df_all)
    n_resolved = len(resolved)
    n_pending  = n_total - n_resolved
    n_wins     = resolved["win"].sum() if n_resolved > 0 else 0
    total_pnl  = resolved["pnl_usdc"].sum() if n_resolved > 0 else 0.0
    total_cost = resolved["cost_usdc"].sum() if n_resolved > 0 else 0.0

    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    print(f"\n{'═'*55}")
    print(f"  SESSION 4 MONITOR — {now}")
    print(f"{'═'*55}")
    print(f"  Trades total     : {n_total}  (resolved: {n_resolved}, pending: {n_pending})")

    if n_resolved == 0:
        print("  No resolved trades yet.")
        return

    # ── Core EV metrics ──────────────────────────────────────────────────────
    sep("CORE METRICS")
    wr   = n_wins / n_resolved
    mf   = resolved["fill_price"].mean()
    be   = break_even_wr(mf)
    ev   = ev_per_dollar(total_pnl, total_cost)
    pval = binom_p(n_wins, n_resolved, be)

    print(f"  EV / dollar      : {ev:+.4f}  ({'POSITIVE ✅' if ev > 0 else 'NEGATIVE ❌'})")
    print(f"  Total P&L        : ${total_pnl:+.2f}  on ${total_cost:.2f} deployed")
    print(f"  Win rate         : {wr:.1%}  (be={be:.1%}, p={pval:.3f}{'**' if pval < 0.05 else ''})")
    print(f"  Mean fill price  : {mf:.4f}")

    # ── Fill price distribution ───────────────────────────────────────────────
    sep("FILL PRICE DISTRIBUTION")
    buckets = [("≤0.30", 0.0, 0.30), ("0.30–0.40", 0.30, 0.40),
               ("0.40–0.50", 0.40, 0.50), ("0.50–0.60", 0.50, 0.60),
               (">0.60 ⚠",  0.60, 1.00)]
    print(f"  {'Bucket':<14} {'n':>4}  {'ev/$':>8}  {'pnl':>8}  {'cost':>7}")
    for label, lo, hi in buckets:
        sub = resolved.filter((pl.col("fill_price") >= lo) & (pl.col("fill_price") < hi))
        n = len(sub)
        if n == 0: continue
        pnl = sub["pnl_usdc"].sum()
        cst = sub["cost_usdc"].sum()
        ev_b = ev_per_dollar(pnl, cst)
        flag = " ← PRICE CAP LEAK" if lo >= 0.60 and n > 0 else ""
        print(f"  {label:<14} {n:>4}  {ev_b:>+8.3f}  ${pnl:>7.2f}  ${cst:>6.2f}{flag}")

    # ── Side breakdown ────────────────────────────────────────────────────────
    sep("YES vs NO")
    print(f"  {'Side':<6} {'n':>4}  {'wr':>6}  {'ev/$':>8}  {'pnl':>8}")
    for side_label, side_val in [("YES", "yes"), ("NO", "no")]:
        sub = resolved.filter(pl.col("side") == side_val)
        n = len(sub)
        if n == 0: continue
        w   = sub["win"].sum()
        pnl = sub["pnl_usdc"].sum()
        cst = sub["cost_usdc"].sum()
        print(f"  {side_label:<6} {n:>4}  {w/n:>6.1%}  {ev_per_dollar(pnl,cst):>+8.3f}  ${pnl:>7.2f}")

    # ── Variable sizing check ─────────────────────────────────────────────────
    sep("VARIABLE SIZING")
    try:
        sig_trades = signals.filter(pl.col("reason").is_in(["traded", "partial_fill"]))
        partial = signals.filter(pl.col("reason") == "partial_fill")
        full    = signals.filter(pl.col("reason") == "traded")
        n_insuf = signals.filter(pl.col("reason") == "insufficient_liquidity").shape[0]
        n_cap   = signals.filter(pl.col("reason") == "above_price_cap").shape[0]
        print(f"  Full fills ($20)    : {len(full)}")
        print(f"  Partial fills (<$20): {len(partial)}")
        print(f"  Skipped (< $1)      : {n_insuf}")
        print(f"  Price cap blocks    : {n_cap}")
        if len(partial) > 0:
            avg_partial = partial["fill_usdc"].mean()
            print(f"  Avg partial size    : ${avg_partial:.2f}")
    except Exception as e:
        print(f"  (signals CSV read error: {e})")

    # ── Ceiling inference from above_price_cap context rows ──────────────────
    if context is not None:
        sep("CEILING INFERENCE (above_price_cap rows)")
        cap_rows = context.filter(pl.col("reason") == "above_price_cap")

        all_ctx = context.with_columns(
            pl.col("yes_ask").cast(pl.Float64, strict=False)
        )

        n_cap_ctx = len(cap_rows)

        if n_cap_ctx == 0:
            print("  No above_price_cap rows in context yet.")
        else:
            print(f"  Cap rows in context     : {n_cap_ctx}")
            print(f"  Traded rows with outcome: {n_resolved}")
            print()

            # Distribution of rejected fill prices
            print("  Rejected fill price distribution:")
            for label, lo, hi in [("0.60–0.65", 0.60, 0.65), ("0.65–0.70", 0.65, 0.70),
                                   ("0.70–0.75", 0.70, 0.75), ("0.75–0.80", 0.75, 0.80),
                                   ("0.80–0.90", 0.80, 0.90), ("0.90–0.95", 0.90, 0.95),
                                   (">0.95",     0.95, 1.00)]:
                n = cap_rows.filter(
                    (pl.col("fill_price") >= lo) & (pl.col("fill_price") < hi)
                ).shape[0]
                if n == 0: continue
                pct = n / n_cap_ctx * 100
                bar = "█" * int(pct / 3)
                print(f"    {label:<12}: {n:>5} ({pct:>4.1f}%) {bar}")

            print()
            # Compare context variables: traded rows vs cap rows
            # If cap rows look similar to winning traded rows on key variables,
            # they might have been profitable
            traded_ctx = context.filter(pl.col("reason").is_in(["traded", "partial_fill"]))

            if len(traded_ctx) > 0:
                print("  Context variable comparison (traded vs blocked):")
                print(f"  {'Variable':<30} {'Traded':>10} {'Blocked':>10}")
                print(f"  {'-'*52}")

                for col in ["btc_distance_from_strike", "btc_change_5s",
                            "flood_duration_ms", "liq_ratio"]:
                    t_mean = traded_ctx[col].mean()
                    c_mean = cap_rows[col].mean()
                    t_str = f"{t_mean:>+10.2f}" if t_mean is not None else "       n/a"
                    c_str = f"{c_mean:>+10.2f}" if c_mean is not None else "       n/a"
                    print(f"  {col:<30} {t_str} {c_str}")

                print()
                print("  Interpretation:")
                print("  If blocked rows have similar context to traded rows →")
                print("  cap may be too conservative at those fill prices.")
                print("  If blocked rows have weaker context (lower flood_duration,")
                print("  smaller distance) → cap is correctly filtering them out.")
            cap_slugs = cap_rows["market_slug"].unique().to_list()

            # Apply bot's entry logic to cap rows to infer side
            # liq_ratio < 0.10 → buy YES (bet Up)
            # liq_ratio > 10.0 → buy NO (bet Down)
            print()
            print("  Bot signal logic applied to blocked trades:")
            print("  (liq_ratio < 0.10 → YES, liq_ratio > 10.0 → NO)")
            print()

            cap_with_side = cap_rows.with_columns([
                pl.col("liq_ratio").cast(pl.Float64, strict=False),
                pl.col("yes_ask").cast(pl.Float64, strict=False),
                pl.col("no_ask").cast(pl.Float64, strict=False),
            ]).with_columns(
                pl.when(pl.col("liq_ratio") < 0.10).then(pl.lit("yes"))
                  .when(pl.col("liq_ratio") > 10.0).then(pl.lit("no"))
                  .otherwise(pl.lit("unknown"))
                  .alias("inferred_side")
            )

            yes_signals = cap_with_side.filter(pl.col("inferred_side") == "yes").shape[0]
            no_signals  = cap_with_side.filter(pl.col("inferred_side") == "no").shape[0]
            print(f"    Would have bet YES (Up) : {yes_signals}")
            print(f"    Would have bet NO (Down): {no_signals}")
            print()

            # Now check resolution against inferred side per market
            correct_signal = incorrect_signal = unresolved_signal = 0
            for slug in cap_slugs:
                slug_rows = all_ctx.filter(pl.col("market_slug") == slug).sort("timestamp")
                last_ya = slug_rows["yes_ask"].drop_nulls().tail(1)
                if len(last_ya) == 0:
                    unresolved_signal += 1
                    continue
                ya = last_ya[0]
                if ya >= 0.95:
                    resolution = "Up"
                elif ya <= 0.05:
                    resolution = "Down"
                else:
                    unresolved_signal += 1
                    continue

                slug_cap = cap_with_side.filter(pl.col("market_slug") == slug)
                for row in slug_cap.iter_rows(named=True):
                    inferred = row["inferred_side"]
                    if inferred == "unknown":
                        unresolved_signal += 1
                        continue
                    if (inferred == "yes" and resolution == "Up") or \
                       (inferred == "no" and resolution == "Down"):
                        correct_signal += 1
                    else:
                        incorrect_signal += 1

            total_signal = correct_signal + incorrect_signal
            if total_signal > 0:
                signal_wr = correct_signal / total_signal
                print(f"    Signal correct  : {correct_signal} / {total_signal}  ({signal_wr:.1%})")
                print(f"    Signal incorrect: {incorrect_signal} / {total_signal}  ({1-signal_wr:.1%})")
                print(f"    Unresolvable    : {unresolved_signal}")
                print()
                if signal_wr > 0.79:
                    print("    → Signal STRONGER on blocked trades than traded (>79%)")
                elif signal_wr > 0.60:
                    print("    → Signal present on blocked trades but weaker than traded")
                else:
                    print("    → Signal weak or absent on blocked trades")

            # Use same logic as bot: last yes_ask per market before rollover
            # yes_ask >= 0.95 → Up, yes_ask <= 0.05 → Down, else unknown
            print()
            print("  Resolution inference for blocked trades:")
            print("  (applying bot's orderbook resolution logic to cap rows)")
            print()

            # Get last yes_ask per market slug from context CSV
            all_ctx = context.with_columns(
                pl.col("yes_ask").cast(pl.Float64, strict=False)
            )

            # For each market slug in cap rows, get the last yes_ask logged
            resolved_up = resolved_down = unresolvable = 0
            correct_would_trade = incorrect_would_trade = 0

            for slug in cap_slugs:
                slug_rows = all_ctx.filter(pl.col("market_slug") == slug).sort("timestamp")
                if len(slug_rows) == 0:
                    unresolvable += 1
                    continue

                last_yes_ask = slug_rows["yes_ask"].drop_nulls().tail(1)
                if len(last_yes_ask) == 0:
                    unresolvable += 1
                    continue

                ya = last_yes_ask[0]
                if ya >= 0.95:
                    resolution = "Up"
                    resolved_up += 1
                elif ya <= 0.05:
                    resolution = "Down"
                    resolved_down += 1
                else:
                    unresolvable += 1
                    continue

                # For each cap row in this slug, check if the bot would have won
                slug_cap = cap_rows.filter(pl.col("market_slug") == slug)
                for row in slug_cap.iter_rows(named=True):
                    side = row.get("side", "")
                    if side == "yes" and resolution == "Up":
                        correct_would_trade += 1
                    elif side == "no" and resolution == "Down":
                        correct_would_trade += 1
                    elif side in ["yes", "no"]:
                        incorrect_would_trade += 1

            total_resolvable = resolved_up + resolved_down
            total_cap_slugs = len(cap_slugs)

            print(f"    Unique markets blocked : {total_cap_slugs}")
            print(f"    Resolved Up            : {resolved_up}")
            print(f"    Resolved Down          : {resolved_down}")
            print(f"    Unresolvable           : {unresolvable}")

            if correct_would_trade + incorrect_would_trade > 0:
                inferred_wr = correct_would_trade / (correct_would_trade + incorrect_would_trade)
                total_cap_trades = correct_would_trade + incorrect_would_trade
                print()
                print(f"    Inferred win rate on blocked trades: {inferred_wr:.1%}")
                print(f"    Would have won : {correct_would_trade}")
                print(f"    Would have lost: {incorrect_would_trade}")
                print(f"    (across {total_cap_trades} cap rows with resolvable outcomes)")

                # EV inference per fill price bucket
                print()
                print("    Inferred EV/$ if cap removed (by fill price bucket):")
                print(f"    {'Bucket':<14} {'n':>5}  {'inf_wr':>8}  {'be_wr':>8}  {'inf_ev/$':>10}")
                for label, lo, hi in [("0.60–0.70", 0.60, 0.70), ("0.70–0.80", 0.70, 0.80),
                                       ("0.80–0.90", 0.80, 0.90), ("0.90–0.95", 0.90, 0.95)]:
                    bucket_cap = cap_rows.filter(
                        (pl.col("fill_price") >= lo) & (pl.col("fill_price") < hi)
                    )
                    if len(bucket_cap) == 0:
                        continue
                    b_correct = b_incorrect = 0
                    for row in bucket_cap.iter_rows(named=True):
                        slug = row["market_slug"]
                        slug_rows = all_ctx.filter(pl.col("market_slug") == slug).sort("timestamp")
                        last_ya = slug_rows["yes_ask"].drop_nulls().tail(1)
                        if len(last_ya) == 0:
                            continue
                        ya = last_ya[0]
                        if ya >= 0.95:
                            res = "Up"
                        elif ya <= 0.05:
                            res = "Down"
                        else:
                            continue
                        side = row.get("side", "")
                        if (side == "yes" and res == "Up") or (side == "no" and res == "Down"):
                            b_correct += 1
                        elif side in ["yes", "no"]:
                            b_incorrect += 1
                    n_b = b_correct + b_incorrect
                    if n_b == 0:
                        continue
                    wr_b = b_correct / n_b
                    mid_fill = (lo + hi) / 2
                    be_b = break_even_wr(mid_fill)
                    # EV/$ = wr * (1/fill - 1) - (1-wr)
                    net_per_dollar = (1.0 / mid_fill) - 1
                    ev_b = wr_b * net_per_dollar - (1 - wr_b)
                    print(f"    {label:<14} {n_b:>5}  {wr_b:>8.1%}  {be_b:>8.1%}  {ev_b:>+10.3f}")



    if context is not None:
        sep("UTC HOUR ANALYSIS")
        traded_ctx_hour = context.filter(pl.col("reason").is_in(["traded", "partial_fill"]))

        if len(traded_ctx_hour) > 0:
            traded_ctx_hour = traded_ctx_hour.with_columns(
                pl.col("timestamp").str.slice(11, 2).cast(pl.Int32).alias("utc_hour")
            )
            trade_outcomes_hour = resolved.select(["market_slug", "win", "pnl_usdc", "cost_usdc"])
            joined_hour = traded_ctx_hour.join(trade_outcomes_hour, on="market_slug", how="left")

            if "win" in joined_hour.columns:
                print(f"  {'Hour (UTC)':<14} {'n':>4}  {'wr':>6}  {'ev/$':>8}  {'flood_ms':>10}  regime")
                print(f"  {'-'*62}")
                for hour in sorted(joined_hour["utc_hour"].unique().to_list()):
                    sub = joined_hour.filter(pl.col("utc_hour") == hour)
                    n = len(sub)
                    if n == 0: continue
                    w   = sub["win"].sum()
                    wr  = w / n
                    pnl = sub["pnl_usdc"].sum()
                    cst = sub["cost_usdc"].sum()
                    ev  = ev_per_dollar(pnl, cst)
                    flood = sub["flood_duration_ms"].mean()
                    flood_str = f"{flood:.0f}ms" if flood is not None else "n/a"
                    regime = "Dubai day" if 4 <= hour < 14 else "US hours" if hour >= 14 else "overlap"
                    print(f"  {hour:02d}:00–{hour+1:02d}:00       {n:>4}  {wr:>6.1%}  {ev:>+8.3f}  {flood_str:>10}  {regime}")

                print()
                print(f"  {'Regime':<16} {'n':>4}  {'wr':>6}  {'ev/$':>8}  {'avg_flood':>10}")
                print(f"  {'-'*50}")
                dubai = joined_hour.filter((pl.col("utc_hour") >= 4) & (pl.col("utc_hour") < 14))
                us    = joined_hour.filter(pl.col("utc_hour") >= 14)
                for label, sub in [("Dubai daytime", dubai), ("US hours", us)]:
                    n = len(sub)
                    if n == 0: continue
                    w   = sub["win"].sum()
                    pnl = sub["pnl_usdc"].sum()
                    cst = sub["cost_usdc"].sum()
                    ev  = ev_per_dollar(pnl, cst)
                    flood = sub["flood_duration_ms"].mean()
                    flood_str = f"{flood:.0f}ms" if flood is not None else "n/a"
                    print(f"  {label:<16} {n:>4}  {w/n:>6.1%}  {ev:>+8.3f}  {flood_str:>10}")
        else:
            print("  No traded rows in context yet.")

    if context is not None:
        sep("DIRECTIONAL SIGNALS (context CSV)")
        traded_ctx = context.filter(pl.col("reason").is_in(["traded", "partial_fill"]))
        n_ctx = len(traded_ctx)

        if n_ctx > 0:
            # Join with resolved trades to get win column
            trade_outcomes = resolved.select(["market_slug", "win", "pnl_usdc"])
            joined = traded_ctx.join(trade_outcomes, on="market_slug", how="left")

            if "win" in joined.columns:
                wins_ctx   = joined.filter(pl.col("win") == 1)
                losses_ctx = joined.filter(pl.col("win") == 0)

                print(f"  Traded rows in context  : {n_ctx}")
                print()

                def safe_mean(df, col):
                    v = df[col].mean()
                    return f"{v:>+8.2f}" if v is not None else "     n/a"

                # BTC distance from strike
                print(f"  btc_distance_from_strike:")
                print(f"    Wins  mean: {safe_mean(wins_ctx, 'btc_distance_from_strike')}")
                print(f"    Losses mean:{safe_mean(losses_ctx, 'btc_distance_from_strike')}")

                # BTC momentum
                print(f"  btc_change_5s:")
                print(f"    Wins  mean: {safe_mean(wins_ctx, 'btc_change_5s')}")
                print(f"    Losses mean:{safe_mean(losses_ctx, 'btc_change_5s')}")

                # Flood duration
                def safe_mean_ms(df, col):
                    v = df[col].mean()
                    return f"{v:>8.0f}ms" if v is not None else "     n/ams"

                print(f"  flood_duration_ms:")
                print(f"    Wins  mean: {safe_mean_ms(wins_ctx, 'flood_duration_ms')}")
                print(f"    Losses mean:{safe_mean_ms(losses_ctx, 'flood_duration_ms')}")

                # Dead zone check — losses where abs(btc_distance) < 50
                dead_zone_losses = losses_ctx.filter(
                    pl.col("btc_distance_from_strike").abs() < 50
                )
                dead_zone_wins = wins_ctx.filter(
                    pl.col("btc_distance_from_strike").abs() < 50
                )
                print(f"\n  Dead zone (|distance| < $50):")
                print(f"    Wins  in dead zone: {len(dead_zone_wins)}")
                print(f"    Losses in dead zone: {len(dead_zone_losses)}")
                if len(dead_zone_losses) + len(dead_zone_wins) > 0:
                    dz_loss_rate = len(dead_zone_losses) / (len(dead_zone_losses) + len(dead_zone_wins))
                    print(f"    Loss rate in dead zone: {dz_loss_rate:.1%}")

                # Momentum alignment check
                # For YES trades: positive btc_change_5s = momentum aligned
                # For NO trades: negative btc_change_5s = momentum aligned
                joined2 = joined.with_columns(
                    pl.when(
                        ((pl.col("side") == "yes") & (pl.col("btc_change_5s") > 0)) |
                        ((pl.col("side") == "no")  & (pl.col("btc_change_5s") < 0))
                    ).then(pl.lit(1)).otherwise(pl.lit(0)).alias("momentum_aligned")
                )
                aligned     = joined2.filter(pl.col("momentum_aligned") == 1)
                not_aligned = joined2.filter(pl.col("momentum_aligned") == 0)
                print(f"\n  Momentum alignment (btc_change_5s in predicted direction):")
                if len(aligned) > 0:
                    wr_a = aligned["win"].mean()
                    print(f"    Aligned     n={len(aligned):>3}  wr={wr_a:.1%}")
                if len(not_aligned) > 0:
                    wr_na = not_aligned["win"].mean()
                    print(f"    Not aligned n={len(not_aligned):>3}  wr={wr_na:.1%}")
            else:
                print("  Waiting for resolved trades to join with context.")
        else:
            print("  No traded rows in context CSV yet.")
    else:
        print("\n  crash_context.csv not found — skipping directional analysis.")

    # ── US Hours deep dive ───────────────────────────────────────────────────
    sep("US HOURS DEEP DIVE (14:00–00:00 UTC only)")
    if context is not None:
        traded_ctx_us = context.filter(
            pl.col("reason").is_in(["traded", "partial_fill"])
        ).with_columns(
            pl.col("timestamp").str.slice(11, 2).cast(pl.Int32).alias("utc_hour")
        ).filter(pl.col("utc_hour") >= 14)

        if len(traded_ctx_us) > 0:
            trade_outcomes_us = resolved.select([
                "market_slug", "win", "pnl_usdc", "cost_usdc",
                "side", "fill_price", "liq_ratio_at_entry"
            ])
            us_joined = traded_ctx_us.join(
                trade_outcomes_us, on="market_slug", how="left"
            )

            if "win" in us_joined.columns:
                us_resolved = us_joined.filter(pl.col("win").is_not_null())
                n_us = len(us_resolved)
                w_us = us_resolved["win"].sum()
                pnl_us = us_resolved["pnl_usdc"].sum()
                cst_us = us_resolved["cost_usdc"].sum()
                ev_us  = ev_per_dollar(pnl_us, cst_us)
                mf_us  = us_resolved["fill_price"].mean()
                be_us  = break_even_wr(mf_us)
                pval_us = binom_p(w_us, n_us, be_us)

                print(f"  n={n_us}  WR={w_us/n_us:.1%}  EV/$={ev_us:+.4f}  "
                      f"P&L=${pnl_us:+.2f}  be={be_us:.1%}  p={pval_us:.3f}"
                      f"{'**' if pval_us < 0.05 else ''}")
                print()

                # YES vs NO within US hours
                print(f"  {'Side':<6} {'n':>4}  {'wr':>6}  {'ev/$':>8}  {'pnl':>8}  {'mean_fill':>10}")
                print(f"  {'-'*50}")
                for side_val, side_label in [("yes", "YES"), ("no", "NO")]:
                    sub = us_resolved.filter(pl.col("side") == side_val)
                    n = len(sub)
                    if n == 0: continue
                    w   = sub["win"].sum()
                    pnl = sub["pnl_usdc"].sum()
                    cst = sub["cost_usdc"].sum()
                    mf  = sub["fill_price"].mean()
                    print(f"  {side_label:<6} {n:>4}  {w/n:>6.1%}  "
                          f"{ev_per_dollar(pnl,cst):>+8.3f}  ${pnl:>7.2f}  {mf:>10.4f}")

                print()

                # Fill price buckets within US hours
                print(f"  Fill bucket (US hours only):")
                print(f"  {'Bucket':<14} {'n':>4}  {'ev/$':>8}  {'pnl':>8}  {'cost':>7}")
                for label, lo, hi in [("≤0.30", 0.0, 0.30), ("0.30–0.40", 0.30, 0.40),
                                       ("0.40–0.50", 0.40, 0.50), ("0.50–0.60", 0.50, 0.60),
                                       (">0.60", 0.60, 1.00)]:
                    sub = us_resolved.filter(
                        (pl.col("fill_price") >= lo) & (pl.col("fill_price") < hi)
                    )
                    n = len(sub)
                    if n == 0: continue
                    pnl = sub["pnl_usdc"].sum()
                    cst = sub["cost_usdc"].sum()
                    print(f"  {label:<14} {n:>4}  {ev_per_dollar(pnl,cst):>+8.3f}  "
                          f"${pnl:>7.2f}  ${cst:>6.2f}")

                print()

                # Liq ratio buckets within US hours
                print(f"  Liq ratio (US hours only):")
                print(f"  {'Ratio':<14} {'n':>4}  {'wr':>6}  {'ev/$':>8}  {'mean_fill':>10}")
                for label, lo, hi in [("< 0.03", 0.0, 0.03), ("0.03–0.07", 0.03, 0.07),
                                       ("0.07–0.10", 0.07, 0.10), ("10–15", 10.0, 15.0),
                                       ("15–50", 15.0, 50.0), (">50", 50.0, 9999.0)]:
                    sub = us_resolved.filter(
                        (pl.col("liq_ratio_at_entry").cast(pl.Float64, strict=False) >= lo) &
                        (pl.col("liq_ratio_at_entry").cast(pl.Float64, strict=False) < hi)
                    )
                    n = len(sub)
                    if n == 0: continue
                    w   = sub["win"].sum()
                    pnl = sub["pnl_usdc"].sum()
                    cst = sub["cost_usdc"].sum()
                    mf  = sub["fill_price"].mean()
                    print(f"  {label:<14} {n:>4}  {w/n:>6.1%}  "
                          f"{ev_per_dollar(pnl,cst):>+8.3f}  {mf:>10.4f}")

                # Momentum within US hours
                print()
                print(f"  Momentum alignment (US hours only):")
                us_with_mom = us_joined.with_columns(
                    pl.col("btc_change_5s").cast(pl.Float64, strict=False)
                ).with_columns(
                    pl.when(
                        ((pl.col("side") == "yes") & (pl.col("btc_change_5s") > 0.5)) |
                        ((pl.col("side") == "no")  & (pl.col("btc_change_5s") < -0.5))
                    ).then(pl.lit("aligned"))
                    .when(pl.col("btc_change_5s").abs() <= 0.5)
                    .then(pl.lit("flat"))
                    .otherwise(pl.lit("misaligned"))
                    .alias("mom_state")
                )
                for state in ["aligned", "flat", "misaligned"]:
                    sub = us_with_mom.filter(pl.col("mom_state") == state)
                    n = len(sub)
                    if n == 0: continue
                    w   = sub["win"].sum()
                    pnl = sub["pnl_usdc"].sum()
                    cst = sub["cost_usdc"].sum()
                    print(f"    {state:<12}: n={n:>3}  wr={w/n:>6.1%}  "
                          f"ev/$={ev_per_dollar(pnl,cst):>+7.3f}")
        else:
            print("  No US hours trades in context yet.")
    else:
        print("  Context CSV required for this section.")


    sep("LAST 5 RESOLVED TRADES")
    last5 = resolved.sort("timestamp_ms").tail(5)

    if context is not None:
        traded_ctx_last5 = context.filter(
            pl.col("reason").is_in(["traded", "partial_fill"])
        ).with_columns([
            pl.col("flood_duration_ms").cast(pl.Float64, strict=False),
            pl.col("btc_change_5s").cast(pl.Float64, strict=False),
            pl.col("btc_distance_from_strike").cast(pl.Float64, strict=False),
            pl.col("liq_ratio").cast(pl.Float64, strict=False),
        ])
        last5 = last5.join(
            traded_ctx_last5.select([
                "market_slug", "flood_duration_ms",
                "btc_change_5s", "btc_distance_from_strike", "liq_ratio"
            ]),
            on="market_slug", how="left"
        )
        print(f"  {'':2} {'slug':<26} {'side':<5} {'fill':>6} {'cost':>6} {'res':<6} {'pnl':>8} {'flood':>8} {'mom5s':>7} {'dist':>8} {'ratio':>8}")
        print(f"  {'-'*95}")
        for row in last5.iter_rows(named=True):
            slug_short = row["market_slug"][-18:]
            icon = "✅" if row["win"] == 1 else "❌"
            flood = f"{row['flood_duration_ms']:.0f}ms" if row.get("flood_duration_ms") is not None else "n/a"
            mom   = f"{row['btc_change_5s']:>+.1f}" if row.get("btc_change_5s") is not None else "n/a"
            dist  = f"{row['btc_distance_from_strike']:>+.1f}" if row.get("btc_distance_from_strike") is not None else "n/a"
            ratio = f"{row['liq_ratio']:.3f}" if row.get("liq_ratio") is not None else "n/a"
            print(f"  {icon} {slug_short:<26} {row['side']:<5} {row['fill_price']:>6.4f} "
                  f"${row['cost_usdc']:>5.2f} {row['resolved']:<6} ${row['pnl_usdc']:>+7.2f} "
                  f"{flood:>8} {mom:>7} {dist:>8} {ratio:>8}")
    else:
        print(f"  {'':2} {'slug':<26} {'side':<5} {'fill':>6} {'cost':>6} {'res':<6} {'pnl':>8}")
        print(f"  {'-'*68}")
        for row in last5.iter_rows(named=True):
            slug_short = row["market_slug"][-18:]
            icon = "✅" if row["win"] == 1 else "❌"
            print(f"  {icon} {slug_short:<26} {row['side']:<5} {row['fill_price']:>6.4f} "
                  f"${row['cost_usdc']:>5.2f} {row['resolved']:<6} ${row['pnl_usdc']:>+7.2f}")

    # ── Running EV trend (last 10 vs overall) ─────────────────────────────────
    sep("EV TREND")
    if n_resolved >= 10:
        last10 = resolved.sort("timestamp_ms").tail(10)
        ev_last10 = ev_per_dollar(last10["pnl_usdc"].sum(), last10["cost_usdc"].sum())
        print(f"  EV/$ overall  : {ev:+.4f}")
        print(f"  EV/$ last 10  : {ev_last10:+.4f}  {'improving ↑' if ev_last10 > ev else 'declining ↓'}")
    else:
        print(f"  EV/$ overall  : {ev:+.4f}  (need 10+ trades for trend)")

    print(f"\n{'═'*55}\n")

if __name__ == "__main__":
    run()