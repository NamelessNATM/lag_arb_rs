"""
predictor.py — What predicts market resolution direction (Up vs Down)?

Predicts RESOLUTION not win/loss. Finds which variables and combinations
at entry time correlate with whether the market resolved Up or Down.

Then separately checks whether the bot's side selection logic aligns
with the best predictors found.

PROOF OF CONCEPT — n=30 is too small for conclusions.
Results are directional indicators only.

Usage: python3 predictor.py
"""

import polars as pl
import numpy as np
from itertools import combinations
from sklearn.tree import DecisionTreeClassifier, export_text
from sklearn.feature_selection import mutual_info_classif
from sklearn.metrics import accuracy_score
import warnings
warnings.filterwarnings("ignore")

TRADES_FILE  = "crash_trades.csv"
CONTEXT_FILE = "crash_context.csv"

def section(title):
    print(f"\n{'═'*60}")
    print(f"  {title}")
    print(f"{'═'*60}")

# ── Load and join ─────────────────────────────────────────────────────────────

def load():
    trades = pl.read_csv(TRADES_FILE, infer_schema_length=0).with_columns([
        pl.col("fill_price").cast(pl.Float64),
        pl.col("pnl_usdc").cast(pl.Float64),
        pl.col("cost_usdc").cast(pl.Float64),
        pl.col("liq_ratio_at_entry").cast(pl.Float64),
        pl.col("time_remaining_ms").cast(pl.Float64),
    ])

    resolved = trades.filter(pl.col("resolved").is_in(["Up", "Down"]))

    # Target: market resolution as binary (Up=1, Down=0)
    resolved = resolved.with_columns([
        pl.when(pl.col("resolved") == "Up")
          .then(pl.lit(1)).otherwise(pl.lit(0))
          .alias("resolved_up"),
        # Also compute win for bot alignment check later
        pl.when(
            ((pl.col("side") == "yes") & (pl.col("resolved") == "Up")) |
            ((pl.col("side") == "no")  & (pl.col("resolved") == "Down"))
        ).then(pl.lit(1)).otherwise(pl.lit(0)).alias("win")
    ])

    context = pl.read_csv(CONTEXT_FILE, infer_schema_length=0).with_columns([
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
        pl.col("liq_ratio_max_in_window").cast(pl.Float64, strict=False),
        pl.col("flood_duration_ms").cast(pl.Float64, strict=False),
        pl.col("fill_price").cast(pl.Float64, strict=False),
        pl.col("fill_usdc").cast(pl.Float64, strict=False),
        pl.col("time_remaining_ms").cast(pl.Float64, strict=False),
    ]).with_columns(
        pl.col("timestamp").str.slice(11, 2).cast(pl.Int32).alias("utc_hour")
    )

    # Traded rows only
    traded_ctx = context.filter(pl.col("reason").is_in(["traded", "partial_fill"]))

    # Join context with resolution outcome — include all trades CSV variables
    outcomes = resolved.select([
        "market_slug", "resolved_up", "win", "side",
        "fill_price", "liq_ratio_at_entry", "time_remaining_ms",
        "fill_liquidity", "shares_bought", "cost_usdc"
    ])
    joined = traded_ctx.join(outcomes, on="market_slug", how="inner")

    # Encode side as numeric (yes=1, no=0)
    joined = joined.with_columns(
        pl.when(pl.col("side") == "yes").then(pl.lit(1.0)).otherwise(pl.lit(0.0)).alias("side_num")
    )

    return joined

# ── Feature list ──────────────────────────────────────────────────────────────

FEATURES = [
    # BTC position and movement
    "btc_price",
    "strike_price",
    "btc_distance_from_strike",
    "btc_change_5s",
    "btc_change_10s",
    # Oracle
    "oracle_price",
    "oracle_lag",
    # Orderbook prices
    "yes_ask",
    "yes_bid",
    "yes_mid",
    "no_ask",
    "no_bid",
    "no_mid",
    # Orderbook liquidity
    "yes_ask_liquidity",
    "no_ask_liquidity",
    # Signal strength
    "liq_ratio",
    "liq_ratio_max_in_window",
    "flood_duration_ms",
    # Fill / position
    "fill_price",
    "fill_usdc",
    "fill_liquidity",
    "shares_bought",
    "cost_usdc",
    # Timing
    "time_remaining_ms",
    "utc_hour",
    # Bot side selection
    "side_num",
]

def build_matrix(df, features):
    rows = []
    for row in df.iter_rows(named=True):
        r = []
        for f in features:
            v = row.get(f, None)
            try:
                r.append(float(v) if v is not None else 0.0)
            except:
                r.append(0.0)
        rows.append(r)
    X = np.array(rows)
    y = np.array(df["resolved_up"].to_list())
    return X, y

# ── Analysis ──────────────────────────────────────────────────────────────────

def run():
    df = load()
    n = len(df)
    n_up   = df["resolved_up"].sum()
    n_down = n - n_up

    section("DATASET OVERVIEW")
    print(f"  Total traded rows with context : {n}")
    print(f"  Resolved Up                    : {n_up}")
    print(f"  Resolved Down                  : {n_down}")
    print(f"  Base rate (Up)                 : {n_up/n:.1%}")
    print(f"\n  ⚠  n={n} — proof of concept only. No statistical conclusions.")

    X, y = build_matrix(df, FEATURES)

    # ── 1. Mutual information — individual variable correlation ───────────────
    section("MUTUAL INFORMATION — Individual Variable Correlation with Resolution")
    print("  Higher score = more information about whether market resolves Up or Down.")
    print("  Score of 0 = no information. Not a causal claim.")
    print()

    mi = mutual_info_classif(X, y, random_state=42)
    mi_pairs = sorted(zip(FEATURES, mi), key=lambda x: x[1], reverse=True)

    print(f"  {'Variable':<35} {'MI Score':>10}")
    print(f"  {'-'*47}")
    for feat, score in mi_pairs:
        bar = "█" * int(score * 50)
        print(f"  {feat:<35} {score:>10.4f}  {bar}")

    # ── 2. Decision tree — combination search ─────────────────────────────────
    section("DECISION TREE — Best Variable Combinations")
    print("  Tree finds splits that best separate Up vs Down resolution.")
    print("  Max depth 3 = max 3 variables combined.")
    print()

    tree = DecisionTreeClassifier(max_depth=3, min_samples_leaf=2, random_state=42)
    tree.fit(X, y)
    train_acc = accuracy_score(y, tree.predict(X))

    print(f"  Training accuracy: {train_acc:.1%}  (n={n}, overfit expected at small n)")
    print(f"  Base rate accuracy: {max(n_up/n, n_down/n):.1%}  (always predict majority)")
    print()
    print("  Tree structure (variable splits that separate Up from Down):")
    print()
    tree_text = export_text(tree, feature_names=FEATURES, max_depth=3)
    for line in tree_text.split("\n"):
        print(f"    {line}")

    # Feature importance from tree
    print()
    print("  Feature importance from tree (how much each variable contributes):")
    print(f"  {'Variable':<35} {'Importance':>10}")
    print(f"  {'-'*47}")
    importances = sorted(
        zip(FEATURES, tree.feature_importances_),
        key=lambda x: x[1], reverse=True
    )
    for feat, imp in importances:
        if imp > 0:
            bar = "█" * int(imp * 40)
            print(f"  {feat:<35} {imp:>10.4f}  {bar}")

    # ── 3. Pairwise combinations ──────────────────────────────────────────────
    section("PAIRWISE COMBINATIONS — Top Variable Pairs")
    print("  Tests every 2-variable combination. Finds best pairs for")
    print("  predicting resolution direction.")
    print()

    pair_results = []
    for f1, f2 in combinations(FEATURES, 2):
        idx1 = FEATURES.index(f1)
        idx2 = FEATURES.index(f2)
        X_pair = X[:, [idx1, idx2]]
        t = DecisionTreeClassifier(max_depth=2, min_samples_leaf=2, random_state=42)
        t.fit(X_pair, y)
        acc = accuracy_score(y, t.predict(X_pair))
        pair_results.append((f1, f2, acc))

    pair_results.sort(key=lambda x: x[2], reverse=True)
    base_rate = max(n_up/n, n_down/n)

    print(f"  {'Variable 1':<30} {'Variable 2':<30} {'Accuracy':>10}")
    print(f"  {'-'*72}")
    for f1, f2, acc in pair_results[:15]:
        lift = acc - base_rate
        flag = " ← best lift" if lift == max(r[2]-base_rate for r in pair_results) else ""
        print(f"  {f1:<30} {f2:<30} {acc:>10.1%}{flag}")

    print()
    print(f"  Base rate (always predict majority): {base_rate:.1%}")
    print(f"  Any pair above {base_rate:.1%} has some predictive value.")

    # ── 4. Bot alignment check ────────────────────────────────────────────────
    section("BOT ALIGNMENT — Does Bot's Side Selection Match Best Predictors?")
    print("  Checks: when the top variable predicts Up, does the bot bet YES?")
    print("  When it predicts Down, does the bot bet NO?")
    print()

    top_feature = mi_pairs[0][0]
    top_idx = FEATURES.index(top_feature)
    top_vals = X[:, top_idx]
    threshold = np.median(top_vals)

    print(f"  Top MI variable : {top_feature}")
    print(f"  Median threshold: {threshold:.4f}")
    print()

    # Check which direction the variable predicts Up
    above_thresh_up = y[top_vals > threshold].mean() if (top_vals > threshold).sum() > 0 else 0
    below_thresh_up = y[top_vals <= threshold].mean() if (top_vals <= threshold).sum() > 0 else 0
    high_predicts_up = above_thresh_up > below_thresh_up

    print(f"  Above threshold → Up rate: {above_thresh_up:.1%}")
    print(f"  Below threshold → Up rate: {below_thresh_up:.1%}")
    print(f"  Direction: {'HIGH value predicts Up' if high_predicts_up else 'LOW value predicts Up'}")
    print()

    # Check top predictor accuracy on resolution
    correct = sum(
        1 for val, res in zip(top_vals, y)
        if (high_predicts_up and val > threshold and res == 1) or
           (high_predicts_up and val <= threshold and res == 0) or
           (not high_predicts_up and val <= threshold and res == 1) or
           (not high_predicts_up and val > threshold and res == 0)
    )
    print(f"  Top predictor accuracy on resolution: {correct}/{n} ({correct/n:.1%})")
    print()

    sides = df["side"].to_list()

    aligned = misaligned = 0
    for val, side, res in zip(top_vals, sides, y):
        if high_predicts_up:
            predictor_says_up = val > threshold
        else:
            predictor_says_up = val <= threshold
        bot_says_up = side == "yes"
        if predictor_says_up == bot_says_up:
            aligned += 1
        else:
            misaligned += 1

    print(f"  Bot side selection aligned with top predictor   : {aligned}/{n} ({aligned/n:.1%})")
    print(f"  Bot side selection misaligned with top predictor: {misaligned}/{n} ({misaligned/n:.1%})")

    # ── 5. Resolution rate by variable buckets ────────────────────────────────
    section("RESOLUTION RATE BY VARIABLE — Direct Bucketing")
    print("  For each variable, buckets the data and shows what % resolved Up.")
    print("  Look for buckets where Up% diverges strongly from base rate.")
    print(f"  Base rate: {n_up/n:.1%} Up")
    print()

    key_vars = [f for f, _ in mi_pairs[:8]]

    for feat in key_vars:
        idx = FEATURES.index(feat)
        vals = X[:, idx]
        p33 = np.percentile(vals, 33)
        p67 = np.percentile(vals, 67)

        buckets = [
            ("low",  vals <= p33),
            ("mid",  (vals > p33) & (vals <= p67)),
            ("high", vals > p67),
        ]

        print(f"  {feat}:")
        for label, mask in buckets:
            n_b = mask.sum()
            if n_b == 0: continue
            up_b = y[mask].sum()
            print(f"    {label:<6} n={n_b:>3}  Up%={up_b/n_b:>6.1%}  "
                  f"{'▲ above base' if up_b/n_b > n_up/n + 0.10 else '▼ below base' if up_b/n_b < n_up/n - 0.10 else '~ near base'}")
        print()

    # ── Summary ───────────────────────────────────────────────────────────────
    section("SUMMARY")
    print(f"  Top 5 individual predictors of resolution direction:")
    for i, (feat, score) in enumerate(mi_pairs[:5], 1):
        print(f"  {i}. {feat:<35} MI={score:.4f}")
    print()
    print(f"  Top pair combination:")
    print(f"     {pair_results[0][0]} + {pair_results[0][1]}")
    print(f"     Accuracy: {pair_results[0][2]:.1%}")
    print()
    print(f"  ⚠  All results are proof of concept at n={n}.")
    print(f"  ⚠  Decision tree will overfit at this sample size.")
    print(f"  ⚠  Use to generate hypotheses, not draw conclusions.")

if __name__ == "__main__":
    run()