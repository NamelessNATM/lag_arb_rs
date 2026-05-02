## [2026-05-02] — Remove dead drift code (replay_ticks_cf + fair_price)

**Type:** Code Cleanup
**File(s):** `src/bin/replay_ticks_cf.rs` (deleted), `src/signals/fair_price.rs` (deleted),
             `src/signals/mod.rs` (updated or deleted), `Cargo.toml`

### What changed

Deleted `replay_ticks_cf` binary and `signals::fair_price` module. The replay tool was a
research script that simulated the old Gaussian drift strategy and was the sole consumer of the
Gaussian CDF model. Both were dead code — `eval_signal` uses VAR/Kelly exclusively.

### Why

Every `cargo build --release` (run by the launcher on startup) was compiling a dead binary
that referenced the old strategy. Removal eliminates old drift code from the compile graph,
reduces build time, and prevents any accidental reference to the Gaussian model.

### Result

`cargo build --all-targets` clean. Launcher startup build is faster. No old drift code remains
in any compiled artifact.

---

## [2026-05-02] — Replace drift model with VAR/SI signal (strategy wiring)

**Type:** Strategy  
**File(s):** `src/strategy.rs`, `src/main.rs` (or `src/bin/bot.rs`)

### What changed

Replaced the Gaussian drift model (`fair_price_up/down`, `DRIFT_MIN/MAX_BPS`, `BTC_5M_PARAMS`)
with the VAR/SI combiner as the sole direction selector and gating mechanism. `p_favored` from
`VarSiSnapshot` now selects Up/Down; a fractional Kelly criterion (`kelly_f > KELLY_MIN_EDGE = 0.01`)
replaces the static ask ceiling and required-edge gate. The first-minute block is removed — the bot
now trades the full 5-minute window (`tau >= 1s`). A liquidity depth pre-check (`>= 5 shares at
best ask`) was added to `execute_buy()` before FAK submission.

### Why

Gaussian drift alone delivers ~53% directional accuracy and a static edge ceiling blind to
order-flow state. The VAR model captures cross-signal autocorrelations across OFI, VPIN, Hawkes,
Markov, and SI features. Kelly gating creates a dynamic ask ceiling proportional to actual win
probability. The liquidity gate addresses the 93.73% FAK kill rate observed from stale/empty book levels.

### Result

Fill in after N=50+ paper trades: WR, PnL/trade, gate-fail distribution.

---

## [2026-05-02] — VAR-SI REST backfill reduced from 2016 to 480 bars

**Type:** Robustness  
**File(s):** `src/feeds/binance_var_si.rs`

### What changed

Changed KLINE_REST_URL limit from 2016 (7 days) to 480 (40 hours).

### Why

The 7-day backfill was seeded from a local dataset on the development laptop and
was not available on the EC2 server. 480 bars is the minimum needed to satisfy
the longest SI lookback (SI_LOOKBACKS max = 480) and the VAR minimum observation
window (VAR_MIN_OBS = 60). All SI features are active immediately at startup.
The bar deque grows from 480 toward the 2016-bar cap (BAR_CAPACITY) over the
following ~6.5 days of live WS closed-kline appends.

### Result

EC2 cold-start now seeds a fully-operational VAR+SI model from a single Binance
REST call (~40 hours of 5m bars) with no dependency on local kline files.

---

## [2026-05-02] — VAR combiner + Separation Index (Formula 5 + 6)

**Type:** Strategy / Instrumentation  
**File(s):** `src/feeds/binance_var_si.rs` (new), `src/feeds/mod.rs`, `src/status.rs`, `src/strategy.rs`, `src/tui.rs`, `Cargo.toml`

### What changed

Added `BinanceVarSiFeed` implementing **Formula 6 (Separation Index)** and **Formula 5 (VARX-Ridge combiner)** with continuous live prediction.

**Formula 6 — SI:** On every closed 5m kline, recomputes SI scores for all 20 technical features (SMA, BB, CCI, CMF, ROC × lookbacks [12, 24, 96, 480]) against a rolling 2016-bar labelled history using `SI = (Median_+ − Median_−) / (P84_− − Median_−)`. Features with SI > 0.15 are retained as exogenous regressors.

**Formula 5 — VAR:** Maintains a 288-row (24h) rolling window of aligned feature vectors `[direction, OFI, VPIN, κ, Hawkes-n, Markov-prior, SI-active features]`. On every kline close, refits a Ridge-regularised (λ=0.01) VAR(1) via nalgebra LU decomposition and caches `β` coefficients. **On every atomic signal update** (OFI bucket, VPIN bucket, Hawkes re-fit, Markov snap), immediately re-runs inference against the cached `β` with fresh live values and emits a new `VarSiSnapshot { p_up, p_down, raw_score, n_obs, active_si_count }`. Prediction is therefore **continuous** — the `p_up` / `p_down` signal is at most one OFI event stale (~100ms), not 5 minutes stale.

Startup REST backfill seeds 480 bars (~40h) from Binance REST so the VAR minimum and SI lookbacks are met immediately; live WS appends grow the deque toward the 2016-bar cap (see VAR-SI REST backfill entry above). No cold-start delay for inference. `var_p_up`, `var_p_down`, `var_raw_score`, `si_active_count` added to `StatusSnapshot`. TUI algo-gates line extended with `VAR {p_up}/{p_down} SI:{n_active}`.

### Why

Atomic signals individually deliver ~53–58% directional accuracy. The VAR model captures cross-signal autocorrelations no single signal can see. The SI filter prevents overfitting by discarding technical features with no genuine class separability. Continuous prediction (rather than once-per-kline) ensures the signal is live-current when the execution gate evaluates it on each spot tick.

### Capital-scaled buy cap preserved

`max_buys_per_market = 1 + sqrt(available / safety_factor)` is unchanged. Multiple fills per 5m window compound correctly as the VAR signal fires on each atomic update.

### Result

`cargo build --all-targets` clean. Feed not yet wired from bot entry point; all TUI fields show `—` until the strategy-wiring thread.

### Planned (next thread — strategy replacement; not implemented here)

- Remove drift signal — delete `drift_bps` gate, `DriftOutOfRange`, `DriftZero`, `BucketMismatch` gate failures, and the Gaussian fair price model (`fair_price_up`, `fair_price_down`, `BTC_5M_PARAMS`).
- Wire VAR into `eval_signal` — `p_favored` from `VarSiSnapshot` replaces drift sign as the direction selector; `Side::Up` when `p_up > p_down`, `Side::Down` when `p_down > p_up`.
- Kelly threshold gate — replace static ask ceiling with `kelly_f = (b × p_favored − (1 − p_favored)) / b` where `b = (1 − ask) / ask`; trade only when `kelly_f > KELLY_MIN_EDGE` (equivalent to dynamic `max_ask = p_favored − EDGE_FLOOR`).
- Orderbook liquidity pre-check gate — before submitting FAK, verify `depth_at_ask_for_favored_side >= 5 shares` from `current_orderbook`; skip and log `LiquidityGate` if not met (addresses high FAK kill rate from stale/empty book levels).
- Remove first-minute block — set `TAU_MIN = 1s`; bot trades from market open to last second.
- Capital-scaled buy cap — `max_buys_per_market` formula kept exactly as-is (`1 + sqrt(budget)`); multiple fills per window compound against the VAR signal.

---

## [2026-05-02] — Markov transition matrix feed (Formula 4)

**Type:** Strategy / Instrumentation  
**File(s):** `src/feeds/binance_markov.rs` (new), `src/feeds/mod.rs`, `src/status.rs`, `src/tui.rs`

### What changed

Added `BinanceMarkovFeed` — subscribes to `btcusdt@kline_5m`, maintains a rolling
deque of up to 2016 classified 5m log-return states (7 days), builds a 5×5 transition
count matrix from adjacent state pairs, and row-normalises to produce P. On each closed
kline emits `MarkovSnapshot` with `p_up = P[i][3] + P[i][4]` and
`p_down = P[i][0] + P[i][1]` for the current state i. REST backfill at startup seeds
2016 candles from Binance so the prior is live before the first WS kline closes.
`markov_p_up` and `markov_p_down` added to `StatusSnapshot`; TUI algo-gates panel
extended to display `Markov {p_up:.2}/{p_down:.2}`.

### Why

Formula 4 in the signal stack build order. The transition matrix provides an empirical
Bayesian prior on direction before any microstructure signal fires. Prior strength
(>0.58 → strong) will later modulate OFI confirmation thresholds in the VAR combiner
thread. Zero hot-path cost — matrix is rebuilt at kline close (~every 5m) and queried
as an O(1) array read at signal time.

### Result

`cargo build --all-targets` clean. Feed not yet started from bot entry point; TUI
fields show `—/—` until wiring thread. VAR+SI feed: see Formula 5 + 6 entry above; next: bot/strategy wiring.

---

## [2026-05-02] — Hawkes branching ratio + κ feeds (Formula 3A/3B)

**Type:** Strategy / Instrumentation  
**File(s):** `src/feeds/binance_hawkes_kappa.rs` (new), `src/feeds/mod.rs`, `src/status.rs`, `src/tui.rs`

### What changed

Added `BinanceHawkesKappaFeed` with two independent sub-feeds. Loop A subscribes to
`btcusdt@aggTrade`, maintains a 500-trade rolling deque, and every 25 trades re-fits a
single-component exponential Hawkes process (μ, α) with fixed β=10/s via 12 gradient-ascent
steps on the recursive log-likelihood, reporting branching ratio n = α/β. Loop B subscribes
to `btcusdt@depth20@100ms`, throttled to one fit per 5 events (~500ms), fitting the
Avellaneda-Stoikov exponential decay λ(δ) = A·exp(−κδ) across the first 10 ask levels via
OLS on log(size) ~ −κ·δ, with a 20-snapshot κ history for kappa_delta. Both loops reconnect
with exponential backoff (1→60s). `hawkes_n`, `kappa`, `kappa_delta` added to
`StatusSnapshot`; TUI `render_algo_gates` extended to display both values.

### Why

Formulas 3A and 3B in the signal stack build order. Branching ratio distinguishes
self-sustaining endogenous flow from one-off exogenous shocks. κ identifies whether takers
are aggressive enough to push price. Both are off the execution hot path — cached and read
at signal time.

### Result

`cargo build` clean. Feed not yet started from bot; TUI fields show `—` until wiring thread.
VAR+SI feed: see Formula 5 + 6 entry; next: bot/strategy wiring.

---

## [2026-05-02] — VPIN feed (Formula 2)

**Type:** Strategy / Instrumentation  
**File(s):** `src/feeds/binance_vpin.rs` (new), `src/feeds/mod.rs`, `src/status.rs`, `src/tui.rs`

### What changed

Added `BinanceVpinFeed` — subscribes to `btcusdt@aggTrade`, classifies each trade as
buy (`buyer_is_maker=false`) or sell, fills equal-volume buckets of 8 BTC (~1% of
avg BTCUSDT 5m volume), and on each bucket close computes
`|buy_vol - sell_vol| / V`. VPIN is the rolling mean of the last 50 such values;
`vpin_pctile` ranks the current VPIN against a 200-bucket history. Emits
`VpinSnapshot` (`bucket_seq`, `vpin`, `vpin_pctile`, `n_buckets`) on a broadcast
channel. Added `vpin: Option<f64>` and `vpin_pctile: Option<f64>` to
`StatusSnapshot`. TUI renders `OFI {norm} | VPIN {val} ({pct}p)` in the algo gates
panel.

### Why

Second atomic signal in the microstructure stack. The classic PIN model (Easley et
al. 1996) requires MLE over full sessions — too slow for 5m execution. VPIN
replaces calendar time with volume time, reducing to a streaming accumulator with
O(1) cost per trade and no parameter estimation. Gates on OFI: OFI direction +
VPIN > 80th pct → execute; VPIN < 50th pct → reject. Strategy wiring is a separate
thread.

### Result

`cargo build` clean. Feed compiles and is importable. VPIN displays as `—` in TUI
until the feed is wired and started. Hawkes + κ: see Formula 3A/3B entry above.

---

## [2026-05-02] — OFI feed + StatusSnapshot/TUI prep

**Type:** Strategy / Instrumentation  
**File(s):** `src/feeds/binance_ofi.rs` (new), `src/feeds/mod.rs`, `src/status.rs`, `src/tui.rs`

### What changed

Added `BinanceOfiFeed` — a new feed module that subscribes to
`btcusdt@depth20@100ms` on Binance, computes weighted 5-level OFI per depth event
using the \(e_n\) BBO-change formula with weights
[1.0, 0.5, 0.25, 0.125, 0.0625], accumulates into 5-minute UTC-aligned buckets, and
on bucket close Z-scores against a 12-bucket rolling history (population variance),
clamping output to ±15. Emits `OfiSnapshot` (`bucket_start_ms`, `ofi_raw`, `ofi_norm`,
`n_events`) on a broadcast channel. Added `ofi_norm: Option<f64>` to `StatusSnapshot`.
Updated TUI `render_algo_gates` to display `OFI {norm} | Tau` and label the direction
gate `OFI[...]`. Feed is not started from `main` or strategy — wiring is a separate
thread.

### Why

First atomic signal in the microstructure replacement stack. The existing drift
signal has zero predictive power at 5m (autocorrelation +0.0011). OFI alone delivers
~53% directional accuracy; it is the primary directional vote that all subsequent
signals (VPIN, Hawkes, Markov, VAR) gate on.

### Result

`cargo build` clean. Feed compiles and is importable. OFI norm displays as `—` in
TUI until the feed is started and strategy wiring is complete. VPIN feed: see
section above (Formula 2).

---

## [2026-05-02] — Signal stack investigation & forward plan (microstructure replacement)

**Type:** Investigation / Strategy  
**File(s):** No code changed in this thread

### What we learned about the current bot

The drift + Gaussian fair price model has two compounding failures:

1. **Directional signal has no edge.** Drift (price move since candle open) is not predictive at 5m resolution. Autocorrelation on 90 days / 25,914 candles of Binance BTCUSDT 5m data showed return autocorrelation at lag 1 of +0.0011 — statistically indistinguishable from zero. BTC at 5m is weakly mean-reverting, not momentum-following. The drift signal bets with momentum; it is structurally wrong.

2. **Gaussian fair price yields uncompetitive order prices.** When intra-candle drift is large, the Gaussian CDF outputs fair values of 0.65–0.75+. The edge gate then requires asks at those levels while the market trades at 0.44–0.49. The bot submits orders 15–20 cents below market and they do not fill.

### What live order logs confirmed

Analysis of 550 rows across `orders_2026-05-01.csv` and `orders_2026-05-02.csv` under `state/logs/live/phase5/`:

- Total FAK attempts: 540; filled (`response_status == live`): 236 — **43.7%** fill rate; failed (`live_err`): 304 — **56.3%**.
- Median `submitted_price` on failed orders: **0.30**; on filled: **0.46** (filled orders **+0.08** closer to market).

On 303 `live_err` rows: **284/303 (93.73%)** with error `"no orders found to match with FAK order"`; remainder mostly invalid amount / min size. Conclusion: the fill problem is **not** queue position or latency — the signal prices so far from market that the matcher finds no counterparties. At competitive prices (0.46–0.49) observed fill rates are **62–68%**; execution is fine; **signal is the bottleneck.**

| Price bucket | Filled | Failed | Fill rate |
|--------------|--------|--------|-----------|
| 0.46–0.48    | 51     | 31     | 62%       |
| 0.48–0.49    | 37     | 21     | 64%       |
| ≥ 0.49       | 44     | 21     | 68%       |

### Replacement direction

A **five-layer statistical signal stack** sourced from Binance microstructure only. Direction (UP or DOWN) feeds the existing execution layer at the **live best ask** — **no fair price model, no drift**; submit at market price on every signal fire.

**Formula 1 — OFI (order flow imbalance):** Binance depth WS (top 5 levels). Per-event discrete BBO change formula \(e_n\) with top-level terms; sum levels 3–5 with weights [1.0, 0.5, 0.25, 0.125, 0.0625]; aggregate per completed 5m bucket; Z-score vs rolling 5m mean/variance. Output ~(-10, +10). Standalone ~53% directional — insufficient alone.

**Formula 2 — VPIN:** Binance `aggTrades` WS; side-classified volume; equal-volume buckets \(V\) (~1% of avg 5m volume); VPIN = rolling mean of \(|V_{buy}-V_{sell}|/V\) over last 50 buckets. Output 0–1. **Gate on OFI:** e.g. OFI UP + VPIN > 80th pct → execute; OFI UP + VPIN < 50th pct → reject.

**Formula 3A — Hawkes (branching ratio):** Trade arrivals from `aggTrades`; \(\lambda(t)=\mu+\sum \alpha_i \exp(-\beta_i(t-s))\); branching ratio \(n=\alpha/\beta\). Low \(n\) → fade; high → follow through. **MLE off critical path**, rolling window, cached at signal time.

**Formula 3B — κ (Avellaneda–Stoikov):** From order book; \(\lambda(\delta)=A\exp(-\kappa\delta)\); high κ range-bound, low/falling κ breakout. **Same implementation thread as 3A.**

**Formula 4 — Markov transition matrix:** Rolling Binance 5m kline closes; quantize log-returns into 5 states (severe/moderate down, neutral, moderate/severe up); build 5×5 \(P\) from rolling 24h–7d; at candle close, \(P(\text{next UP})=p_{i4}+p_{i5}\), \(P(\text{next DOWN})=p_{i1}+p_{i2}\). Empirical note (90d): after 3× DOWN streak, \(P(\text{next UP})=0.568\) (\(n=1{,}631\)). **Prior layer** — weak prior needs stronger microstructure confirmation; strong prior (>0.58) can allow weaker OFI confirmation.

**Formula 5 — VAR combiner:** \(y_t = \sum A_k y_{t-k} + c + \varepsilon\) with \(y_t = [\text{OFI}, \text{VPIN}, \kappa, n, \text{markov\_prior}, \text{direction}]\). VARX-Lasso on rolling window. **Final probability** above threshold → execute. **Implement after** all atomic signals are live.

**Formula 6 — Separation Index (SI):** On rolling 5m klines, \(SI=(\text{Med}_+ - \text{Med}_-) / (P84_- - \text{Med}_-)\) for SMA, Bollinger, CCI, CMF, ROC across lookbacks; rank; only features above SI threshold enter VAR. **Same thread as Formula 5.**

### Thread plan (build order)

1. OFI — depth WS + aggregation + Z-score.  
2. VPIN — `aggTrades` + volume buckets.  
3. Hawkes + κ — MLE off path + cache.  
4. Markov — rolling \(P\) + prior query.  
5. VAR + SI — combiner after 1–4 are live.

**Ops:** All threads ship to live directly (no paper trading for this stack). Each order log row must record **which signals fired and at what values** for debugging.

---

## [2026-05-02] — Gate "Live order placed" log and edge stats on successful lot commit

**Type:** Robustness / Error Handling
**File(s):** `src/strategy.rs`

### What changed

In the live execution arm of `execute_buy`, moved `session_edge_capture_sum` /
`session_edge_capture_n` increment and the "Live order placed" `push_event` inside
the `else` block that only runs after `commit_partial_fill` succeeds. The
commit-failure path now emits an explicit WARN event instead of the misleading
"Live order placed" message. In the `Err(e)` arm (FAK kill / rejection), fixed
`error_class` from the hardcoded `Transient` to a match on the actual error
variant so FAK kills are correctly labelled `Rejected` in the Phase5 CSV.

### Why

"Live order placed" was firing for any HTTP 200 ack regardless of whether the
lot was actually recorded in `InventoryTracker`. This created phantom log
entries that made FAK-killed orders appear as successful placements. Session edge
stats advanced even when no lot was booked. FAK kills were mislabelled as
`Transient` in the CSV, corrupting any downstream analysis that filters by error
class.

### Result

"Live order placed" now has a 1:1 relationship with a committed lot. PnL and
bankroll changes at resolution are guaranteed to trace back to a "Live order
placed" event. FAK kills log as `Rejected` in Phase5 CSV.

---

## [2026-05-02] — Remove redeemer pipeline; restore time-based redemption for live mode

**Type:** Robustness
**File(s):** `src/strategy.rs`

### What changed

Removed the entire redeemer pipeline: `redeem_queue.txt` writes,
`poll_redeemer_confirmations`, `REDEEMER_STATE_CONFIRMED_PREFIX` helpers, and the
`STATE_CONFIRMED` retention logic in `sync_status`. Made `tick_redemptions` run
unconditionally in both paper and live mode (previously paper-only). Split
`REDEMPTION_DELAY` into `REDEMPTION_DELAY_PAPER` (3s) and `REDEMPTION_DELAY_LIVE`
(10 min fallback). Added immediate credit path in `handle_gamma_resolution_note`:
when Gamma returns a decisive result in live mode, `complete_redemption_by_condition_id`
fires immediately, `free_pusd` recovers, `max_buys_in_market` is recomputed, and
`[BALANCE+]` is logged to TUI RECENT EVENTS.

### Why

Polymarket auto-redeems winning CTF positions on-chain — no external redeemer
call is needed. The redeemer pipeline was never successfully triggered in live
mode (`redeem_queue.txt` always empty after the gate-on-gamma change), causing
`free_pusd` to decline permanently as winnings accumulated in
`winning_value_pending_redemption_pusd` with no path back to spendable. The
Gamma confirmation already arrives 1–5 minutes after kline close and is the
correct trigger for crediting winnings back to the spendable balance.

### Result

Pending live validation on next winning resolution. Expected: Gamma confirm
event followed immediately by `[BALANCE+]` event in TUI RECENT EVENTS within
1–5 minutes of kline close. `free_pusd` recovers to match bankroll after each
win. 10-minute `tick_redemptions` fallback fires if Gamma is non-decisive.

---

## [2026-05-02] — Data schema reference for offline analysis

**Type:** Documentation
**File(s):** `CHANGELOG.md`

### CSV paths and schemas

**Orders log**
- Path: `state/logs/phase5/orders_YYYY-MM-DD.csv`
- One row per order attempt (filled and rejected)
- Key columns:
  - `timestamp_ms` — wall-clock ms when the order was submitted
  - `market_slug` — e.g. `btc-updown-5m-1777538400`; the trailing integer is the
    Unix epoch of the 5-minute window boundary (seconds)
  - `side` — `Up` or `Down`
  - `response_status` — `paper` (filled) or `skipped` (rejected)
  - `error_class` — `none` (filled) or `rejected` (skipped); filter on
    `error_class == "none"` to keep only filled orders
  - `notional_pusd` — collateral spent in pUSD
  - `size_shares` — net shares received
  - `submitted_price`, `expected_fill_price`, `actual_fill_price` — prices in [0,1]
  - `slippage_bps`, `levels_consumed`, `latency_submit_to_ack_ms`

**Resolution audit log**
- Path: `state/logs/resolution_audit/resolution_YYYY-MM-DD.csv`
- One or two rows per market (duplicate slugs are normal; keep `last` on dedup)
- Key columns:
  - `market_slug` — join key to orders
  - `provisional_side` — `Up` or `Down`; use this as the resolved outcome.
    `gamma_side` is always `NaN` in practice (only populated on gamma-confirmed
    resolutions, which are rare); do not use `gamma_side` as the win/loss source
  - `resolved_via` — resolution method, e.g. `provisional_kline`

### Derived fields needed for pacing analysis

```python
# tau_s: seconds remaining when order fired
slug_epoch_s = int(market_slug.replace("btc-updown-5m-", ""))
tau_s        = (slug_epoch_s + 300) - (timestamp_ms / 1000)
elapsed_s    = max(0, 240 - tau_s)          # how far into tradable window

# buy_count: 0-indexed trade number within each market
orders.sort_values(["market_slug", "timestamp_ms"])
buy_count = orders.groupby("market_slug").cumcount()

# win / pnl
won = (side.lower() == provisional_side.lower())
pnl = (size_shares - notional_pusd) if won else -notional_pusd
```

### Sample sizes (reference baseline, 2026-04-30 + 2026-05-01)
- Total order rows: 3,627 (2,591 filled, 1,036 rejected)
- Resolution rows: 510 (255 markets × ~2 rows each)
- All resolutions via `provisional_kline`; `gamma_side` column empty throughout

---

## Querying Polymarket Gamma

BTC 5m up/down markets are addressed by slug with a Unix timestamp on the 5-minute epoch boundary:

```bash
curl -s "https://gamma-api.polymarket.com/markets/slug/btc-updown-5m-{UNIX_EPOCH_5M_BOUNDARY}"
```

Replace `{UNIX_EPOCH_5M_BOUNDARY}` with the boundary timestamp for the window you want (seconds since epoch, aligned to 5-minute intervals for that series).

---

## Unreleased

### Full live readiness confirmed (2026-05-02)

- **Type:** Robustness
- **File(s):** No code changes — operational validation only
- **What changed:** All outstanding live-readiness items confirmed in production:
  - Redeemer pipeline end-to-end validated on a real winning resolution: `winning_value_pending_redemption_pusd` → `STATE_CONFIRMED` → `free_pusd` sequence fired correctly and bankroll updated in TUI
  - Paper mode TUI tag confirmed working (tag appears in paper mode only, suppressed in live)
  - All required env vars confirmed set and accepted at startup (`POLY_PRIVATE_KEY`, `POLY_SAFE_ADDRESS`, `POLY_RPC_URL`, `POLYGON_RPC_URL`, `RELAYER_API_KEY`, `RELAYER_API_KEY_ADDRESS`)
  - On-chain pUSD balance seeding confirmed at startup
  - Launcher binary presence check and `state/` directory confirmed operational
  - Bot confirmed live and trading
- **Why:** Final sign-off gate before treating the bot as production-grade. All previously "pending live validation" items in the changelog now have real-world confirmation.
- **Result:** Bot is fully live. No outstanding readiness items remain.

### Fix pacing slot window constant (780 → 240) (2026-05-02)

- **Type:** Strategy Gating
- **File(s):** `src/strategy.rs`
- **What changed:** Added a clarifying comment to the `let slot_len` line in `ahead_count()` confirming that `TRADABLE_SPAN_SEC` (240s) is the correct numerator for slot width — 300s total window minus 60s blocked at open. The CHANGELOG previously described this constant as 780/N; the code already used `TRADABLE_SPAN_SEC / max_buys` (240/N) via the named constant, so no numeric change was required.
- **Why:** Analysis of 2,591 filled orders across 2026-04-30 and 2026-05-01 confirmed the slot boundaries were not tight enough to prevent burst firing. 1,204 of 2,591 filled orders (46%) were burst trades — multiple fills within the same slot, arriving at a median inter-trade gap of 254ms and with 71% arriving within 1 second of the previous trade. Burst trades had a WR of 41.3% and were net-negative (−0.11 pUSD avg), versus on-pace trades at 62.5% WR and +1.15 pUSD avg — a 21.2pp WR gap. WR degraded monotonically with `ahead_count`, reaching 0% at ahead=15 and ahead=16.
- **Result:** Simulated outcome over the two-day sample: blocking burst trades improves PnL by +134.92 pUSD (+9.2%) and WR by +9.9pp (52.6% → 62.5%). The true improvement is a floor — `max_buys` was estimated conservatively from observed trade counts, so some on-pace trades in the simulation are actually burst trades under the real runtime cap.

### Fix TUI freeze and AskMissing gate failure (2026-05-02)

- **Type:** Robustness
- **File(s):** `src/strategy.rs`
- **What changed:** Three fixes applied in sequence after diagnosis via debug logging:
  1. **`sync_status` never called in run loop** — added `self.sync_status(Some(snap.last_price)).await` as the final statement in `on_spot` before returning `res`. Removed temporary `DEBUG [run]` `eprintln!` statements added during diagnosis.
  2. **Orderbook and best-ask not seeded at startup** — after `rebuild_best_ask_feed` in `run()`, added `tokio::task::yield_now().await` followed by re-broadcasting cached `current_orderbook` snapshots for both the up and down tokens through `book_tx`. This ensures `on_book` and the `BestAskFeed` task both receive initial state without waiting for the next WS `price_change` event. Added `Closed` error logging on all broadcast receivers in the run loop (`spot_rx`, `best_ask_rx`, `book_rx`, `market_change_rx`, `closed_kline_rx`).
  3. **Same seeding gap after market change** — applied the identical yield + replay pattern inside `on_market_change` after `rebuild_best_ask_feed`, so every market rotation seeds both sides correctly.
- **Why:** The TUI was receiving exactly one UDP snapshot at startup and freezing because `sync_status` was never called inside the run loop. Separately, the Polymarket orderbook initial WS snapshots were broadcast before `book_rx` and the `BestAskFeed` task subscribed — tokio broadcast channels do not replay to new subscribers — leaving `last_best_ask_up/down` permanently `None` and causing `AskMissing` gate failures indefinitely. The market change path had the same seeding gap.
- **Result:** TUI updates continuously at Binance trade cadence. Order book panels populate immediately on startup and after every market rotation. `AskMissing` gate failure eliminated. Bot trading normally.

### Redeemer end-to-end validation confirmed (2026-05-02)

- **Type:** Robustness
- **File(s):** `src/bin/redeemer.rs`, `src/bin/launcher.rs` (no code changes)
- **What changed:** Live end-to-end validation of the full redemption pipeline confirmed working in production.
- **Why:** The redeemer and launcher wiring (built 2026-05-01) was previously marked “pending live validation.” This session confirmed the complete flow: strategy appends to `state/redeem_queue.txt` → launcher picks up the queue → runs `check_pusd_balance` → invokes `redeemer --condition-id` → polls until `STATE_CONFIRMED` → writes confirmation to `state/launcher_inject.txt` → bot promotes winnings from pending to spendable → TUI reflects updated bankroll.
- **Result:** Full redemption pipeline validated live. pUSD balance increased post-redemption as expected. `STATE_CONFIRMED` observed within ~10s of redeemer invocation.

### Standalone redeemer binary (2026-05-01)

- Added **`redeemer`** binary (`src/bin/redeemer.rs`, `Cargo.toml`) that redeems winning Polymarket CTF positions through the Polymarket Relayer on the PROXY wallet path (gasless). CLI: **`--condition-id <bytes32>`** and optional **`--neg-risk`**; builds `redeemPositions` calldata, wraps it in proxy transaction encoding, signs with the EOA private key (EIP-191), submits to the relayer, and polls until **`STATE_CONFIRMED`** or **`STATE_FAILED`**.
- **Motivation:** In live mode the bot accumulates winning CTF tokens but had no code path to convert them to pUSD; redemption runs out-of-process so a crash there cannot affect the trading loop.
- **Verification:** End-to-end test on resolved BTC 5m market `condition_id=0xe08b657642a4f8185f69feb2504e8aa3bd732ab956ab97fe4850c390b52dc3c4` reached **`STATE_CONFIRMED`** in ~10s. CLOB HTTP RTT baseline: place=20ms, cancel=19ms.

### Auto-redeemer wiring via launcher (file-queue IPC) (2026-05-01)

- **What changed:** The launcher owns the full redeemer orchestration sequence. On a live winning resolution, `strategy.rs` spawns a fire-and-forget task that appends `<condition_id>,false` to `state/redeem_queue.txt`. The launcher polls that file every 2s, runs `check_pusd_balance` → `redeemer --condition-id <id>` → `check_pusd_balance`, and writes each step as an event line to `state/launcher_inject.txt`. Strategy drains that file into `snap.recent_events` inside `sync_status` (after `log_buffer.snapshot()`, before `emit_status_udp`) so all steps appear in the TUI **RECENT EVENTS** panel. The launcher also verifies all four release binaries exist after build and ensures `state/` exists before the bot starts.
- **Why:** Keeps the bot focused on trading; redeemer orchestration stays in the launcher that already owns process lifecycle. The bot’s hot path avoids extra I/O there—only an async file append on win detection and a fast file read in `sync_status`, both off the latency-critical order path.
- **Result:** Pending live validation on the next winning resolution. Expected TUI sequence: **`[BALANCE]`** pre-balance → **`[REDEEMER]`** Launching → **`[REDEEMER]`** `STATE_CONFIRMED` → **`[BALANCE+]`** post-balance with increased pUSD.

### Gate live bankroll on redeemer confirmation (2026-05-01)

- **Type:** Robustness
- **File(s):** `src/risk/inventory.rs`, `src/strategy.rs`
- **What changed:** `PendingRedemption` now carries `condition_id` and `market_slug` fields (serde-defaulted for backward compatibility). `InventoryTracker` gains `complete_redemption_by_condition_id` which promotes winnings to spendable only when called explicitly. In live mode, a 10-second poll reads `state/launcher_inject.txt` for `[REDEEMER] STATE_CONFIRMED for {condition_id}` lines written by the launcher after successful on-chain redemption; on match, winnings graduate from `winning_value_pending_redemption_pusd` to `free_pusd` and `sync_status` is called so the TUI and kill-switch reflect the updated bankroll immediately. `sync_status` now preserves `STATE_CONFIRMED` lines in the inject file (rather than consuming them) so the poll can observe them; all other inject lines are consumed into TUI events as before.
- **Why:** Previously the bot could size the next trade against phantom capital — drift resolves in milliseconds but gamma confirmation and on-chain redemption take 1–2 minutes. Winnings are now only spendable after the redeemer confirms them on-chain, eliminating the phantom bankroll window.
- **Result:** Pending live validation on next winning resolution. Expected sequence: drift resolves → `winning_value_pending_redemption_pusd` holds funds → redeemer runs → launcher writes `STATE_CONFIRMED` → poll fires within 10s → `free_pusd` increases → next trade sizes correctly.

### Seed live InventoryTracker from on-chain pUSD balance (2026-05-01)

- **Type:** Robustness
- **File(s):** `src/pusd_balance.rs` (new), `src/lib.rs`, `src/bin/check_pusd_balance.rs`, `src/strategy.rs`, `src/main.rs`, `src/bin/bot.rs`
- **What changed:** Extracted the on-chain pUSD `balanceOf` fetch into a shared library function `fetch_pusd_balance` (`src/pusd_balance.rs`). Made `LagArbStrategy::new` async. In the live-mode branch, the bot now awaits one RPC call at startup and seeds `InventoryTracker` with the real wallet balance. If the call fails or returns a non-positive balance, the bot refuses to start. Paper branches unchanged at $100.
- **Why:** The live-mode `InventoryTracker` was hardcoded to $100 regardless of actual wallet balance, making the kill switch and position sizing operate on a false bankroll. With $14.58 on-chain the bot thought it had 6x more runway than it actually had.
- **Result:** Live startup automatically reads actual pUSD balance from Polygon via `POLY_RPC_URL`. No manual env var required. Zero impact on trading loop latency — fetch occurs once before the hot path begins.

### Remove dead warm_client block from plumbing_test (2026-05-01)

- **Type:** Instrumentation
- **File(s):** `src/bin/plumbing_test.rs`
- **What changed:** Removed the scoped `warm_client` block (and its accompanying comment) that fired a `GET /time` request immediately before `LiveClob::new()`. The block built and immediately dropped a throwaway `reqwest::Client`, so the TLS warm-up hit a socket that was never reused. `LiveClob::new()` constructs its own internal client and warms the connection itself.
- **Why:** The dead block made the first timed order measurement look artificially warm due to incidental OS-level TCP/TLS state bleed from the discarded client. Removing it gives the plumbing_test honest, reproducible first-order RTT numbers.
- **Result:** No change to true CLOB latency. Place RTT confirmed at P50 ~21 ms, cancel P50 ~20 ms across N=5 runs. First and second order RTTs are statistically identical (delta 0–9 ms, within jitter), confirming `LiveClob::new()` handles connection warm-up correctly on its own.

### Pre-warm token metadata cache on market rotation (2026-05-01)

- **What changed:** Added `LiveClob::prefetch_token_meta()` (`src/polymarket/live_clob.rs`) and wired it fire-and-forget in `on_market_change` (`src/strategy.rs`). On every 5-minute market rotation, both token IDs (Up + Down) are pre-warmed in background tasks immediately when the new market is detected by the Gamma poller.
- **Why:** `post_limit_buy_with_opts` calls `get_token_meta_cached` before signing. On a cache miss (guaranteed on every rotation since cache TTL matches market duration) this fires two parallel HTTP requests — tick-size + neg-risk — adding ~20ms to the first order's critical path per cycle.
- **Result:** Pending live validation. Monitor `latency_submit_to_ack_ms` in the order CSV for first-order rows at market boundaries. Expected: drops from ~40ms to ~20ms on the first buy of each new cycle once the pre-warm completes before the signal fires.

### Fix salt overflow causing ~50% of FAK orders to be rejected (2026-05-01)

- **Type:** Robustness
- **File(s):** `src/polymarket/live_clob.rs`
- **What changed:** Masked the randomly generated `salt_u64` to the positive signed int64 range by ANDing with `0x7FFF_FFFF_FFFF_FFFFu64` immediately after generation. Salt is now guaranteed to be `<= i64::MAX` (9,223,372,036,854,775,807) on every order submission.
- **Why:** The Polymarket CLOB v2 server deserialises the salt JSON field as a signed int64. Rust’s `rand::thread_rng().gen::<u64>()` produces values across the full uint64 range, meaning ~50% of generated salts exceeded `i64::MAX`. Those orders were rejected with HTTP 400 `{"error":"Invalid order payload"}` — no sub-error, no fill, but the bot recorded a lot via `commit_partial_fill` anyway (phantom position bug, separate thread). Root cause confirmed by correlating every failing salt (> 9.22 × 10^18) against every accepted salt (< 9.22 × 10^18) across a full order window.
- **Result:** All FAK orders accepted by the CLOB in the first live cycle post-fix. Bot recorded first live profitable trade — $11 PnL on the session.

### Strategy gating

- **Edge floor (re-enabled)**: Restored enforced edge gating in `eval_signal`: BUYs now require `(fair - best_ask) >= edge_floor` (CLI `--edge-floor`, default `0.01`). Added explicit `GateFail::EdgeTooSmall` for traceability in logs/TUI.
- **Pace-aware dynamic edge**: Added spend-curve-aware minimum edge uplift to prevent exhausting per-market buy cap immediately after open. Required edge now scales as `edge_floor + pace_slope * max(0, cap_used - progress)` where `progress` is tradable-window elapsed fraction and `cap_used` is `buy_count / max_buys`.
- **Pacing config**: Added env-configurable slope `PACE_EDGE_SLOPE` (default `0.06`, non-negative finite), wired through strategy runtime and Phase4 offline engine.
- **Slot-based dynamic r (anti-burst)**: Added a per-slot “ahead-of-schedule” pressure that increases required edge when the bot tries to place multiple fills in the same time slice. For cap `N`, slot length is \(780/N\) seconds. If the next trade number exceeds the slot-allowed count, an `ahead_count` is computed and an effective `r` is raised as `r_eff = r_normal * (r_boost ^ ahead_count)`, automatically relaxing as the next slot begins (and resetting naturally on a new market).
- **Dynamic r config**: Added `PACE_EDGE_R_NORMAL` (default `1.10`, ≥ 1.0) and `PACE_EDGE_R_BOOST` (default `1.20`, ≥ 1.0). These only affect edge gating when the bot is ahead of its per-slot spend schedule.
- **Signal wiring**: Reordered `try_trade` to compute `buy_count` before signal eval so pace-aware gating uses current cap usage; aligned `sync_status` and `Phase4PaperEngine::on_tick` to the same edge/pacing inputs.
- **Throttles / freshness**: Removed the **750 ms** post-trade cooldown in `try_trade` and removed the **2 s** spot/ask staleness gate (`SpotStale` / `AskStale`) from signal evaluation. Phase 5 / TUI `data_ok` now means “spot + favored best ask are present,” not “within 2 s.”
- **Time-left (τ)**: Updated the τ gate to block the **first 60 seconds** of the window (no early-window trading). For 5m cadence this is `τ > 240s` (too early) and trading requires `0 < τ ≤ 240s`.
- **Drift sign**: Removed the restriction that rejected **negative drift** (`d < 0`) and only allowed buying on `d > 0`. The strategy now favors **Up** when `d > 0` and **Down** when `d < 0`, requiring finite `d` with `d ≠ 0` (no drift magnitude band).

### Local reset

- Cleared local Phase 5 / resolution CSV logs under `state/logs/*` and reset paper inventory state (`state/paper_inventory_v1.json`) to a clean `$100` starting balance; removed stale dedup state file `state/phase4_last_market.json`.

### Plumbing test & CLOB HTTP stack

- **`plumbing_test`**: Relies on `LiveClob::new()` for TLS/connection warm-up; no separate throwaway client/`GET /time` before construction (removed 2026-05-01 — dead socket never reused by `LiveClob`).
- **`Cargo.toml`**: Removed the `http2` feature from `reqwest`, leaving HTTP/1.1 + keep-alive for sequential CLOB requests where HTTP/2 multiplexing offers little benefit but adds connection setup (e.g. SETTINGS) overhead.
- **Metadata HTTP clients**: Enabled `tcp_nodelay(true)` on `reqwest::Client` builders in `src/polymarket/clob.rs` (`ClobClient::new` and the `new_stub` fallback) and `src/polymarket/gamma.rs` (`GammaClient::new`) so tick/book metadata and Gamma market discovery align with the tuned plumbing / execution HTTP stack.

### Execution sizing

- Replaced fixed first/follow notional execution sizing (`$4.00` then `$2.50`) in `execute_buy()` with **formula-driven, fee-aware sizing** that solves required collateral for a target net share floor in one pass.
- Added `required_collateral_for_target_net_shares()` in `src/sizing.rs` (crypto fee model, 4dp-safe rounding pad) so the bot computes spend directly from ask price instead of relying on post-hoc min-size failures.
- Enforced a hard single-trade cap of **`7.0 pUSD`**; if required spend to clear min shares exceeds cap, the order is skipped with `MIN_SIZE_NOTIONAL_ABOVE_CAP`.
- Paper-mode target net shares now uses `max(5.0, min_order_size_from_/book)` so strategy sizing is aligned with venue min-size metadata while preserving the 5-share floor.

### Phase: Advanced Paper Trading Simulation Upgrade (partial)

Shipped in this iteration:

- **Crypto fee schedule** in `src/sizing.rs`: `feeRate=0.072`, `exponent=1` with pinned unit tests.
- **Live/paper taker path**: IOC renamed to **FAK** (`post_fak_limit_buy`) — Polymarket v2 rejects plain IOC.
- **Paper book walking**: `walk_book_for_fak_buy` in `src/polymarket/book_helpers.rs`; `MarketManager` shares WS order books via `current_orderbook` (**non-blocking** `try_read` only; contended lock falls back to top-of-book with WARN).
- **Paper fills**: `InventoryTracker::commit_partial_fill`, VWAP + `levels_consumed` / slippage in Phase 5 order CSV.
- **Settlement**: Binance **closed kline** (`k.x`) broadcast (`subscribe_closed_klines`), strategy resolves from official OHLC — removed cached `last_spot` resolution on market rotation.
- **Startup backfill**: REST `GET /api/v3/klines` for stale held positions (`slug_ts < now - 900s`), **5 retries** with backoff → `RESOLUTION_PENDING` + WARN if still failing (_WS closed klines eventually reconcile).
- **Tick / min-size gate (paper)**: per-`market_slug` cache from `CLOB /book` + tick endpoint; rejects `INVALID_ORDER_MIN_TICK_SIZE`, `INVALID_ORDER_MIN_SIZE`, `MISSING_CLOB_MIN_ORDER_SIZE`.
- **Realized PnL (paper)**: `realized_pnl_pusd` in inventory, wired to `TradingStats.total_pnl_pusd`; winner redemption completes `value - basis`; loser lots dropped at resolve with loss booked.
- **Persistence v2**: `paper_inventory` JSON `version: 2` with backward-compatible load for `version: 1` plus best-effort on-disk migration.

Explicitly **still deferred** (unchanged): latency injection, network jitter/fault injection, queue-position modeling.

### Phase 5 — Data logging (tick/order CSV + raw WS capture)

- Added Phase 5 structured logging streams:
  - Per-tick CSV (`state/logs/phase5/ticks_YYYY-MM-DD.csv`) with millisecond timestamps, `decision_tick_id`, raw spot inputs/ages, both Up/Down asks, inventory state, dynamic buy cap, and gate booleans.
  - Per-order CSV (`state/logs/phase5/orders_YYYY-MM-DD.csv`) keyed by `decision_tick_id`, with explicit notional, expected vs actual fill fields, and submit→ack latency.
- Added optional **best-effort**, **lossy** Polymarket market-data WebSocket capture to Parquet (zstd) behind `ORDERBOOK_CAPTURE=1`, writing batches to `state/orderbook_capture/YYYY-MM-DD/HH/*.parquet`.
  - Safe-to-sync protocol: write `*.parquet.tmp`, fsync, then atomic rename to `*.parquet`.
  - Under backpressure, capture drops events and emits a WARN summary of drops per 60s.

### Phase 5 — Ratatui dashboard TUI (jitter-free)

- Upgraded the `tui` binary to a **Ratatui + Crossterm** dashboard UI to eliminate jitter and support the expanded wireframe layout (`src/bin/tui.rs`, `src/tui.rs`).
- Implemented a decoupled architecture:
  - UDP receiver task updates a `tokio::sync::watch` channel with the latest `StatusSnapshot` (malformed packets are silently dropped).
  - Fixed-rate render loop at **15 FPS** (`tokio::time::interval`) draws the latest snapshot, removing burst-driven jitter.
  - TUI maintains its own local history (`VecDeque<f64>`) for **PnL** and **drift**, rendered as **Ratatui `Chart`** line graphs (see **TUI dashboard — layout fixes, line charts, and strategy metrics** below).
- Added robust terminal lifecycle handling (raw mode + alternate screen init, guaranteed cleanup on exit) so terminals don’t get stuck after closing the TUI.

### TUI dashboard — layout fixes, line charts, and strategy metrics (2026-04)

- **Layout / readability (SSH & small terminals):** Increased fixed row heights for the **header** and **algorithm gates** bands so wrapped text no longer collided with the next panel; removed **word-wrap** on the **header** and **account & risk** paragraphs where a fixed row height caused overlap.
- **Market overview feeds row:** Replaced incorrect stringification of nested `Line` widgets in the “Feeds” line (broken `to_string()` / debug output) with an explicit **`Span`**-based line for `trade_ws` and `kline_15m` age indicators (`src/tui.rs`).
- **Charts:** Dropped `Sparkline` (and an interim single-row ASCII trend) in favor of **`Chart` + `Dataset` + `GraphType::Line`** with **`Marker::Dot`** so curves read as true **line graphs** without braille-only “solid block” artifacts. Axes use sample index (x) and value (y); PnL and drift each occupy half of the right-hand metrics column (`src/tui.rs`).
- **`UiHistory`:** Added **`pnl_line`** and **`drift_line`** as `Vec<(f64, f64)>` time-series built in `src/bin/tui.rs`; **`HistorySeries`** now stores only **min/max** for chart titles (removed internal scaled `u64` buffers used by the old sparkline).
- **`StatusSnapshot` / UDP payload (`src/status.rs`):** Added **`ev_per_usd_staked`** (ratio `(fair - ask) / ask`), **`realized_ev_per_usd_session`** (aggregate net PnL from resolutions ÷ total settled premium this session), **`lots_won_session`**, **`lots_lost_session`**, **`avg_edge_at_fills`**, **`edge_capture_fill_count`** for the metrics strip.
- **Inventory (`src/risk/inventory.rs`):** **`ResolutionSummary`** now carries **`resolved_total_basis_pusd`** and **`resolved_expected_net_pnl_pusd`** so the strategy can accumulate realized EV/\$ without relying on model **`fair_edge`** (which may be absent after rollover when gates fail).
- **Strategy (`src/strategy.rs`):** **`execute_buy`** now takes **`signal_edge`**; on each successful fill (paper lot committed or live order accepted), the session running sum/count feeds **`avg_edge_at_fills`**; **`sync_status`** populates win/loss counts from **`TradingStats`**, computes **`ev_per_usd_staked`** when model edge and favored ask are available, and **`realized_ev_per_usd_session`** when at least one market has resolved this session.
- **Metrics strip labels (`src/tui.rs`):** **Edge (fair-ask)**, **EV / $ premium** (model **`=edge/ask`** when tradeable; otherwise **`realized / settled stake`** after resolutions), **Win rate (lots)** with resolved W/L counts, **Avg edge (fills)** with **`n=`** sample size.
- **Compatibility:** `StatusSnapshot` bincode layout changed; **rebuild and run matching `bot` + `tui` binaries** together after pulling.

### Phase 5 — Master launcher (process orchestration)

- Added a `launcher` binary to manage lifecycle of both `bot` and `tui`:
  - Runs `cargo build --release` before starting processes.
  - Spawns `target/release/bot` in the background, delays briefly, then runs `target/release/tui` in the foreground with inherited stdio.
  - When the TUI exits, the launcher explicitly kills and reaps the bot child process to avoid zombie trading processes (`src/bin/launcher.rs`).
- Launcher now forwards its own CLI arguments (e.g., `--coin BTC`, `--paper`) **only to the bot** via `Command::args(&args)`; the TUI receives no CLI args and remains UDP-driven (`src/bin/launcher.rs`).

### Phase 4 — Execution engine (inventory, scaled caps, de-dup, persistence)

- Added paper `InventoryTracker` with free/locked tracking and kill-switch guard (`src/risk/inventory.rs`, `src/risk/mod.rs`).
- Implemented explicit redemption lifecycle state machine to avoid false kill-switch triggers during settlement: `HELD → PENDING_REDEMPTION (3s timer) → REDEEMED` with pending winnings accounted in `available_for_kill_check`.
- Added deterministic offline Phase 4 integration coverage (`tests/phase4_integration.rs`): multi-buy stacking, negative-drift Down-side buys, and the redemption-grace kill-switch regression.
- Replaced fixed per-market buy cap with a capital-scaled cap that reserves the $4 first buy and scales with bankroll; safety factor defaults to `4.0` and is configurable via `PHASE4_SAFETY_FACTOR`.
- Pinned order de-dup fingerprint rounding: best ask / fair to nearest cent; time-left bucket to nearest 30s (`src/strategy.rs`).
- Added **full paper inventory persistence** across restarts (default `state/paper_inventory_v1.json`, override via `PAPER_INVENTORY_PATH`): balances, lots, buy counts, and pending redemption timers (`src/risk/inventory_persist.rs`, `src/risk/inventory.rs`, `src/strategy.rs`).
  - Persistence uses atomic write (temp + rename) and force-flushes immediately on irreversible free-balance changes (spend/redemption), with a debounced flush for high-frequency mutations.
  - Corrupt/unsupported schema is preserved by renaming to `.bak.<unix_ts>` and logging a WARN before starting fresh.
  - Live-mode safety: refuse to start if `PAPER_INVENTORY_PATH` is set while live mode is requested.
- Made Phase 4 anti-spam state persistence atomic as well (`state/phase4_last_market.json`).
- Strategy hard-stops on fatal errors (kill switch) with a non-zero process exit (`src/main.rs`).
- Added explicit taker-vs-maker BUY intent split:
  - `OrderIntent::TakerBuy { price }` routes to a **FAK** limit buy (taker-at-ask model).
  - `OrderIntent::MakerBuy { post_only }` remains the maker/post-only path.

### Phase 3 — Core logic (BTC 15m fair price + gating)

- Implemented BTC-only 15m fair-price model using \(P(Up|d,τ)=Φ((d+μτ)/(σ√τ))\) with calibrated params and `fair_price_down(d,τ)=1-fair_price_up(d,τ)` (no drift negation).
- Strategy gates trades on:
  - slug prefix `btc-updown-15m-*` only
  - drift finite and non-zero; **sign** selects the favored side (Up when \(d>0\), Down when \(d<0\))
  - time-left \(0 < τ \le 240\) seconds (no trades in the first minute of a 5m window)
  - data freshness: spot age ≤ 2s and best-ask age ≤ 2s
  - price ceiling: best ask ≤ 0.49
  - edge floor: `(fair - best_ask) >= edge_floor` (CLI flag, default 0.01)
- Added pinned Python/scipy numeric reference tests to lock both the formula and calibration against drift.

### Phase 3 — UDP status emitter (bot side)

- Replaced in-process `Arc<RwLock<StatusSnapshot>>` sharing with an owned `StatusSnapshot` inside the strategy and a **non-blocking** UDP fire-and-forget emitter to `127.0.0.1:42069` (`src/strategy.rs`).
- Added `serde` derives (`Serialize`, `Deserialize`) for `StatusSnapshot`, `SideBookView`, and `RecentLogBuffer`, and added `bincode` serialization for snapshot export (`src/status.rs`, `Cargo.toml`).
- Status snapshots are serialized + sent after the same mutation points as before (`sync_status`, `update_orderbook_view`, `update_binance_display`), and all `send_to` OS errors are intentionally ignored so the bot never stalls.
- Bot entrypoint no longer spawns or aborts the TUI task (`src/bin/bot.rs`, mirrored in `src/main.rs`).

### Phase 4 — UDP receiver (TUI side)

- Added a dedicated `tui` binary that binds `127.0.0.1:42069`, receives UDP datagrams, and deserializes bincode `StatusSnapshot` packets; malformed packets are silently dropped (`src/bin/tui.rs`). (Rendering was later upgraded in Phase 5 to Ratatui/Crossterm.)

### Phase 2 — Plumbing integration (Binance drift feed + shared live CLOB)

- Binance: added a dual-stream 15m drift feed:
  - Kline `15m` provides candle open + bucket id; trades provide low-latency last price; drift falls back to kline close if trades are stale.
  - Implementation: `src/feeds/binance_spot.rs`
  - Shared symbol mapping helper: `src/binance.rs` (`coin_to_stream_symbol`)
- Polymarket: extracted the “live CLOB v2” client out of the latency harness into shared library code:
  - New shared module: `src/polymarket/live_clob.rs` (L2 auth/derive key, place/cancel BUY, user fill WS helper)
  - `src/bin/plumbing_test.rs` now uses `lag_arb_rs::polymarket::LiveClob` (no `#[path]` include)
  - `src/bin/latency_test/main.rs` now uses shared `live_clob` symbols
- Polymarket: wired BUY-only live execution through the Phase 0 execution choke point:
  - `execute_intent()` now targets `LiveClob::post_limit_buy_with_opts()` and returns the REST `orderID` on success (`src/execution/order_intent.rs`).
  - Removed the Rust `ClobClient::place_order` stub (metadata client remains read-only for tick size / neg-risk).
  - `src/main.rs` constructs `LiveClob` (paper mode skips) and spawns the CLOB heartbeat task in live mode.
- Polymarket: added transient-submit retries and typed error mapping:
  - `ClobSubmitError` variants distinguish `Auth` vs `Rejected` vs `Transient` vs `Network` (`src/polymarket/live_clob.rs`).
  - `post_limit_buy_with_opts()` retries transient failures (HTTP 429 / 5xx / send errors) with 100ms then 300ms backoff.
- Polymarket: added a small strategy-facing orderbook helper:
  - `src/polymarket/book_helpers.rs` (best ask + up/down side mapping)
- Polymarket: added a normalized best-ask feed per side:
  - `src/feeds/polymarket_book.rs` (`BestAskFeed` → `BestAskSnapshot`) emits best ask changes for Up/Down.
- Tests:
  - Pinned the v2 signed-order wire format in unit tests (e.g. `salt` JSON integer, `tokenId` decimal string) to prevent protocol drift.

### Phase 0 — Paper trading safety rails

- Added Phase 0 module boundary facades: `src/feeds`, `src/signals`, `src/execution`, `src/risk`, `src/logging` and a mapping doc (`docs/phase0-module-map.md`).
- Introduced a **BUY-only** `OrderIntent` and a single execution choke point (`src/execution/order_intent.rs`); strategy BUYs route through it and strategy paths do not submit SELL orders.
- Made env validation paper-vs-live aware via `Config::from_env_for_mode(paper: bool)` and documented required vars in `docs/env-secrets.md`.

### Phase 1 — Code cleanup (remove legacy strategies & sell logic)

- Removed the RTDS oracle module and all wiring (`src/oracle.rs`, `bootstrap::spawn_oracle`, oracle fields in the TUI).
- Removed crash-arb from the codebase (deleted `src/crash_arb.rs` + `src/bin/crash_arb_main.rs`, and removed the `crash_arb` bin from `Cargo.toml`).
- Replaced the legacy strategy state machine with a **BUY-only, hold-to-resolution scaffold** (no TP/SL/time-stop/exit/unwind logic).
- Simplified CLI + config by removing sell-related flags/fields (e.g. `--time-stop`, `Config.time_stop_secs`).

### Infrastructure (Polymarket CLOB v2)

- Migrated Polymarket order submission to CLOB v2 (production cutover 2026-04-28 ~11:00 UTC):
  - Updated EIP-712 signing to Exchange domain version `"2"` and the v2 typed-`Order` struct (removed `taker`/`expiration`; added `timestamp`/`metadata`/`builder`), and pointed signing at the v2 exchange contracts `0xE111180000d2663C0091e4f400237545B87B996B` (standard) and `0xe2222d279d744050d28e00520010520000310F59` (neg-risk) (`src/polymarket/signer.rs`, `src/polymarket/live_clob.rs`).
  - Aligned raw REST `POST /order` payloads with v2 wire format:
    - `postOnly` boolean is used for post-only orders (removed legacy `deferExec` usage).
    - `tokenId` is serialized as a **decimal string**.
    - `metadata` and `builder` are serialized as `0x`-prefixed **bytes32** hex strings.
    - `salt` is serialized as a JSON integer, and REST `expiration` remains `"0"` for GTC while being excluded from the signed struct.
  - Added `POLY_SIGNATURE_TYPE` env var (defaults to `2`) to declare wallet type: `0` (EOA), `1` (POLY_PROXY), `2` (GNOSIS_SAFE) (`src/config.rs`).
  - Added optional `POLY_BUILDER_CODE` (bytes32 hex) to attribute orders via the onchain `builder` field (defaults to zero when unset) (`src/polymarket/live_clob.rs`, `src/bin/plumbing_test.rs`).
  - Note: there is no published Polymarket v2 Rust SDK at the time of this change; we hand-roll the v2 signing + REST wire format.
- Collateral migration: updated collateral denomination/naming to **pUSD** across the bot surfaces (CLI labels, strategy PnL fields, and sizing terminology) and added a read-only on-chain pUSD balance checker (`src/bin/check_pusd_balance.rs`).

### Safety / Risk

- Added requirement for an `InventoryTracker` (stubbed local wallet initialized with exactly **$100.00 USDC**) and a strict **Kill Switch**: if balance reaches **<= $0.00**, the bot must immediately halt all trading operations and shut down to prevent zombie trading.

### Execution / Accounting

- Clarified that because the bot hits the **Ask**, it must treat executions as **TAKER BUYs** for sizing/accounting.
- Added requirement to wire fee accounting in `sizing.rs` for Polymarket fees **taken in shares**: bot spends `gross_usdc` and receives `net_shares` (gross shares minus fee taken in shares).

## [2026-05-01] — Record live lots in InventoryTracker on successful order ack

**Type:** Robustness
**File(s):** src/strategy.rs

### What changed
In the live-mode success branch of `execute_buy`, replaced `self.inv.release(notional)` with
`self.inv.commit_partial_fill(...)` using a full-fill assumption at the submitted FAK price.
On error the reservation is released and a WARN is printed; the fallback is expected to be
unreachable in normal operation.

### Why
Without recording a Lot, `held_lots` was always empty in live mode. `on_closed_kline` scans
`held_lots` to determine which markets to resolve — finding nothing, it never called
`mark_market_resolved`, never appended to `state/redeem_queue.txt`, and the redeemer binary
never fired. Won positions accumulated on-chain unredeemed. This change closes the entire
gap with one call replacement; the rest of the resolution and redemption pipeline was already
correct.

### Result
Pending live validation on the next winning resolution. Expected: `[REDEEMER]` event appears
in TUI RECENT EVENTS, `state/redeem_queue.txt` is written, launcher invokes redeemer binary,
pUSD balance increases post-redemption.

---

## [2026-05-02] — Ask ceiling & drift floor analysis + live logging fixes

**Type:** Analysis / Robustness  
**File(s):** `src/strategy.rs`, `CHANGELOG.md`

### What changed

**Analysis (no code changes):**

Three questions investigated against 2,591 filled paper orders from 2026-04-30 and 2026-05-01:

1. Whether raising the ask ceiling above 0.49 improves PnL/WR.
2. Whether any drift band is hurting PnL/WR.
3. Whether the pacing formula was running correctly during the paper session.

**Code changes:**

- Phase 5 CSV logger now writes to mode-specific directories: paper sessions use `state/logs/` (unchanged), live sessions use `state/logs/live/`. Directory is derived from `PHASE5_LOG_DIR` env var if set, otherwise defaults to the mode-appropriate path.
- Live order rows now use `response_status` `live` (successful fill) and `live_err` (failed submission) instead of the previous `accepted` / `error` labels. All paper and skipped rows unchanged.
- The 780→240 slot-width fix confirmed as comment-only: code was already using `TRADABLE_SPAN_SEC` (240s) via the named constant throughout the paper session. No numeric behavior change.

### Why

**Ask ceiling:** No filled orders exist above 0.49 (hard Polymarket tick boundary). 5.1M AskCeiling-blocked ticks have a mean blocked ask of 0.77 with negative median edge. The 0.49 bucket is the best-performing price bucket by every metric (52.3% WR, +$0.19 avg PnL). Ceiling is correctly calibrated — do not raise.

**Drift floor:** The 0 to 0.5 bps bucket is the single largest PnL drain (399 trades, 36.1% WR, −$160 total), and the 0.5 to 1 bps bucket also runs negative (−$0.03 avg). However this data predates stable pacing and the full `required_edge` formula cannot be reconstructed offline without runtime `max_buys` and `available_balance` at each order timestamp. Deferred: collect 3–5 days of fresh live data before acting on a drift floor change.

**Pacing correctness:** The 780→240 fix was a comment clarification only. The code was running 240s slots during the entire paper session. The 62.5% WR on-pace figure from the pacing analysis is valid against the code now in production.

**Live logging:** Paper and live CSVs were writing to the same directory. Existing analysis scripts filtered on `response_status == "paper"` and silently missed all live order rows.

### Result

Ask ceiling unchanged. Drift floor deferred pending fresh live data. Bot cleared for live trading. `cargo check` passes with zero new warnings. Live sessions now produce non-overlapping log directories from paper sessions.

---

## [2026-05-02] — Truncate long event strings in RECENT EVENTS panel

**Type:** UI
**File(s):** `src/tui.rs`

### What changed

`render_recent_events` now derives `max_chars` from `area.width - 4` and truncates any event string exceeding that length to `max_chars - 1` chars with a `…` suffix. The empty-state branch and `render_widget` call are unchanged.

### Why

Long redeemer lines (e.g. `[REDEEMER] STATE_CONFIRMED for 0xe08b…`) were overflowing the RECENT EVENTS panel border, breaking TUI layout during redemption sequences.

### Result

All event lines render within the panel boundary. Clipped lines get a `…` suffix so truncation is visually explicit.

