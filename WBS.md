# Work Breakdown Structure (WBS)

This document is the **authoritative roadmap** for the architectural rewrite to the new **Book Arb / Delta-Rebalancing** bot for **15-minute Polymarket Up/Down markets**.

## Guardrails (Non-Negotiable)

- **Hold to Resolution**: Maker **BUY-only**. No sells, no exits, no stop-loss, no take-profit, no “close position” logic.
- **Delta-Rebalancing**: Always buy the **currently favored** side. If favored flips, stop buying the old side and start buying the new favored side.
- **Trigger**: Place a BUY order when \( \text{Polymarket Best Ask} < \text{Fair Price} \).
- **Locked thresholds (all must be true to fire)**:
  - **Drift**: +1 to +10 bps, strictly positive in favored direction (do not trade negative drift).
  - **Time remaining**: 120 to 600 seconds (do not trade in last 2 minutes).
  - **Price ceiling**: Best Ask \( \le 0.85 \).
- **Sizing**:
  - **Initial buy**: $4.00
  - **Follow-on buys** (same market): $2.50
  - **Max buys per market**: 30
- **Execution plumbing**: Integrate the live CLOB signing/execution logic currently in `src/polymarket/live_clob.rs` into the main bot loop.

## CRITICAL — Polymarket CLOB v2 Mandatory Infrastructure Updates (Hard Blockers)

### V2.1 API & SDK Migration (V1 deprecated)

- **Upgrade signer & order schema to CLOB v2**
  - ✅ Update signing logic to **EIP-712 Exchange Domain Version "2"** (implemented in `src/polymarket/signer.rs`).
  - Update the typed-data **order struct** to the v2 schema:
    - ✅ **Add**: `timestamp`, `metadata`, `builder` (signed payload)
    - ✅ **Remove**: `nonce`, `expiration`, `taker`, `feeRateBps` (signed payload)
  - ✅ Ensure signature generation and order submission match the v2 REST payload:
    - Signed struct includes: `salt, maker, signer, tokenId, makerAmount, takerAmount, side, signatureType, timestamp, metadata, builder`
    - ✅ REST body includes `expiration: "0"` for GTC (required on wire, not signed) and omits `taker/nonce/feeRateBps`
    - ✅ Uses `postOnly: true|false` for post-only orders
    - ✅ Implemented in `src/polymarket/live_clob.rs` (`signed_order_to_json`, `post_limit_buy_with_opts`)
- **Builder attribution (v2)**
  - ✅ Optional `POLY_BUILDER_CODE` (bytes32 hex) sets the onchain `builder` field for attribution (defaults to zero if unset).
- **Evaluate/Adopt v2 Rust SDK**
  - If/when an official v2 Rust SDK exists, consider replacing the bespoke signer + REST glue to reduce protocol drift risk.
- **Acceptance criteria**
  - Able to place a maker BUY order end-to-end on v2 (auth ok, signature ok, order accepted).
  - CI/build passes with v2 dependencies and no v1-only code paths used in production.
  - `cargo test` passes; live-network integration tests are `#[ignore]` (run manually).

#### V2 env vars (used by the Rust tooling)

- `POLY_PRIVATE_KEY`
- `POLY_SAFE_ADDRESS`
- `POLY_CLOB_HOST` (optional; defaults to `https://clob.polymarket.com`, or set `https://clob-v2.polymarket.com` for pre-cutover testing)
- `POLY_CHAIN_ID` (optional; defaults to `137`)
- `POLY_SIGNATURE_TYPE` (optional; `0` = EOA, `1` = POLY_PROXY, `2` = GNOSIS_SAFE; defaults to `2`)
- `POLY_BUILDER_CODE` (optional; bytes32 `0x` hex; enables builder attribution)

### V2.2 Collateral Migration to pUSD (inventory + execution)

- **Switch collateral assumptions from USDC.e → pUSD**
  - ✅ Update bot collateral terminology to denominate spend/PnL in **pUSD** (mechanical rename across config/CLI, strategy PnL fields, and sizing helpers).
  - ✅ Add a read-only CLI tool to verify on-chain pUSD balance for the trading funder address (`src/bin/check_pusd_balance.rs`).
- **Collateral Onramp: wrap() for live wallet**
  - Add a task to call `wrap()` on the **Collateral Onramp** contract for the live wallet to convert into pUSD.
  - Add a safe operational flow (dry-run/read-only checks first, then execute) and a post-wrap verification step (balance checks).
- **Acceptance criteria**
  - ✅ Live wallet has sufficient pUSD balance for bot operation (validated via `check_pusd_balance`).
  - ✅ Execution path spends pUSD correctly; no USDC.e assumptions remain in the trading loop (terminology + sizing updated).

### V2.3 Post-v2 Latency Profiling (deployment gate)

- **Hard blocker before any live deployment**
  - Re-run `02_measure_pm_lag.py` against the **v2 order book**.
  - Record the new **median maker reprice speed** (and distribution) and store the result in the changelog/research notes.
- **Go/No-Go criterion**
  - If median maker reprice speed is **faster** than our **112ms execution latency**, the strategy must be **re-evaluated** before going live.
- **Status (paper-trading focus)**
  - ⏸️ Deferred while we build and iterate in **paper trading**. Keep this as a **hard gate** before enabling any live deployment path.

## Phase 0 — Project Setup & Safety Rails

- **Define new strategy module boundaries**
  - Decide the new top-level modules (data feeds, signals, execution, risk/limits, logging).
  - Decide which existing binaries remain as “research tools” vs. production bot.
- **Add a “BUY-only” invariant**
  - Add a hard compile-time/runtime guard conceptually preventing any sell-side order construction.
  - Add a centralized “order intent” type that only supports Maker BUY.
- **Environment & secrets checklist**
  - Document required env vars/keys for Polymarket CLOB + Binance WS.
  - Ensure the bot fails fast if required credentials are missing.

### Phase 0 status (implemented)

- ✅ **Module boundary facades added**
  - Added `src/feeds`, `src/signals`, `src/execution`, `src/risk`, `src/logging` as incremental refactor boundaries (see `docs/phase0-module-map.md`).
- ✅ **BUY-only order intent + single execution choke point**
  - Introduced BUY-only `OrderIntent` and routed strategy execution through a single boundary (`src/execution/order_intent.rs`).
  - SELL submission is not allowed through strategy execution paths (paper-trading-first safety rail).
- ✅ **Paper-vs-live env validation**
  - Added `Config::from_env_for_mode(paper: bool)` to allow paper mode without live credentials, while preserving fail-fast behavior for live-capable modes.
  - Documented env/secrets checklist in `docs/env-secrets.md`.

## Phase 1 — Code Cleanup (Remove legacy strategies & sell logic)

### 1.1 Remove the “Chainlink oracle-lag” strategy

- **Delete/retire Chainlink-specific inputs**
  - ✅ Remove oracle feed polling/parsing (`src/oracle.rs` removed).
  - ✅ Remove any “oracle lag” fair value logic and supporting structs (no oracle-driven strategy paths remain).
- **Remove oracle-driven triggers**
  - ✅ Delete conditionals based on oracle price vs. Polymarket pricing.
  - ✅ Remove related config flags and CLI args (oracle receiver removed; TUI oracle fields removed).

### 1.2 Remove “Crash Arb” strategy

- **Retire crash arb entrypoint**
  - ✅ Remove `src/bin/crash_arb_main.rs` from the production path (deleted; bin removed from `Cargo.toml`).
  - ✅ Remove `src/crash_arb.rs` logic if it is not reused (deleted).
- **Remove crash-specific state machines**
  - ✅ Delete crash detection and crash-only gating logic (module removed).

### 1.3 Remove all exit/sell/position-unwind logic

- **Eliminate any SELL order flow**
  - ✅ Remove sell-side order construction/submission from the main strategy (strategy is BUY-only scaffold).
  - ✅ Remove “take profit / stop loss / exit on …” branches (no exits/unwinds).
- **Audit for hidden sell paths**
  - ✅ Remove any “reduce-only”, “close position”, “hedge”, or “flatten” commands from strategy paths.

### 1.4 Clean config surfaces and CLI

- **New strategy-first CLI**
  - ✅ Remove legacy CLI flags related to oracle/crash (e.g. removed `--time-stop` and oracle wiring).
  - ⏳ Add flags only for: market universe selection, logging paths, dry-run toggle (optional), and WS endpoints (Phase 2+).

## Phase 2 — Plumbing Integration (Binance Spot WS + live CLOB signer)

### 2.1 Binance Spot WebSocket integration for 15m drift

- **Subscribe to required stream(s)**
  - Ensure we can compute the **15m candle open** and the **current price** for drift.
  - Handle reconnects, staleness detection, and resubscribe behavior.
- **Normalized price feed**
  - Create a single “spot price snapshot” struct with:
    - candle_open_price (15m)
    - last_price (prefer trade stream; fallback to kline close)
    - kline_start_ms (canonical 15m bucket id)
    - observed_at_ms
    - derived drift_bps
- **Time alignment**
  - Define how we identify the current 15m bucket and what constitutes the “open”.
  - Ensure drift is computed from the correct candle open and updated continuously.

#### Phase 2.1 status (implemented)

- ✅ **Dual-stream drift feed added**
  - Kline `15m` stream provides canonical **open** + **bucket rollover**.
  - Trade `@trade` stream provides low-latency **last price**; drift falls back to kline close when trades are stale.
  - Implementation: `src/feeds/binance_spot.rs`
  - Note: symbol mapping shared via `binance::coin_to_stream_symbol()`.

### 2.2 Integrate Polymarket CLOB live signing & maker order placement

- **Extract and reuse `src/bin/latency_test/clob.rs`**
  - Move the signer/execution primitives to a library location (e.g. `src/clob/`).
  - Make the production bot depend on the shared module (no duplicate logic).
- **Maker BUY order builder**
  - Implement one order-construction path: **Maker BUY** at a target price and size.
  - Ensure we can target a specific token/side for a given Up/Down market.
- **Order submission plumbing**
  - Implement submit + handle response (order id, rejections, auth failures).
  - Implement rate limiting/backoff for transient errors.
- **Orderbook ingestion**
  - Fetch/subscribe to best ask for both sides.
  - Normalize “best ask” into a single interface used by the strategy.

#### Phase 2.2 status (implemented)

- ✅ **Shared live CLOB client extracted into library**
  - Extracted the latency-test-only v2 L2 auth + order submit/cancel + user fill WS into: `src/polymarket/live_clob.rs`.
  - Removed the duplicate harness copy (`src/bin/latency_test/clob.rs`).
  - `plumbing_test` and `latency_test` reuse the shared library module (no duplicate signing/wire-format logic).
- ✅ **BUY-only live execution is wired end-to-end**
  - Removed the `ClobClient::place_order` stub and routed `execution::execute_intent()` through `LiveClob::post_limit_buy_with_opts()`, returning the CLOB `orderID`.
  - Strategy live path constructs `LiveClob` in `src/main.rs` (paper mode skips) and submits Maker BUY intents through the execution choke point.
- ✅ **Best-ask normalization added (per-side)**
  - Kept `src/polymarket/book_helpers.rs` for small helper utilities (best ask / up-down side mapping).
  - Added `src/feeds/polymarket_book.rs` (`BestAskFeed` → `BestAskSnapshot`) to publish best-ask changes for Up/Down as a strategy-facing stream.

### Phase 2 acceptance criteria (current)

- ✅ Binance drift snapshots available via dual-stream feed (kline-open + trade-last, fallback to kline close).
- ✅ Polymarket live CLOB module is shared library code (no duplication in bins).
- ✅ `cargo test --lib` passes (live-network integration tests remain `#[ignore]` and are run manually).

## Phase 3 — Core Logic Implementation (Fair Price + drift-from-open tracker)

### Phase 3 scope guardrails (BTC 15m only)

- **Tradeable universe**
  - ✅ Only `btc-updown-15m-*` slugs are tradeable in Phase 3 (format gate). All other markets must be treated as **no-trade** (log + continue).
- **Edge floor (configurable)**
  - ✅ Add `edge_floor` (default `0.01`) and define the trigger as:
    - \( (fair\_price - best\_ask) \ge edge\_floor \)
  - Do **not** use the weaker trigger `fair > ask` without the floor.
- **Freshness thresholds (concrete)**
  - ✅ Spot snapshot age \( \le 2s \)
  - ✅ Best-ask snapshot age \( \le 2s \)

### 3.1 Drift-from-open tracker

- **Drift calculation**
  - Define drift in basis points:
    - \( drift\_bps = 10{,}000 \times \frac{(last - open)}{open} \)
  - Ensure sign conventions match “favored direction” mapping for Up/Down.
- **Validity checks**
  - ✅ Reject drift if open is missing, stale, or **bucket mismatch** (“phantom strike” Trap #81).
  - ✅ Verify `open` is snapped **exactly once** at the market window open and held constant for the full 900s window.
  - ✅ Enforce window alignment: `SpotPriceSnapshot.kline_start_ms/1000` must match the market slug timestamp (non-fatal gate fail; log once per window; continue).
  - Emit diagnostics when drift cannot be computed.

### 3.2 Time-left computation for 15m markets

- **Market schedule model**
  - ✅ Define how we determine the current 15m market’s end timestamp.
  - ✅ Compute `time_left_s` as integer seconds to end.
- **Staleness & edge cases**
  - Handle clock skew and late data.
  - ✅ Stop trading when time_left_s < 120.

### 3.3 Fair Price calculator (probability)

- **Design the function**
  - ✅ `fair_prob = f(drift_bps, time_left_s)` producing a probability in \([0, 1]\).
  - ✅ If `tau_s <= 0`, return **None** (no clamping to 1.0).
  - Ensure monotonic intuition:
    - Larger positive drift → higher fair probability for the favored side.
    - Less time left (within allowed band) may increase confidence if drift persists (or per your chosen model).
- **Calibration hook**
  - ✅ Keep coefficients/config in one place so we can retune without code surgery.
  - ✅ Add tests for boundary behavior (clamping, NaNs, extreme drift).
- **Up/Down mapping**
  - ✅ Define `fair_price_down(d, τ) = 1 - fair_price_up(d, τ)` using the **same** `d` and `τ` (do **not** negate `d`). Add a code comment to prevent regressions.
- **Output mapping**
  - Convert `fair_prob` to a “fair price” comparable to Polymarket ask (e.g. cents as \(0.00..1.00\)).
- **Test pinning (non-negotiable)**
  - ✅ Add pinned numeric snapshot tests computed once from Python (`scipy.stats.norm.cdf`) for the calibrated `(σ, μ)` values (tolerance `1e-9`).
  - ✅ Do **not** ship TODO placeholders or compute “reference” values from the same Rust implementation under test (tautology).
- **No empirical override table in Phase 3**
  - Keep Phase 3 as the pure formula only; revisit overrides in Phase 4 if paper results show tail issues.

## Phase 4 — Execution Engine (Delta-rebalancing + gating + sizing + limits)

### 4.0 State management (inventory & safety)

- **InventoryTracker (stubbed local wallet)**
  - ✅ Build an `InventoryTracker` abstraction used by the execution engine.
  - ✅ For now this is a stubbed local wallet initialized with exactly **$100.00 USDC**.
  - ✅ Track **paper PnL** and **transiently locked capital** (e.g., in-flight orders / pending simulated fills) separately from free balance.
  - ✅ Track **unredeemed wins** explicitly to avoid false kill-switch triggers during settlement latency:
    - ✅ `winning_value_pending_redemption_pusd`: pUSD value for resolved winning shares that have not yet redeemed/credited.
  - ✅ **Redemption lifecycle must be an explicit state machine (non-negotiable)**:
    - ✅ `HELD → PENDING_REDEMPTION (3s timer) → REDEEMED`
    - ✅ Do **not** allow instant-credit shortcuts; they make the kill-switch fix meaningful.
- **Kill Switch (non-negotiable)**
  - ✅ If `available_for_kill_check <= 0.0`, the bot must **immediately halt all trading operations and shut down** (no further order placement, no retries) to prevent zombie trading.
  - ✅ Where: `available_for_kill_check = free_balance + winning_value_pending_redemption_pusd` (not just free/available balance).

### 4.1 Market-side selection (favored side)

- **Define “favored”**
  - ✅ Decide whether “favored” is based on:
    - Polymarket implied probability (e.g., lower ask side), or
    - Fair Price direction vs. asks, or
    - ✅ Drift-based gating with **Up-only** direction (positive drift only; never trade negative drift).
- **Direction constraint (Phase 4)**
  - ✅ Phase 4 emits BUY signals for **Up only** (no Down entries).
  - ✅ Drift sign flips to negative are treated as a hard gate failure (skip trading), not a side flip.

### 4.2 Threshold gating (hard lock)

- **Drift gate**
  - ✅ Only allow \( +1 \le drift\_bps \le +10 \) for the favored direction.
  - ✅ Never trade negative drift.
- **Time gate**
  - ✅ Only allow \( 120 \le time\_left\_s \le 600 \).
- **Price ceiling**
  - ✅ Only allow if Best Ask \( \le 0.85 \).
- **Data quality gates**
  - ✅ Require fresh Binance snapshot and fresh best ask quotes.

### 4.3 Trigger & order placement

- **Trigger condition**
  - ✅ If Best Ask < Fair Price, prepare a **TAKER BUY** at **Best Ask** via an **IOC limit order**.
  - ✅ Do **NOT** use post-only for Phase 4 (post-only contradicts intentional taker-at-ask execution).

### 4.4 Sizing & per-market limits

- **Execution type & fee accounting (critical)**
  - ✅ Because the bot hits the **Ask** price, treat executions as **TAKER BUYs** for sizing and accounting.
  - ✅ Wire up the existing fee logic in `sizing.rs` to correctly account for Polymarket fees **taken in shares**:
    - ✅ Bot spends `gross_usdc`
    - ✅ Bot receives `net_shares` (gross shares minus fee taken in shares)
- **Per-market buy counter**
  - ✅ Track buy_count per market (reset each new 15m market).
  - ✅ Enforce a **capital-scaled cap** (not a static 30) that mirrors 0x8dxd-style scaling:
    - ✅ Define `budget = available_balance / safety_factor`
    - ✅ If `budget < $4.00`, cap = 0
    - ✅ Else `max_buys_per_market = 1 + floor((budget - 4.00) / 2.50)`
    - ✅ Default `safety_factor = 4.0` (cap any single market to ~25% of bankroll), configurable via env var.
    - ✅ Re-evaluate on every market change (not just startup).
- **Initial vs follow-on sizing**
  - ✅ First buy: $4.00 notional.
  - ✅ Subsequent: $2.50 notional.
  - ✅ Verified by deterministic integration test: ≥3 buys in one market (1×$4 + ≥2×$2.50 follow-ons) with no sells/exits.
- **Optional: tapering**
  - If you want tapering beyond initial/follow-on, define a schedule now (otherwise keep strict two-tier sizing).

### 4.5 Idempotency and duplicate prevention

- **Order de-duplication**
  - ✅ Prevent repeated orders on the same quote tick when signals remain true.
  - ✅ Use a minimum cooldown or require quote change / fair price delta.
  - ✅ Pin down fingerprint rounding (anything finer is noise):
    - ✅ `best_ask` and `fair_price` rounded to the **nearest cent**
    - ✅ `time_left_bucket` rounded to the **nearest 30s**
- **Restart safety**
  - ✅ Persist minimal per-market state (buy count, last order time, favored side) so restarts don’t spam buys.
  - ✅ Decide paper-state persistence explicitly:
    - ✅ Persist full paper inventory across restarts (default path `state/paper_inventory_v1.json`, override via `PAPER_INVENTORY_PATH`).
      - ✅ Hard-block live mode if `PAPER_INVENTORY_PATH` is set (refuse to start).
      - ✅ On unsupported/corrupt schema: rename to `.bak.<unix_ts>`, warn, start fresh.

## Phase 5 — Data Logging (Replace crash CSVs with new metrics)

### 5.1 Define the new logging schema

- **Per-tick metrics**
  - timestamp_ms (**millisecond** timestamps; sub-second sequencing matters)
  - decision_tick_id (UUID or monotonic counter; join key tick → order)
  - market_id / market_slug
  - favored_side (Up/Down)
  - best_ask
  - fair_price
  - fair_edge = fair_price - best_ask
  - up_ask AND down_ask (capture both even though Phase 4 trades Up only)
  - drift_bps (raw and “favored-direction” signed)
  - time_left_ms
  - binance_spot_kline_start_ms (catches cross-window mismatches)
  - binance_spot_open_price, binance_spot_last_price (raw drift inputs)
  - spot_age_ms, ask_age_ms (debug freshness gates)
  - gating booleans (drift_ok, time_ok, price_ok, data_ok)
  - buy_count
  - available_balance, locked_balance, pending_redemption (inventory state correlation)
  - max_buys_for_market (dynamic cap at this tick)
- **Per-order metrics**
  - timestamp_ms
  - decision_tick_id (matches the tick row that triggered this order)
  - order_id
  - notional_pusd (explicitly 4.00 or 2.50)
  - submitted_price
  - expected_fill_price, actual_fill_price, slippage_bps
  - size_shares
  - latency_submit_to_ack_ms
  - response status / error
  - error_class enum (separate from raw error string for clean filtering)

### 5.2 Implement CSV outputs (adapt existing crash CSV approach)

- **File rotation**
  - Rotate by day and/or by market interval.
- **Crash CSV deprecation**
  - Replace crash-specific columns with the above schema.
  - Keep backward-compatible folder naming only if needed.

### 5.3 Stream 3 — Orderbook event capture (Parquet, best-effort)

- **Goal**: capture every Polymarket WS book/delta/trade message for offline replay/debug.
- **Schema** (per-event):
  - received_at_ms, event_ts_ms, event_type, market_id, asset_id, side, price, size, raw JSON blob
- **Hot path**: mpsc channel from WebSocket handler → writer task. Never block strategy/WS on disk.
- **Backpressure**: lossy under load is acceptable; log WARN summary `dropped N events in last 60s`.
- **Batching + layout**:
  - batch closes every N minutes or N MB (whichever first)
  - files at state/orderbook_capture/YYYY-MM-DD/HH/*.parquet
  - compression: zstd
- **Safe-to-sync close protocol (EC2-side only)**:
  - write *.parquet.tmp while in-flight
  - on close: fsync then atomic rename *.parquet.tmp → *.parquet
  - sync tools must only match *.parquet, never *.parquet.tmp
- **Downloader / cold archive**:
  - do not implement any bot-internal download/upload (avoid network contention → freshness gate trips)
  - operator pulls completed parquets over SSH from a separate local machine; local sync tooling lives outside this repo

### 5.4 Post-run summaries (optional but useful)

- **Market-level summary row**
  - total_buys
  - avg edge at buy
  - favored flips count
  - time-in-band duration

## Outstanding — Live mode resolution & operator-facing truth

- **Live inventory / PnL vs bot state**: Automated Binance-based settlement (`on_closed_kline`, `bootstrap_binance_resolution_backfill`) is **paper-only** today. In **live** mode the bot does not mark markets resolved from the same path, so in-process PnL, kill-switch inputs, and held-lots display can lag or freeze versus Polymarket until settlement is wired (chain/UI reconciliation or an enabled live resolution pipeline).
- **TUI honesty**: Until live resolution lands, the terminal UI should surface a clear **[LIVE MODE]** banner directing operators to Polymarket UI for authoritative live PnL (see plan `.cursor/plans/tui_binance_and_pnl_*.plan.md`).
- **Live headline bankroll**: Target UX is for **live** mode **bankroll** (and optional kill-switch inputs) to reflect **actual Polygon wallet pUSD/USDC.e balance**, not only `InventoryTracker` internal accounting — follow-on after dual-path resolution + redemption reconciliation land (see same plan).

## Phase 6 — Validation (No code behavior drift from requirements)

- **Requirement conformance checklist**
  - Confirm no sell/exit code paths remain.
  - Confirm thresholds are hard-gated.
  - Confirm maker BUY-only order placement.
  - Confirm per-market buy cap and sizing rules.
- **Dry-run mode**
  - Emit “would place order” logs with full context, without submitting.
  - Ensure dry-run and live paths share the same gating logic.

## Phase: Advanced Paper Trading Simulation Upgrade

- **Dynamic Latency Injection (One-Way Execution Lag)** — **DEFERRED** (not implemented; see CHANGELOG).
  - Implement a latency measurement function that measures **WebSocket Ping/Pong RTT** to the **Polymarket CLOB**.
  - Do **not** hardcode a delay.
  - When a paper trade triggers, wait for `measured_rtt / 2` (one-way execution flight time) before checking the order book to simulate the fill.
  - Rationale: data-ingest lag is already baked into the WS-driven timeline; this delay specifically tests whether top-of-book liquidity disappears before our real request would arrive.
- **Top-of-Book Depth & Slippage** — **DONE** (paper): walk-the-book FAK simulation + VWAP + `levels_consumed` / Phase 5 slippage columns; optional latency delay above remains deferred.
- **Taker Fee Integration** — **DONE** (Crypto schedule in `sizing.rs`); other market categories deferred until `getClobMarketInfo`-style plumbing exists.
- **$100 Inventory Kill Switch**
  - Ensure the simulator uses `InventoryTracker` initialized with exactly **$100.00 USDC**.
  - Track all paper PnL and transiently locked capital, and trigger a hard shutdown if available balance reaches **<= $0.00**.

