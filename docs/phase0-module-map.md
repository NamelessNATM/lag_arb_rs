# Phase 0 module map (paper-trading-first)

This is a **Phase 0 boundary map** to support incremental refactors without behavior drift.

## Boundaries

- **feeds/**
  - Current homes:
    - `src/binance.rs` (Binance WS ticks)
    - `src/oracle.rs` (RTDS oracle feed)
    - `src/polymarket/ws.rs` + `src/polymarket/market_manager.rs` (order books + market selection)
  - Phase 0 facade:
    - `src/feeds/mod.rs`

- **signals/**
  - Current homes:
    - `src/strategy.rs` contains signal triggers and gating intertwined with execution/state.
  - Phase 0 facade (placeholder):
    - `src/signals/mod.rs`

- **execution/**
  - Current homes:
    - Research/live signing + order placement reference: `src/bin/latency_test/clob.rs`
    - Signing primitives: `src/polymarket/signer.rs`
    - Minimal CLOB metadata client (tick-size, neg-risk): `src/polymarket/clob.rs`
  - Phase 0 facade:
    - `src/execution/mod.rs`

- **risk/**
  - Current homes:
    - `src/sizing.rs` (fees + share math helpers)
  - Phase 0 facade:
    - `src/risk/mod.rs`

- **logging/**
  - Current homes:
    - `src/tui.rs` (terminal UI)
    - CSV writers live inside `src/strategy.rs` today (to be extracted later)
  - Phase 0 facade:
    - `src/logging/mod.rs`

## Entry points (binaries)

- **Production-ish**
  - `src/main.rs` (current bot entrypoint; supports `--paper`)

- **Research/tools**
  - `src/bin/latency_test/*`
  - `src/bin/research_*`
  - `src/bin/threshold_sweeper.rs`
  - `src/bin/measure_binance_latency.rs`
  - `src/bin/check_pusd_balance.rs` (ops/read-only helper)

