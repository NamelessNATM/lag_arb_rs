# Phase 5 logging (EC2-side)

Phase 5 adds three **bot-side** outputs:

## Stream 1: per-tick CSV

- **Path**: `state/logs/phase5/ticks_YYYY-MM-DD.csv`
- **Clock**: all timestamps are **milliseconds since epoch**.
- **Join key**: `decision_tick_id` (monotonic counter) is emitted on each decision tick.

This file is intended to answer: “why didn’t we trade?” by recording raw inputs (spot open/last, asks), freshness ages, gating booleans, and inventory state.

## Stream 2: per-order CSV

- **Path**: `state/logs/phase5/orders_YYYY-MM-DD.csv`
- **Join key**: `decision_tick_id` matches the tick row that triggered the order.

This file is intended to answer: “what did we try to submit and what happened?” including explicit notional sizing and submit→ack latency.

## Stream 3: Polymarket WS orderbook capture (Parquet)

- **Enable**: set `ORDERBOOK_CAPTURE=1`
- **Optional**: `ORDERBOOK_CAPTURE_DIR` (defaults to `state`)
- **Path layout**: `state/orderbook_capture/YYYY-MM-DD/HH/*.parquet`
- **Compression**: zstd
- **Backpressure policy**: best-effort and **lossy** under load; events may be dropped and the bot will log WARN summaries.

### Safe-to-sync protocol

The bot uses an atomic “safe to grab” convention for Parquet files:

- While writing: `*.parquet.tmp`
- On successful close: **fsync**, then atomic rename to `*.parquet`

Any external sync tool **must only match `*.parquet`**, never `*.parquet.tmp`.

## Operator workflow (SSH pull)

The operator is expected to have SSH access from a separate local machine and **pull completed `*.parquet` files** from the EC2 instance.

This repo intentionally does **not** document local-side sync tooling; it lives separately from the bot.

