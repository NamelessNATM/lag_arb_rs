    //! Share price research script:
    //!
    //! - For each active 15‑minute crypto market on Polymarket (BTC/ETH/SOL/XRP Up/Down),
    //!   subscribe to the CLOB order book WS via the existing `MarketManager`/`MarketWebSocket`.
    //! - Record the mid‑price of the YES/Up token every time it changes, along with:
    //!     timestamp_ms, coin, market_id, time_remaining_ms, binance_price,
    //!     pm_share_midprice, best_bid, best_ask, spread
    //!   into `share_price_research.csv`.
    //! - In parallel, watch Binance trades for each coin (using `binance::BinanceClient`)
    //!   and detect "signals" where price moves more than 0.01% within 2 seconds.
    //! - For each signal, log a row to `signal_events.csv` with:
    //!     timestamp_ms, coin, binance_move_pct, pm_share_price_at_signal,
    //!     pm_share_price_500ms_later, pm_share_price_1000ms_later,
    //!     pm_share_price_2000ms_later, pm_share_price_5000ms_later,
    //!     time_remaining_in_market_ms.
    //! - At the end of the run, print per‑coin summary stats.

    use std::collections::{HashMap, VecDeque};
    use std::io::Write;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use anyhow::Result;
    use clap::Parser;
    use chrono::Utc;
    use tokio::sync::{broadcast, mpsc};

    use lag_arb_rs::binance::{BinanceClient, BinanceTick};
    use lag_arb_rs::polymarket::{GammaClient, MarketDuration, MarketManager, OrderbookSnapshot};

    use serde::Serialize;

    const COINS: &[&str] = &["BTC", "ETH", "SOL", "XRP"];
    const SHARE_CSV_PATH: &str = "share_price_research.csv";
    const SIGNAL_CSV_PATH: &str = "signal_events.csv";

/// Signal definition: price move > 0.01% within 2 seconds.
const SIGNAL_WINDOW_MS: u128 = 2000;

    /// Maximum horizon for share‑price follow‑up after a signal.
    const MAX_SIGNAL_HORIZON_MS: u128 = 5000;

    /// Treat mid prices as changed only when they differ by more than this epsilon.
    const MID_CHANGE_EPS: f64 = 1e-9;

    #[derive(Parser, Debug)]
    #[command(name = "share_price_research")]
    #[command(about = "Log Polymarket share mid‑prices and Binance signals for 15‑minute crypto markets")]
    struct Cli {
        /// Data collection duration in minutes
        #[arg(long, default_value = "60")]
        duration_minutes: u64,
    }

    #[derive(Debug)]
    enum Event {
        BinanceTick {
            coin: String,
            timestamp_ms: u128,
            price: f64,
        },
        ClobMid {
            coin: String,
            timestamp_ms: u128,
            market_slug: String,
            time_remaining_ms: i64,
            mid: f64,
            best_bid: f64,
            best_ask: f64,
            spread: f64,
        },
    }

    #[derive(Debug)]
    struct PendingSignal {
        timestamp_ms: u128,
        binance_move_pct: f64,
        pm_price_at_signal: f64,
        pm_price_500ms: Option<f64>,
        pm_price_1000ms: Option<f64>,
        pm_price_2000ms: Option<f64>,
        pm_price_5000ms: Option<f64>,
        time_remaining_ms: i64,
    }

    #[derive(Debug, Default)]
    struct SignalSummary {
        total_signals: u64,
        sum_time_remaining_ms: i64,

        count_500: u64,
        sum_move_500: f64,

        count_1000: u64,
        sum_move_1000: f64,

        count_2000: u64,
        sum_move_2000: f64,

        count_5000: u64,
        sum_move_5000: f64,
    }

    #[derive(Debug, Default)]
    struct CoinState {
        /// Recent Binance prices within the last SIGNAL_WINDOW_MS.
        binance_recent: VecDeque<(u128, f64)>,
        last_binance_price: Option<f64>,

        /// Latest Polymarket mid/bbo for the Up token.
        current_mid: Option<f64>,
        current_best_bid: Option<f64>,
        current_best_ask: Option<f64>,
        current_spread: Option<f64>,
        current_market_slug: Option<String>,
        current_time_remaining_ms: Option<i64>,

        /// Last mid price we actually wrote to the CSV.
        last_logged_mid: Option<f64>,

        /// Signals that have fired but are still waiting for follow‑up prices.
        pending_signals: Vec<PendingSignal>,

        /// Aggregated stats for summary.
        summary: SignalSummary,
    }

    #[derive(Debug, Default)]
    struct CoinCounters {
        binance_ticks: u64,
        clob_mids: u64,
    }

    #[derive(Serialize)]
    struct SharePriceRow {
        timestamp_ms: u128,
        coin: String,
        market_id: String,
        time_remaining_ms: i64,
        binance_price: f64,
        pm_share_midprice: f64,
        best_bid: f64,
        best_ask: f64,
        spread: f64,
    }

    #[derive(Serialize)]
    struct SignalEventRow {
        timestamp_ms: u128,
        coin: String,
        binance_move_pct: f64,
        pm_share_price_at_signal: f64,
        pm_share_price_500ms_later: Option<f64>,
        pm_share_price_1000ms_later: Option<f64>,
        pm_share_price_2000ms_later: Option<f64>,
        pm_share_price_5000ms_later: Option<f64>,
        time_remaining_in_market_ms: i64,
    }

    #[tokio::main]
    async fn main() -> Result<()> {
        let cli = Cli::parse();
        let duration = Duration::from_secs(cli.duration_minutes * 60);

        println!("=== Share Price Research ===\n");
        println!("Coins: {:?}", COINS);
        println!("Duration: {} minutes", cli.duration_minutes);
        println!("Share CSV: {}", SHARE_CSV_PATH);
        println!("Signal CSV: {}\n", SIGNAL_CSV_PATH);

        let (event_tx, mut event_rx) = mpsc::channel::<Event>(16_384);

        // Shared Gamma client (cheaply cloneable) used by all MarketManagers.
        let gamma = GammaClient::new_default()?;

        // Per‑coin setup: Binance client + MarketManager + WS forwarders.
        for &coin in COINS {
            // --- Binance trade stream for this coin ---
            let (mut binance_client, binance_rx) = BinanceClient::new(coin);
            let tx_binance = event_tx.clone();
            let coin_str = coin.to_string();

            tokio::spawn(async move {
                // Run Binance WS client in the background.
                tokio::spawn(async move {
                    binance_client.run().await;
                });

                forward_binance_ticks(coin_str, binance_rx, tx_binance).await;
            });

            // --- Polymarket CLOB WS via MarketManager for this coin ---
            let gamma_clone = gamma.clone();
            let mut manager = MarketManager::new(
                coin.to_string(),
                gamma_clone,
                MarketDuration::FifteenMin,
                30,
                true,
                false,
            );
            let book_rx = manager.subscribe_books();
            manager.start().await?;

            let manager = std::sync::Arc::new(manager);
            let tx_clob = event_tx.clone();
            let coin_str = coin.to_string();

            tokio::spawn(async move {
                forward_clob_midprices(coin_str, manager, book_rx, tx_clob).await;
            });
        }

        drop(event_tx); // main loop holds no sender; tasks own their clones.

        // CSV writers.
        let mut share_writer = csv::Writer::from_path(SHARE_CSV_PATH)?;
        let mut signal_writer = csv::Writer::from_path(SIGNAL_CSV_PATH)?;

        let mut states: HashMap<String, CoinState> = HashMap::new();
        let mut counters: HashMap<String, CoinCounters> = HashMap::new();
        for &coin in COINS {
            states.insert(coin.to_string(), CoinState::default());
            counters.insert(coin.to_string(), CoinCounters::default());
        }

        let deadline = tokio::time::Instant::now() + duration;
        let start_instant = tokio::time::Instant::now();
        let mut last_display = tokio::time::Instant::now();
        let display_interval = Duration::from_millis(500);

        // Main event loop: merge Binance ticks and CLOB mid‑price updates.
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => {
                    println!("\nTime limit reached. Finishing up...");
                    break;
                }
                maybe_ev = event_rx.recv() => {
                    let Some(ev) = maybe_ev else {
                        // All senders dropped
                        break;
                    };

                    // Update simple per-coin counters for live display.
                    match &ev {
                        Event::BinanceTick { coin, .. } => {
                            if let Some(c) = counters.get_mut(coin) {
                                c.binance_ticks += 1;
                            }
                        }
                        Event::ClobMid { coin, .. } => {
                            if let Some(c) = counters.get_mut(coin) {
                                c.clob_mids += 1;
                            }
                        }
                    }

                    if let Err(e) = handle_event(ev, &mut states, &mut share_writer, &mut signal_writer) {
                        eprintln!("Error handling event: {e:?}");
                    }

                    // Periodically print a compact progress line similar to `research_lag`.
                    if last_display.elapsed() >= display_interval {
                        last_display = tokio::time::Instant::now();

                        let elapsed = start_instant.elapsed();
                        let remaining = deadline
                            .checked_duration_since(tokio::time::Instant::now())
                            .unwrap_or_else(|| Duration::from_secs(0));

                        let elapsed_secs = elapsed.as_secs();
                        let remaining_secs = remaining.as_secs();

                        let elapsed_mins = elapsed_secs / 60;
                        let elapsed_rem_secs = elapsed_secs % 60;
                        let remaining_mins = remaining_secs / 60;
                        let remaining_rem_secs = remaining_secs % 60;

                        print!(
                            "\r\x1b[K[{:3}m {:02}s elapsed] Remaining: {:3}m {:02}s | ",
                            elapsed_mins,
                            elapsed_rem_secs,
                            remaining_mins,
                            remaining_rem_secs
                        );

                        for &coin in COINS {
                            if let Some(c) = counters.get(coin) {
                                print!(
                                    "{}: B={} CLOB={}  ",
                                    coin,
                                    c.binance_ticks,
                                    c.clob_mids
                                );
                            }
                        }

                        let _ = std::io::stdout().flush();
                    }
                }
            }
        }

        // Finalize any pending signals using latest known prices.
        let now_ms = now_millis();
        for (coin, state) in states.iter_mut() {
            finalize_all_pending_signals(
                coin,
                state,
                &mut signal_writer,
            )?;
            // Ensure any stragglers are not lost (no further price updates expected).
            // We do not extend follow‑up windows; we just log whatever we have.
            if !state.pending_signals.is_empty() {
                for pending in state.pending_signals.drain(..) {
                    finalize_single_signal(
                        coin,
                        pending,
                        &mut state.summary,
                        &mut signal_writer,
                    )?;
                }
            }
        }

        share_writer.flush()?;
        signal_writer.flush()?;

        // Print per‑coin summary.
        println!("\n=== Signal Summary (per coin) ===\n");
        for &coin in COINS {
            if let Some(state) = states.get(coin) {
                print_coin_summary(coin, &state.summary);
            }
        }

        Ok(())
    }

    async fn forward_binance_ticks(
        coin: String,
        mut rx: broadcast::Receiver<BinanceTick>,
        tx: mpsc::Sender<Event>,
    ) {
        loop {
            let tick = match rx.recv().await {
                Ok(t) => t,
                Err(broadcast::error::RecvError::Closed) => break,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
            };

            let price = match tick {
                BinanceTick::Up(p, _, _) | BinanceTick::Down(p, _, _) => p,
            };
            let ts = now_millis();

            if tx
                .send(Event::BinanceTick {
                    coin: coin.clone(),
                    timestamp_ms: ts,
                    price,
                })
                .await
                .is_err()
            {
                break;
            }
        }
    }

    async fn forward_clob_midprices(
        coin: String,
        manager: std::sync::Arc<MarketManager>,
        mut book_rx: broadcast::Receiver<OrderbookSnapshot>,
        tx: mpsc::Sender<Event>,
    ) {
        eprintln!(
            "[{coin}] forward_clob_midprices: starting CLOB mid‑price forwarder task"
        );

        // Ensure we have an active market before processing snapshots; if none is
        // available yet, keep polling Gamma via the manager until one appears.
        let mut wait_attempts: u64 = 0;
        loop {
            match manager.current_market().await {
                Some(market) => {
                    eprintln!(
                        "[{coin}] forward_clob_midprices: subscribed to initial market slug={} with token_ids={:?}",
                        market.slug, market.token_ids
                    );
                    break;
                }
                None => {
                    wait_attempts += 1;
                    eprintln!(
                        "[{coin}] forward_clob_midprices: no active market yet (attempt {}), retrying in 30s...",
                        wait_attempts
                    );
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
            }
        }

        let mut first_snapshot_logged = false;
        let mut lagged_count: u64 = 0;

        loop {
            let snapshot = match book_rx.recv().await {
                Ok(s) => s,
                Err(broadcast::error::RecvError::Closed) => {
                    eprintln!(
                        "[{coin}] forward_clob_midprices: orderbook channel closed; exiting task"
                    );
                    break;
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    lagged_count += 1;
                    if lagged_count % 100 == 0 {
                        eprintln!(
                            "[{coin}] forward_clob_midprices: lagging on OrderbookSnapshot channel; total lag events={}, missed={} messages in last event",
                            lagged_count, n
                        );
                    }
                    continue;
                }
            };

            // Look up current market info to identify the Up token and end time.
            let market = loop {
                match manager.current_market().await {
                    Some(m) => break m,
                    None => {
                        eprintln!(
                            "[{coin}] forward_clob_midprices: current_market() returned None; waiting 30s and retrying..."
                        );
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                }
            };

            let up_token = match market.up_token() {
                Some(tid) => tid,
                None => {
                    eprintln!(
                        "[{coin}] forward_clob_midprices: market {} missing 'up' token ID; skipping snapshot",
                        market.slug
                    );
                    continue;
                }
            };

            if !first_snapshot_logged {
                eprintln!(
                    "[{coin}] forward_clob_midprices: first snapshot received: market_slug={}, up_token_id={}, snapshot_asset_id={}",
                    market.slug,
                    up_token,
                    snapshot.asset_id
                );
                first_snapshot_logged = true;
            }

            if snapshot.asset_id != up_token {
                continue;
            }

            let best_bid = snapshot.best_bid();
            let best_ask = snapshot.best_ask();
            let mid = snapshot.mid_price();
            if mid <= 0.0 || mid >= 1.0 {
                continue;
            }
            let spread = if best_bid > 0.0 && best_ask > 0.0 {
                best_ask - best_bid
            } else {
                0.0
            };

            let time_remaining_ms = market
                .end_timestamp()
                .map(|end_ts| {
                    let now_ts = Utc::now().timestamp();
                    let remaining = end_ts - now_ts;
                    if remaining <= 0 {
                        0
                    } else {
                        remaining * 1000
                    }
                })
                .unwrap_or(-1);

            let ts = now_millis();

            if tx
                .send(Event::ClobMid {
                    coin: coin.clone(),
                    timestamp_ms: ts,
                    market_slug: market.slug.clone(),
                    time_remaining_ms,
                    mid,
                    best_bid,
                    best_ask,
                    spread,
                })
                .await
                .is_err()
            {
                break;
            }
        }
    }

    fn handle_event(
        ev: Event,
        states: &mut HashMap<String, CoinState>,
        share_writer: &mut csv::Writer<std::fs::File>,
        signal_writer: &mut csv::Writer<std::fs::File>,
    ) -> Result<()> {
        match ev {
            Event::BinanceTick {
                coin,
                timestamp_ms,
                price,
            } => {
                let state = states
                    .get_mut(&coin)
                    .expect("coin state should exist for all configured coins");
                process_binance_tick(&coin, state, timestamp_ms, price, signal_writer)?;
            }
            Event::ClobMid {
                coin,
                timestamp_ms,
                market_slug,
                time_remaining_ms,
                mid,
                best_bid,
                best_ask,
                spread,
            } => {
                let state = states
                    .get_mut(&coin)
                    .expect("coin state should exist for all configured coins");
                process_clob_mid(
                    &coin,
                    state,
                    timestamp_ms,
                    market_slug,
                    time_remaining_ms,
                    mid,
                    best_bid,
                    best_ask,
                    spread,
                    share_writer,
                    signal_writer,
                )?;
            }
        }

        Ok(())
    }

    fn process_binance_tick(
        coin: &str,
        state: &mut CoinState,
        timestamp_ms: u128,
        price: f64,
        signal_writer: &mut csv::Writer<std::fs::File>,
    ) -> Result<()> {
        state.last_binance_price = Some(price);

        // Maintain recent price history (<= SIGNAL_WINDOW_MS).
        state.binance_recent.push_back((timestamp_ms, price));
        while let Some(&(ts, _)) = state.binance_recent.front() {
            if timestamp_ms.saturating_sub(ts) > SIGNAL_WINDOW_MS {
                state.binance_recent.pop_front();
            } else {
                break;
            }
        }

        // Compute move vs the oldest price within the window.
    let (ref_ts, ref_price) = match state.binance_recent.front() {
        Some((ts, p)) => (*ts, *p),
        None => return Ok(()),
    };

    if ref_price <= 0.0 || ref_ts == timestamp_ms {
        return Ok(());
    }

    let pct_move = 100.0 * (price - ref_price) / ref_price;

        // Only log signal if we have a Polymarket mid price for context.
        let pm_mid = match state.current_mid {
            Some(m) => m,
            None => return Ok(()),
        };
        let time_remaining = state.current_time_remaining_ms.unwrap_or(-1);

        let pending = PendingSignal {
            timestamp_ms,
            binance_move_pct: pct_move,
            pm_price_at_signal: pm_mid,
            pm_price_500ms: None,
            pm_price_1000ms: None,
            pm_price_2000ms: None,
            pm_price_5000ms: None,
            time_remaining_ms: time_remaining,
        };

        state.pending_signals.push(pending);

        // Immediately finalize any signals that already exceeded the horizon, in case
        // there have been no Polymarket updates since.
        finalize_all_pending_signals(coin, state, signal_writer)?;

        Ok(())
    }

    fn process_clob_mid(
        coin: &str,
        state: &mut CoinState,
        timestamp_ms: u128,
        market_slug: String,
        time_remaining_ms: i64,
        mid: f64,
        best_bid: f64,
        best_ask: f64,
        spread: f64,
        share_writer: &mut csv::Writer<std::fs::File>,
        signal_writer: &mut csv::Writer<std::fs::File>,
    ) -> Result<()> {
        state.current_mid = Some(mid);
        state.current_best_bid = Some(best_bid);
        state.current_best_ask = Some(best_ask);
        state.current_spread = Some(spread);
        state.current_market_slug = Some(market_slug.clone());
        state.current_time_remaining_ms = Some(time_remaining_ms);

        // Log to share CSV whenever mid price changes.
        let should_log_mid = state
            .last_logged_mid
            .map(|prev| (mid - prev).abs() > MID_CHANGE_EPS)
            .unwrap_or(true);

        if should_log_mid {
            let row = SharePriceRow {
                timestamp_ms,
                coin: coin.to_string(),
                market_id: market_slug,
                time_remaining_ms,
                binance_price: state.last_binance_price.unwrap_or(0.0),
                pm_share_midprice: mid,
                best_bid,
                best_ask,
                spread,
            };
            share_writer.serialize(row)?;
            share_writer.flush()?;
            state.last_logged_mid = Some(mid);
        }

        // Update any pending signals with follow‑up prices at this timestamp.
        update_pending_signals_with_mid(state, timestamp_ms, mid);
        finalize_all_pending_signals(coin, state, signal_writer)?;

        Ok(())
    }

    fn update_pending_signals_with_mid(state: &mut CoinState, now_ms: u128, mid: f64) {
        for pending in &mut state.pending_signals {
            let dt = now_ms.saturating_sub(pending.timestamp_ms);

            if dt >= 500 && pending.pm_price_500ms.is_none() {
                pending.pm_price_500ms = Some(mid);
            }
            if dt >= 1000 && pending.pm_price_1000ms.is_none() {
                pending.pm_price_1000ms = Some(mid);
            }
            if dt >= 2000 && pending.pm_price_2000ms.is_none() {
                pending.pm_price_2000ms = Some(mid);
            }
            if dt >= 5000 && pending.pm_price_5000ms.is_none() {
                pending.pm_price_5000ms = Some(mid);
            }
        }
    }

    fn finalize_all_pending_signals(
        coin: &str,
        state: &mut CoinState,
        signal_writer: &mut csv::Writer<std::fs::File>,
    ) -> Result<()> {
        let now_ms = now_millis();

        let mut remaining = Vec::new();
        for pending in state.pending_signals.drain(..) {
            let dt = now_ms.saturating_sub(pending.timestamp_ms);
            let all_windows_filled = pending.pm_price_500ms.is_some()
                && pending.pm_price_1000ms.is_some()
                && pending.pm_price_2000ms.is_some()
                && pending.pm_price_5000ms.is_some();
            let exceeded_horizon = dt > MAX_SIGNAL_HORIZON_MS + 1000;

            if all_windows_filled || exceeded_horizon {
                finalize_single_signal(coin, pending, &mut state.summary, signal_writer)?;
            } else {
                remaining.push(pending);
            }
        }

        state.pending_signals = remaining;
        Ok(())
    }

    fn finalize_single_signal(
        coin: &str,
        pending: PendingSignal,
        summary: &mut SignalSummary,
        signal_writer: &mut csv::Writer<std::fs::File>,
    ) -> Result<()> {
        let row = SignalEventRow {
            timestamp_ms: pending.timestamp_ms,
            coin: coin.to_string(),
            binance_move_pct: pending.binance_move_pct,
            pm_share_price_at_signal: pending.pm_price_at_signal,
            pm_share_price_500ms_later: pending.pm_price_500ms,
            pm_share_price_1000ms_later: pending.pm_price_1000ms,
            pm_share_price_2000ms_later: pending.pm_price_2000ms,
            pm_share_price_5000ms_later: pending.pm_price_5000ms,
            time_remaining_in_market_ms: pending.time_remaining_ms,
        };
        signal_writer.serialize(row)?;
        signal_writer.flush()?;

        summary.total_signals += 1;
        summary.sum_time_remaining_ms += pending.time_remaining_ms;

        if let Some(p500) = pending.pm_price_500ms {
            summary.count_500 += 1;
            summary.sum_move_500 += p500 - pending.pm_price_at_signal;
        }
        if let Some(p1000) = pending.pm_price_1000ms {
            summary.count_1000 += 1;
            summary.sum_move_1000 += p1000 - pending.pm_price_at_signal;
        }
        if let Some(p2000) = pending.pm_price_2000ms {
            summary.count_2000 += 1;
            summary.sum_move_2000 += p2000 - pending.pm_price_at_signal;
        }
        if let Some(p5000) = pending.pm_price_5000ms {
            summary.count_5000 += 1;
            summary.sum_move_5000 += p5000 - pending.pm_price_at_signal;
        }

        Ok(())
    }

    fn print_coin_summary(coin: &str, summary: &SignalSummary) {
        println!("--- {} ---", coin);
        println!("Signals fired: {}", summary.total_signals);
        if summary.total_signals == 0 {
            println!("(no signals)\n");
            return;
        }

        let avg_time_remaining_ms =
            summary.sum_time_remaining_ms as f64 / summary.total_signals as f64;
        let avg_time_remaining_sec = avg_time_remaining_ms / 1000.0;

        fn fmt_avg(sum: f64, count: u64) -> String {
            if count == 0 {
                "N/A".to_string()
            } else {
                format!("{:.6}", sum / count as f64)
            }
        }

        println!(
            "Avg share move 500ms:  {}",
            fmt_avg(summary.sum_move_500, summary.count_500)
        );
        println!(
            "Avg share move 1000ms: {}",
            fmt_avg(summary.sum_move_1000, summary.count_1000)
        );
        println!(
            "Avg share move 2000ms: {}",
            fmt_avg(summary.sum_move_2000, summary.count_2000)
        );
        println!(
            "Avg share move 5000ms: {}",
            fmt_avg(summary.sum_move_5000, summary.count_5000)
        );
        println!(
            "Avg time remaining at signal: {:.2}s\n",
            avg_time_remaining_sec
        );
    }

    fn now_millis() -> u128 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_else(|_| Duration::from_secs(0))
            .as_millis()
    }

