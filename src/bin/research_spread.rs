//! Spread research script (BTC only):
//!
//! - Connects to Binance (BTC) and Polymarket CLOB (BTC 15-minute markets only).
//! - On every Binance signal (price move > 0.01% within 2000ms), logs a row to
//!   spread_events.csv with timestamp_ms, time_remaining_ms, mid_price, spread,
//!   binance_move_pct, pm_price_500ms, pm_price_1000ms, pm_price_2000ms.
//! - On every CLOB mid update, logs a row to spread_baseline.csv with
//!   timestamp_ms, time_remaining_ms, mid_price, spread (spread distribution at all times).
//! - Prints live progress every 500ms and a summary at the end.

use std::collections::VecDeque;
use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use clap::Parser;
use chrono::Utc;
use tokio::sync::{broadcast, mpsc};

use lag_arb_rs::binance::{BinanceClient, BinanceTick};
use lag_arb_rs::polymarket::{GammaClient, MarketDuration, MarketManager, OrderbookSnapshot};

use serde::Serialize;

const COIN: &str = "BTC";
const SPREAD_EVENTS_CSV_PATH: &str = "spread_events.csv";
const SPREAD_BASELINE_CSV_PATH: &str = "spread_baseline.csv";

/// Signal definition: price move > 0.01% within 2 seconds.
const SIGNAL_WINDOW_MS: u128 = 2000;

/// Horizon for follow-up prices after a signal (we only need 2000ms).
const MAX_SIGNAL_HORIZON_MS: u128 = 3000;

#[derive(Parser, Debug)]
#[command(name = "research_spread")]
#[command(about = "Log spread at signal and baseline for BTC 15-min markets")]
struct Cli {
    /// Data collection duration in minutes
    #[arg(long, default_value = "60")]
    duration_minutes: u64,
}

#[derive(Debug)]
enum Event {
    BinanceTick {
        timestamp_ms: u128,
        price: f64,
    },
    ClobMid {
        timestamp_ms: u128,
        time_remaining_ms: i64,
        mid: f64,
        spread: f64,
    },
}

#[derive(Debug)]
struct PendingSignal {
    timestamp_ms: u128,
    binance_move_pct: f64,
    mid_price: f64,
    spread: f64,
    time_remaining_ms: i64,
    pm_price_500ms: Option<f64>,
    pm_price_1000ms: Option<f64>,
    pm_price_2000ms: Option<f64>,
}

#[derive(Debug, Default)]
struct SpreadSummary {
    total_signals: u64,
    sum_spread_at_signal: f64,
    count_spread_le_010: u64,
    count_spread_le_015: u64,
    count_spread_le_020: u64,
    /// Signals where PM moved in correct direction by 500ms
    profitable_count: u64,
    sum_spread_profitable: f64,
    losing_count: u64,
    sum_spread_losing: f64,
}

#[derive(Debug, Default)]
struct State {
    binance_recent: VecDeque<(u128, f64)>,
    last_binance_price: Option<f64>,

    current_mid: Option<f64>,
    current_spread: Option<f64>,
    current_time_remaining_ms: Option<i64>,

    pending_signals: Vec<PendingSignal>,
    summary: SpreadSummary,
}

#[derive(Debug, Default)]
struct Counters {
    binance_ticks: u64,
    clob_updates: u64,
}

#[derive(Serialize)]
struct SpreadEventRow {
    timestamp_ms: u128,
    time_remaining_ms: i64,
    mid_price: f64,
    spread: f64,
    binance_move_pct: f64,
    pm_price_500ms: Option<f64>,
    pm_price_1000ms: Option<f64>,
    pm_price_2000ms: Option<f64>,
}

#[derive(Serialize)]
struct SpreadBaselineRow {
    timestamp_ms: u128,
    time_remaining_ms: i64,
    mid_price: f64,
    spread: f64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let duration = Duration::from_secs(cli.duration_minutes * 60);

    println!("=== Spread Research (BTC) ===\n");
    println!("Duration: {} minutes", cli.duration_minutes);
    println!("Spread events CSV: {}", SPREAD_EVENTS_CSV_PATH);
    println!("Spread baseline CSV: {}\n", SPREAD_BASELINE_CSV_PATH);

    let (event_tx, mut event_rx) = mpsc::channel::<Event>(16_384);

    let gamma = GammaClient::new_default()?;

    // Binance BTC
    let (mut binance_client, binance_rx) = BinanceClient::new(COIN);
    let tx_binance = event_tx.clone();
    tokio::spawn(async move {
        tokio::spawn(async move {
            binance_client.run().await;
        });
        forward_binance_ticks(binance_rx, tx_binance).await;
    });

    // Polymarket CLOB BTC 15-min
    let mut manager = MarketManager::new(
        COIN.to_string(),
        gamma.clone(),
        MarketDuration::FifteenMin,
        30,
        true,
        false,
    );
    let book_rx = manager.subscribe_books();
    manager.start().await?;
    let manager = std::sync::Arc::new(manager);
    let tx_clob = event_tx.clone();
    tokio::spawn(async move {
        forward_clob_midprices(manager, book_rx, tx_clob).await;
    });

    drop(event_tx);

    let mut spread_events_writer = csv::Writer::from_path(SPREAD_EVENTS_CSV_PATH)?;
    let mut spread_baseline_writer = csv::Writer::from_path(SPREAD_BASELINE_CSV_PATH)?;

    let mut state = State::default();
    let mut counters = Counters::default();

    let deadline = tokio::time::Instant::now() + duration;
    let start_instant = tokio::time::Instant::now();
    let mut last_display = tokio::time::Instant::now();
    let display_interval = Duration::from_millis(500);

    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => {
                println!("\nTime limit reached. Finishing up...");
                break;
            }
            maybe_ev = event_rx.recv() => {
                let Some(ev) = maybe_ev else {
                    break;
                };

                match &ev {
                    Event::BinanceTick { .. } => counters.binance_ticks += 1,
                    Event::ClobMid { .. } => counters.clob_updates += 1,
                }

                if let Err(e) = handle_event(ev, &mut state, &mut spread_events_writer, &mut spread_baseline_writer) {
                    eprintln!("Error handling event: {e:?}");
                }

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
                    let spread_str = state.current_spread
                        .map(|s| format!("{:.4}", s))
                        .unwrap_or_else(|| "N/A".to_string());
                    print!(
                        "\r\x1b[K[{:3}m {:02}s elapsed] Remaining: {:3}m {:02}s | Binance ticks: {} | CLOB updates: {} | spread: {}   ",
                        elapsed_mins,
                        elapsed_rem_secs,
                        remaining_mins,
                        remaining_rem_secs,
                        counters.binance_ticks,
                        counters.clob_updates,
                        spread_str
                    );
                    let _ = std::io::stdout().flush();
                }
            }
        }
    }

    let now_ms = now_millis();
    finalize_all_pending_signals(&mut state, &mut spread_events_writer, now_ms)?;
    if !state.pending_signals.is_empty() {
        for pending in state.pending_signals.drain(..) {
            finalize_single_signal(pending, &mut state.summary, &mut spread_events_writer)?;
        }
    }

    spread_events_writer.flush()?;
    spread_baseline_writer.flush()?;

    print_summary(&state.summary);

    Ok(())
}

async fn forward_binance_ticks(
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
    manager: std::sync::Arc<MarketManager>,
    mut book_rx: broadcast::Receiver<OrderbookSnapshot>,
    tx: mpsc::Sender<Event>,
) {
    let coin = COIN;
    let mut wait_attempts: u64 = 0;
    loop {
        match manager.current_market().await {
            Some(market) => {
                eprintln!(
                    "[{}] forward_clob_midprices: subscribed to market slug={}",
                    coin, market.slug
                );
                break;
            }
            None => {
                wait_attempts += 1;
                eprintln!(
                    "[{}] forward_clob_midprices: no active market yet (attempt {}), retrying in 30s...",
                    coin, wait_attempts
                );
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        }
    }

    let mut lagged_count: u64 = 0;

    loop {
        let snapshot = match book_rx.recv().await {
            Ok(s) => s,
            Err(broadcast::error::RecvError::Closed) => {
                eprintln!("[{}] forward_clob_midprices: channel closed", coin);
                break;
            }
            Err(broadcast::error::RecvError::Lagged(n)) => {
                lagged_count += 1;
                if lagged_count % 100 == 0 {
                    eprintln!(
                        "[{}] forward_clob_midprices: lagged {} times, missed {} in last",
                        coin, lagged_count, n
                    );
                }
                continue;
            }
        };

        let market = loop {
            match manager.current_market().await {
                Some(m) => break m,
                None => {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
            }
        };

        let up_token = match market.up_token() {
            Some(tid) => tid,
            None => continue,
        };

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
                timestamp_ms: ts,
                time_remaining_ms,
                mid,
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
    state: &mut State,
    spread_events_writer: &mut csv::Writer<std::fs::File>,
    spread_baseline_writer: &mut csv::Writer<std::fs::File>,
) -> Result<()> {
    match ev {
        Event::BinanceTick { timestamp_ms, price } => {
            process_binance_tick(state, timestamp_ms, price, spread_events_writer)?;
        }
        Event::ClobMid {
            timestamp_ms,
            time_remaining_ms,
            mid,
            spread,
        } => {
            process_clob_mid(
                state,
                timestamp_ms,
                time_remaining_ms,
                mid,
                spread,
                spread_baseline_writer,
                spread_events_writer,
            )?;
        }
    }
    Ok(())
}

fn process_binance_tick(
    state: &mut State,
    timestamp_ms: u128,
    price: f64,
    spread_events_writer: &mut csv::Writer<std::fs::File>,
) -> Result<()> {
    state.last_binance_price = Some(price);

    state.binance_recent.push_back((timestamp_ms, price));
    while let Some(&(ts, _)) = state.binance_recent.front() {
        if timestamp_ms.saturating_sub(ts) > SIGNAL_WINDOW_MS {
            state.binance_recent.pop_front();
        } else {
            break;
        }
    }

    let (ref_ts, ref_price) = match state.binance_recent.front() {
        Some((ts, p)) => (*ts, *p),
        None => return Ok(()),
    };

    if ref_price <= 0.0 || ref_ts == timestamp_ms {
        return Ok(());
    }

    let pct_move = 100.0 * (price - ref_price) / ref_price;

    let mid_price = match state.current_mid {
        Some(m) => m,
        None => return Ok(()),
    };
    let spread = state.current_spread.unwrap_or(0.0);
    let time_remaining_ms = state.current_time_remaining_ms.unwrap_or(-1);

    let pending = PendingSignal {
        timestamp_ms,
        binance_move_pct: pct_move,
        mid_price,
        spread,
        time_remaining_ms,
        pm_price_500ms: None,
        pm_price_1000ms: None,
        pm_price_2000ms: None,
    };

    state.pending_signals.push(pending);
    finalize_all_pending_signals(state, spread_events_writer, now_millis())?;

    Ok(())
}

fn process_clob_mid(
    state: &mut State,
    timestamp_ms: u128,
    time_remaining_ms: i64,
    mid: f64,
    spread: f64,
    spread_baseline_writer: &mut csv::Writer<std::fs::File>,
    spread_events_writer: &mut csv::Writer<std::fs::File>,
) -> Result<()> {
    state.current_mid = Some(mid);
    state.current_spread = Some(spread);
    state.current_time_remaining_ms = Some(time_remaining_ms);

    // Log every CLOB mid update to baseline CSV
    let row = SpreadBaselineRow {
        timestamp_ms,
        time_remaining_ms,
        mid_price: mid,
        spread,
    };
    spread_baseline_writer.serialize(row)?;
    spread_baseline_writer.flush()?;

    update_pending_signals_with_mid(state, timestamp_ms, mid);
    finalize_all_pending_signals(state, spread_events_writer, now_millis())?;

    Ok(())
}

fn update_pending_signals_with_mid(state: &mut State, now_ms: u128, mid: f64) {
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
    }
}

fn finalize_all_pending_signals(
    state: &mut State,
    spread_events_writer: &mut csv::Writer<std::fs::File>,
    now_ms: u128,
) -> Result<()> {
    let mut remaining = Vec::new();
    for pending in state.pending_signals.drain(..) {
        let dt = now_ms.saturating_sub(pending.timestamp_ms);
        let has_2000ms = pending.pm_price_2000ms.is_some();
        let exceeded_horizon = dt > MAX_SIGNAL_HORIZON_MS;

        if has_2000ms || exceeded_horizon {
            finalize_single_signal(pending, &mut state.summary, spread_events_writer)?;
        } else {
            remaining.push(pending);
        }
    }
    state.pending_signals = remaining;
    Ok(())
}

fn finalize_single_signal(
    pending: PendingSignal,
    summary: &mut SpreadSummary,
    spread_events_writer: &mut csv::Writer<std::fs::File>,
) -> Result<()> {
    let row = SpreadEventRow {
        timestamp_ms: pending.timestamp_ms,
        time_remaining_ms: pending.time_remaining_ms,
        mid_price: pending.mid_price,
        spread: pending.spread,
        binance_move_pct: pending.binance_move_pct,
        pm_price_500ms: pending.pm_price_500ms,
        pm_price_1000ms: pending.pm_price_1000ms,
        pm_price_2000ms: pending.pm_price_2000ms,
    };
    spread_events_writer.serialize(row)?;
    spread_events_writer.flush()?;

    summary.total_signals += 1;
    summary.sum_spread_at_signal += pending.spread;

    if pending.spread <= 0.010 {
        summary.count_spread_le_010 += 1;
    }
    if pending.spread <= 0.015 {
        summary.count_spread_le_015 += 1;
    }
    if pending.spread <= 0.020 {
        summary.count_spread_le_020 += 1;
    }

    // Profitable = PM moved in correct direction by 500ms
    if let Some(p500) = pending.pm_price_500ms {
        let correct_direction = (pending.binance_move_pct > 0.0 && p500 > pending.mid_price)
            || (pending.binance_move_pct < 0.0 && p500 < pending.mid_price);
        if correct_direction {
            summary.profitable_count += 1;
            summary.sum_spread_profitable += pending.spread;
        } else {
            summary.losing_count += 1;
            summary.sum_spread_losing += pending.spread;
        }
    }

    Ok(())
}

fn print_summary(summary: &SpreadSummary) {
    println!("\n=== Spread research summary ===\n");
    println!("Total signals: {}", summary.total_signals);

    if summary.total_signals == 0 {
        println!("(no signals)\n");
        return;
    }

    let mean_spread = summary.sum_spread_at_signal / summary.total_signals as f64;
    println!("Mean spread at signal: {:.4}", mean_spread);

    let pct_le_010 = 100.0 * summary.count_spread_le_010 as f64 / summary.total_signals as f64;
    let pct_le_015 = 100.0 * summary.count_spread_le_015 as f64 / summary.total_signals as f64;
    let pct_le_020 = 100.0 * summary.count_spread_le_020 as f64 / summary.total_signals as f64;
    println!("% of signals where spread <= 0.010: {:.1}%", pct_le_010);
    println!("% of signals where spread <= 0.015: {:.1}%", pct_le_015);
    println!("% of signals where spread <= 0.020: {:.1}%", pct_le_020);

    let total_classified = summary.profitable_count + summary.losing_count;
    if total_classified > 0 {
        let mean_spread_profitable = if summary.profitable_count > 0 {
            summary.sum_spread_profitable / summary.profitable_count as f64
        } else {
            f64::NAN
        };
        let mean_spread_losing = if summary.losing_count > 0 {
            summary.sum_spread_losing / summary.losing_count as f64
        } else {
            f64::NAN
        };
        println!(
            "Mean spread at signal (profitable by 500ms): {}",
            if summary.profitable_count > 0 {
                format!("{:.4} (n={})", mean_spread_profitable, summary.profitable_count)
            } else {
                "N/A".to_string()
            }
        );
        println!(
            "Mean spread at signal (losing by 500ms): {}",
            if summary.losing_count > 0 {
                format!("{:.4} (n={})", mean_spread_losing, summary.losing_count)
            } else {
                "N/A".to_string()
            }
        );
    }
}

fn now_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0))
        .as_millis()
}
