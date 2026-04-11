//! Backtest trade frequency and win rates using oracle_lag_research.csv.
//!
//! For SOL and XRP:
//! - Assume Polymarket lags Binance by 1000 ms.
//! - Only consider Binance moves with volatility <= 0.05% over a 2s window.
//! - Sweep minimum Binance move thresholds and simulate simple one-legged PM trades.
//!
//! Run: cargo run --bin threshold_sweeper

use std::collections::HashMap;
use std::fs::File;

use anyhow::Result;

const CSV_PATH: &str = "oracle_lag_research.csv";

/// Symbols we care about in this backtest.
const COINS: &[&str] = &["solusdt", "xrpusdt"];

/// Minimum trigger thresholds in percent.
const MIN_THRESHOLDS_PCT: &[f64] = &[0.005, 0.008, 0.010, 0.012, 0.015, 0.018];

/// Volatility ceiling in percent (max Binance move over the 2s window).
const MAX_VOL_PCT: f64 = 0.05;

/// Signal window and cooldown in milliseconds.
const SIGNAL_WINDOW_MS: u128 = 2000;
const COOLDOWN_MS: u128 = 5000;

/// Fixed Oracle lag we want to test, in milliseconds.
const ORACLE_LAG_MS: u128 = 1000;

#[derive(Debug, Clone)]
struct Tick {
    ts_ms: u128,
    price: f64,
}

#[derive(Debug, serde::Deserialize)]
struct CsvRow {
    local_timestamp_ms: String,
    exchange_name: String,
    symbol: String,
    price: f64,
}

fn main() -> Result<()> {
    println!("=== Threshold Sweeper Backtest ===\n");
    println!("CSV source: {}", CSV_PATH);
    println!("Coins: SOL, XRP");
    println!(
        "Assumptions: oracle lag = {} ms, volatility ceiling = {:.3}%\n",
        ORACLE_LAG_MS, MAX_VOL_PCT
    );

    let (binance, polymarket) = load_ticks(CSV_PATH)?;

    for &coin in COINS {
        println!("┌─────────────────────────────────────────────────────────────┐");
        println!("│ Coin: {}", coin.to_uppercase());
        println!("├─────────────────────────────────────────────────────────────┤");
        println!(
            "│ {:>9} | {:>10} | {:>10} | {:>18}",
            "Min %", "Trades", "Win %", "Avg Gross P&L %"
        );
        println!("├───────────┼────────────┼────────────┼──────────────────────┤");

        let bin_ticks = match binance.get(coin) {
            Some(v) if !v.is_empty() => v.as_slice(),
            _ => {
                println!("│ No Binance data for {} in CSV.", coin.to_uppercase());
                println!("└─────────────────────────────────────────────────────────────┘\n");
                continue;
            }
        };
        let pm_ticks = match polymarket.get(coin) {
            Some(v) if !v.is_empty() => v.as_slice(),
            _ => {
                println!("│ No Polymarket data for {} in CSV.", coin.to_uppercase());
                println!("└─────────────────────────────────────────────────────────────┘\n");
                continue;
            }
        };

        for &min_thr_pct in MIN_THRESHOLDS_PCT {
            let (trades, wins, avg_pnl_pct) =
                simulate_threshold(bin_ticks, pm_ticks, min_thr_pct, MAX_VOL_PCT);
            let win_rate = if trades == 0 {
                0.0
            } else {
                100.0 * wins as f64 / trades as f64
            };
            println!(
                "│ {:>7.3}% | {:>10} | {:>8.2}% | {:>16.4}%",
                min_thr_pct, trades, win_rate, avg_pnl_pct
            );
        }

        println!("└─────────────────────────────────────────────────────────────┘\n");
    }

    Ok(())
}

/// Load Binance and Polymarket ticks per symbol from the CSV.
fn load_ticks(
    path: &str,
) -> Result<(HashMap<String, Vec<Tick>>, HashMap<String, Vec<Tick>>)> {
    let file = File::open(path)?;
    let mut rdr = csv::Reader::from_reader(file);

    let mut binance: HashMap<String, Vec<Tick>> = HashMap::new();
    let mut polymarket: HashMap<String, Vec<Tick>> = HashMap::new();

    for result in rdr.deserialize() {
        let row: CsvRow = result?;
        let ts = row.local_timestamp_ms.parse::<u128>().unwrap_or(0);
        let sym = row.symbol.to_lowercase();
        if !COINS.contains(&sym.as_str()) {
            continue;
        }
        let tick = Tick {
            ts_ms: ts,
            price: row.price,
        };
        if row.exchange_name == "binance" {
            binance.entry(sym.clone()).or_default().push(tick);
        } else if row.exchange_name == "polymarket" {
            polymarket.entry(sym.clone()).or_default().push(tick);
        }
    }

    for v in binance.values_mut() {
        v.sort_by_key(|t| t.ts_ms);
    }
    for v in polymarket.values_mut() {
        v.sort_by_key(|t| t.ts_ms);
    }

    Ok((binance, polymarket))
}

/// Last-known price at or before timestamp.
fn price_at_time(ticks: &[Tick], t_ms: u128) -> Option<f64> {
    ticks
        .iter()
        .filter(|t| t.ts_ms <= t_ms)
        .max_by_key(|t| t.ts_ms)
        .map(|t| t.price)
}

/// Simulate threshold-based trades for a single coin.
///
/// - `min_thr_pct`: minimum Binance move (in %) to trigger.
/// - `max_vol_pct`: maximum Binance move (in %) allowed within the 2s window.
fn simulate_threshold(
    binance: &[Tick],
    polymarket: &[Tick],
    min_thr_pct: f64,
    max_vol_pct: f64,
) -> (u64, u64, f64) {
    if binance.len() < 2 || polymarket.is_empty() {
        return (0, 0, 0.0);
    }

    let min_thr_frac = min_thr_pct / 100.0;
    let max_vol_frac = max_vol_pct / 100.0;

    let mut trades: u64 = 0;
    let mut wins: u64 = 0;
    let mut sum_pnl_pct: f64 = 0.0;

    let mut i: usize = 0;
    while i + 1 < binance.len() {
        let start = &binance[i];
        let t_start = start.ts_ms;
        let p_start = start.price;
        let window_end = t_start.saturating_add(SIGNAL_WINDOW_MS);

        // Search forward in the 2s window for first time price crosses min threshold,
        // while ensuring the move is still below the volatility ceiling.
        let mut signal_idx: Option<usize> = None;
        let mut j = i + 1;
        while j < binance.len() && binance[j].ts_ms <= window_end {
            let p = binance[j].price;
            if p > p_start {
                let move_frac = (p - p_start) / p_start;
                if move_frac >= min_thr_frac && move_frac <= max_vol_frac {
                    signal_idx = Some(j);
                    break;
                }
            }
            j += 1;
        }

        if let Some(sig_idx) = signal_idx {
            let sig_tick = &binance[sig_idx];
            let t_exec = sig_tick.ts_ms;

            // Execution: PM price at the signal millisecond.
            if let Some(pm_exec_price) = price_at_time(polymarket, t_exec) {
                // Resolution: PM price exactly ORACLE_LAG_MS later.
                let t_resolve = t_exec.saturating_add(ORACLE_LAG_MS);
                if let Some(pm_future_price) = price_at_time(polymarket, t_resolve) {
                    let pnl_pct = (pm_future_price - pm_exec_price) / pm_exec_price * 100.0;
                    trades += 1;
                    sum_pnl_pct += pnl_pct;
                    if pnl_pct > 0.0 {
                        wins += 1;
                    }
                }
            }

            // Cooldown: move i forward by 5 seconds from the signal time.
            let cooldown_end = t_exec.saturating_add(COOLDOWN_MS);
            while i < binance.len() && binance[i].ts_ms < cooldown_end {
                i += 1;
            }
        } else {
            i += 1;
        }
    }

    let avg_pnl_pct = if trades == 0 {
        0.0
    } else {
        sum_pnl_pct / trades as f64
    };

    (trades, wins, avg_pnl_pct)
}

