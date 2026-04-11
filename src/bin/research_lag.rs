//! Standalone research script: measure lag and price relationship between
//! Binance and Polymarket Oracle for BTC, ETH, SOL, XRP.
//!
//! Phase 1: Log ticks from both sources to CSV.
//! Phase 2: Compute spread, lead/lag, and directional accuracy per coin.
//!
//! Run: cargo run --bin research_lag [-- --duration-minutes 60]

use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use linreg::linear_regression_of;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const BINANCE_STREAMS_URL: &str =
    "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/solusdt@trade/xrpusdt@trade";
const POLYMARKET_RTDS_URL: &str = "wss://ws-live-data.polymarket.com";

const SYMBOLS: &[&str] = &["btcusdt", "ethusdt", "solusdt", "xrpusdt"];
const CSV_PATH: &str = "oracle_lag_research.csv";

/// One price tick from either exchange.
#[derive(Debug, Clone)]
struct PriceRecord {
    local_timestamp_ms: u128,
    exchange_name: String,
    symbol: String,
    price: f64,
}

/// Binance combined stream wrapper: { "stream": "btcusdt@trade", "data": { "p": "123.45", ... } }
#[derive(Debug, Deserialize)]
struct BinanceCombinedMessage {
    stream: String,
    data: BinanceTradeData,
}

#[derive(Debug, Deserialize)]
struct BinanceTradeData {
    #[serde(rename = "p")]
    price: String,
}

/// Polymarket RTDS crypto_prices update.
#[derive(Debug, Deserialize)]
struct RtdsMessage {
    #[serde(default)]
    topic: String,
    #[serde(rename = "type")]
    msg_type: String,
    #[serde(default)]
    payload: Option<PricePayload>,
}

#[derive(Debug, Deserialize)]
struct PricePayload {
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    value: f64,
}

#[derive(Parser, Debug)]
#[command(name = "research_lag")]
#[command(about = "Measure Binance vs Polymarket Oracle lag and price relationship")]
struct Cli {
    /// Data collection duration in minutes
    #[arg(long, default_value = "60")]
    duration_minutes: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let duration = Duration::from_secs(cli.duration_minutes * 60);

    println!("=== Oracle Lag Research ===\n");
    println!("Duration: {} minutes", cli.duration_minutes);
    println!("Output CSV: {}\n", CSV_PATH);

    let (tx, mut rx) = mpsc::channel::<PriceRecord>(32_768);

    // Tick counters per symbol (binance + polymarket). Index by SYMBOLS order.
    let binance_ticks: Vec<AtomicU64> = (0..4).map(|_| AtomicU64::new(0)).collect();
    let polymarket_ticks: Vec<AtomicU64> = (0..4).map(|_| AtomicU64::new(0)).collect();

    let tx_binance = tx.clone();
    let tx_oracle = tx.clone();

    let binance_handle = tokio::spawn(async move {
        run_binance_multiplex(tx_binance).await;
    });

    let oracle_handle = tokio::spawn(async move {
        run_polymarket_oracle(tx_oracle).await;
    });

    let deadline = tokio::time::Instant::now() + duration;

    let mut file = std::fs::File::create(CSV_PATH)?;
    writeln!(file, "local_timestamp_ms,exchange_name,symbol,price")?;

    let mut last_display = std::time::Instant::now();
    let display_interval = Duration::from_millis(500);

    loop {
        let now = tokio::time::Instant::now();
        let remaining = deadline.saturating_duration_since(now);

        tokio::select! {
            biased;

            _ = tokio::time::sleep_until(deadline) => {
                println!("\nTimer ended. Closing streams and running analysis...");
                break;
            }

            Some(record) = rx.recv() => {
                writeln!(
                    file,
                    "{},{},{},{}",
                    record.local_timestamp_ms,
                    record.exchange_name,
                    record.symbol,
                    record.price
                )?;
                file.flush()?;

                if let Some(i) = SYMBOLS.iter().position(|s| *s == record.symbol) {
                    if record.exchange_name == "binance" {
                        binance_ticks[i].fetch_add(1, Ordering::Relaxed);
                    } else {
                        polymarket_ticks[i].fetch_add(1, Ordering::Relaxed);
                    }
                }

                if last_display.elapsed() >= display_interval {
                    last_display = std::time::Instant::now();
                    let secs = duration.as_secs() - remaining.as_secs();
                    let remaining_mins = remaining.as_secs() / 60;
                    let remaining_secs = remaining.as_secs() % 60;
                    print!("\r\x1b[K[{:3}m {:02}s elapsed] Remaining: {:3}m {:02}s | ",
                        secs / 60, secs % 60, remaining_mins, remaining_secs);
                    for (i, sym) in SYMBOLS.iter().enumerate() {
                        let b = binance_ticks[i].load(Ordering::Relaxed);
                        let p = polymarket_ticks[i].load(Ordering::Relaxed);
                        print!("{}: B={} P={}  ", sym.to_uppercase(), b, p);
                    }
                    let _ = std::io::stdout().flush();
                }
            }
        }
    }

    drop(tx);
    binance_handle.abort();
    oracle_handle.abort();

    drop(file);

    println!("\nData collection complete. Running Phase 2: Statistical Analysis...\n");
    run_analysis(CSV_PATH)?;

    Ok(())
}

async fn run_binance_multiplex(tx: mpsc::Sender<PriceRecord>) {
    let url = BINANCE_STREAMS_URL;
    loop {
        match connect_async(url).await {
            Ok((ws_stream, _)) => {
                let (_write, mut read) = ws_stream.split();
                while let Some(msg_result) = read.next().await {
                    let text = match msg_result {
                        Ok(Message::Text(t)) => t,
                        Ok(Message::Binary(b)) => match String::from_utf8(b) {
                            Ok(s) => s,
                            Err(_) => continue,
                        },
                        Ok(Message::Close(_)) => break,
                        Err(_) => break,
                        _ => continue,
                    };

                    let wrapped: BinanceCombinedMessage = match serde_json::from_str(&text) {
                        Ok(w) => w,
                        Err(_) => continue,
                    };
                    let symbol = wrapped.stream.strip_suffix("@trade").unwrap_or(&wrapped.stream).to_string();
                    let price: f64 = match wrapped.data.price.parse() {
                        Ok(p) => p,
                        Err(_) => continue,
                    };
                    let ts = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_millis();
                    let _ = tx
                        .send(PriceRecord {
                            local_timestamp_ms: ts,
                            exchange_name: "binance".to_string(),
                            symbol,
                            price,
                        })
                        .await;
                }
            }
            Err(e) => eprintln!("Binance WS connect error: {}", e),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn run_polymarket_oracle(tx: mpsc::Sender<PriceRecord>) {
    let symbol_set: std::collections::HashSet<String> =
        SYMBOLS.iter().map(|s| (*s).to_string()).collect();

    loop {
        match connect_async(POLYMARKET_RTDS_URL).await {
            Ok((ws_stream, _)) => {
                let (mut write, mut read) = ws_stream.split();

                let subscribe = serde_json::json!({
                    "action": "subscribe",
                    "subscriptions": [{
                        "topic": "crypto_prices",
                        "type": "update"
                    }]
                });
                if write.send(Message::Text(subscribe.to_string())).await.is_err() {
                    continue;
                }

                let mut ping = tokio::time::interval(Duration::from_secs(5));
                ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                loop {
                    tokio::select! {
                        msg_result = read.next() => {
                            let text = match msg_result {
                                Some(Ok(Message::Text(t))) => t,
                                Some(Ok(Message::Binary(b))) => match String::from_utf8(b) {
                                    Ok(s) => s,
                                    Err(_) => continue,
                                },
                                Some(Ok(Message::Close(_))) => break,
                                Some(Err(_)) => break,
                                None => break,
                                _ => continue,
                            };

                            let msg: RtdsMessage = match serde_json::from_str(&text) {
                                Ok(m) => m,
                                Err(_) => continue,
                            };
                            if msg.topic != "crypto_prices" || msg.msg_type != "update" {
                                continue;
                            }
                            let payload = match &msg.payload {
                                Some(p) if symbol_set.contains(&p.symbol) && p.value > 0.0 => p,
                                _ => continue,
                            };
                            let ts = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .unwrap()
                                .as_millis();
                            let _ = tx
                                .send(PriceRecord {
                                    local_timestamp_ms: ts,
                                    exchange_name: "polymarket".to_string(),
                                    symbol: payload.symbol.clone(),
                                    price: payload.value,
                                })
                                .await;
                        }
                        _ = ping.tick() => {
                            let _ = write.send(Message::Text(r#"{"action":"ping"}"#.to_string())).await;
                        }
                    }
                }
            }
            Err(e) => eprintln!("Polymarket Oracle connect error: {}", e),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[derive(serde::Deserialize)]
struct CsvRow {
    local_timestamp_ms: String,
    exchange_name: String,
    symbol: String,
    price: f64,
}

/// Last-known price at or before timestamp (ticks must be sorted by local_timestamp_ms).
fn price_at_time(ticks: &[PriceRecord], t_ms: u128) -> Option<f64> {
    ticks
        .iter()
        .filter(|r| r.local_timestamp_ms <= t_ms)
        .max_by_key(|r| r.local_timestamp_ms)
        .map(|r| r.price)
}

/// Build paired series: for each lead tick at t, (lead_price, lag_price_at_t_plus_offset).
fn paired_series_at_offset(
    lead_ticks: &[PriceRecord],
    lag_ticks: &[PriceRecord],
    offset_ms: u128,
) -> Vec<(f64, f64)> {
    let mut pairs = Vec::new();
    for lead in lead_ticks {
        let t_lag = lead.local_timestamp_ms.saturating_add(offset_ms);
        if let Some(p_lag) = price_at_time(lag_ticks, t_lag) {
            pairs.push((lead.price, p_lag));
        }
    }
    pairs
}

/// Correlation and R² via linreg (OLS); R² computed from residuals in one pass.
/// Returns (r, r_squared) or None if insufficient data or regression fails.
fn correlation_and_r2(pairs: &[(f64, f64)]) -> Option<(f64, f64)> {
    if pairs.len() < 2 {
        return None;
    }
    let (slope, intercept): (f64, f64) = linear_regression_of(pairs).ok()?;
    let n = pairs.len() as f64;
    let mean_y: f64 = pairs.iter().map(|(_, y)| y).sum::<f64>() / n;
    let (ss_res, ss_tot): (f64, f64) = pairs.iter().fold((0.0_f64, 0.0_f64), |(res, tot), (x, y)| {
        let y_hat: f64 = slope * x + intercept;
        let diff_hat = y - y_hat;
        let diff_mean = y - mean_y;
        (
            res + diff_hat * diff_hat,
            tot + diff_mean * diff_mean,
        )
    });
    if ss_tot <= 0.0 || !ss_tot.is_finite() {
        return None;
    }
    let r2 = 1.0 - ss_res / ss_tot;
    let r2 = if r2.is_finite() && r2 >= 0.0 { r2 } else { 0.0 };
    let r = slope.signum() * r2.sqrt();
    Some((r, r2))
}

/// Time-shifted regression offsets (ms) for intra-asset.
const INTRA_OFFSETS_MS: &[u128] = &[0, 250, 500, 1000, 2000];
/// Lags (ms) for cross-asset analysis.
const CROSS_LAGS_MS: &[u128] = &[0, 500, 1000, 2000, 3000];

/// Lead-lag highlight threshold: R² > 0.70 and lag > 500 ms.
const LEAD_LAG_R2_MIN: f64 = 0.70;
const LEAD_LAG_MS_MIN: u128 = 500;

/// High volatility: price move > 0.05% in 5 seconds.
const HIGH_VOL_PCT: f64 = 0.05;
const HIGH_VOL_WINDOW_MS: u128 = 5000;

fn run_analysis(path: &str) -> anyhow::Result<()> {
    let mut rdr = csv::Reader::from_path(path)?;
    let mut rows: Vec<PriceRecord> = Vec::new();
    for result in rdr.deserialize() {
        let record: CsvRow = result?;
        let ts = record.local_timestamp_ms.parse::<u128>().unwrap_or(0);
        rows.push(PriceRecord {
            local_timestamp_ms: ts,
            exchange_name: record.exchange_name,
            symbol: record.symbol,
            price: record.price,
        });
    }

    // Build per-symbol sorted tick lists for all analyses.
    let mut binance_by_symbol: std::collections::HashMap<String, Vec<PriceRecord>> =
        std::collections::HashMap::new();
    let mut polymarket_by_symbol: std::collections::HashMap<String, Vec<PriceRecord>> =
        std::collections::HashMap::new();
    for symbol in SYMBOLS {
        let sym = (*symbol).to_string();
        let mut b: Vec<_> = rows
            .iter()
            .filter(|r| r.symbol == sym && r.exchange_name == "binance")
            .cloned()
            .collect();
        let mut p: Vec<_> = rows
            .iter()
            .filter(|r| r.symbol == sym && r.exchange_name == "polymarket")
            .cloned()
            .collect();
        b.sort_by_key(|r| r.local_timestamp_ms);
        p.sort_by_key(|r| r.local_timestamp_ms);
        binance_by_symbol.insert(sym.clone(), b);
        polymarket_by_symbol.insert(sym.clone(), p);
    }

    // ----- Existing per-symbol summary -----
    for symbol in SYMBOLS {
        let sym = (*symbol).to_string();
        let binance_ticks = binance_by_symbol.get(&sym).map(|v| v.as_slice()).unwrap_or(&[]);
        let polymarket_ticks = polymarket_by_symbol.get(&sym).map(|v| v.as_slice()).unwrap_or(&[]);
        if binance_ticks.is_empty() && polymarket_ticks.is_empty() {
            println!("  {}: no data\n", symbol.to_uppercase());
            continue;
        }

        println!("┌─────────────────────────────────────────────────────────────┐");
        println!("│ {} ({})", symbol.to_uppercase(), symbol);
        println!("│ Binance ticks: {}  |  Polymarket ticks: {}", binance_ticks.len(), polymarket_ticks.len());
        println!("├─────────────────────────────────────────────────────────────┤");

        let (avg_spread_usd, avg_spread_pct, spread_count) =
            compute_average_spread(binance_ticks, polymarket_ticks);
        println!("│ Average spread (at each tick vs other exchange's last price):");
        println!("│   Count: {}  |  Avg $: {:.6}  |  Avg %: {:.4}%", spread_count, avg_spread_usd, avg_spread_pct);
        println!("├─────────────────────────────────────────────────────────────┤");

        let (mean_lag_ms, lag_count) = compute_lead_lag(binance_ticks, polymarket_ticks);
        println!("│ Lead/Lag (Binance → Polymarket match within 0.01%):");
        println!("│   Pairs: {}  |  Mean lag: {:.0} ms", lag_count, mean_lag_ms);
        println!("├─────────────────────────────────────────────────────────────┤");

        let (pct_correct, total_events) = compute_directional_accuracy(binance_ticks, polymarket_ticks);
        println!("│ Directional accuracy (Binance UP > 0.02% → PM UP within 2000 ms):");
        println!("│   Events: {}  |  PM followed UP: {:.2}%", total_events, pct_correct);
        println!("└─────────────────────────────────────────────────────────────┘");
        println!();
    }

    // ----- 1. Time-Shifted Regression (Intra-Asset) & Golden Offset -----
    println!("\n╔═══════════════════════════════════════════════════════════════════╗");
    println!("║  Time-Shifted Regression (Intra-Asset) & Golden Offset           ║");
    println!("╚═══════════════════════════════════════════════════════════════════╝\n");

    let mut golden_offsets: std::collections::HashMap<String, (u128, f64)> = std::collections::HashMap::new();
    for symbol in SYMBOLS {
        let sym = (*symbol).to_string();
        let binance_ticks = binance_by_symbol.get(&sym).map(|v| v.as_slice()).unwrap_or(&[]);
        let polymarket_ticks = polymarket_by_symbol.get(&sym).map(|v| v.as_slice()).unwrap_or(&[]);
        if binance_ticks.is_empty() || polymarket_ticks.is_empty() {
            println!("  {}: insufficient data\n", sym.to_uppercase());
            continue;
        }

        println!("  {} (Binance vs Polymarket):", sym.to_uppercase());
        let mut best_offset = 0u128;
        let mut best_r2 = f64::NEG_INFINITY;
        for &offset_ms in INTRA_OFFSETS_MS {
            let pairs = paired_series_at_offset(binance_ticks, polymarket_ticks, offset_ms);
            let (r2, r) = match correlation_and_r2(&pairs) {
                Some((r, r2)) => (r2, r),
                None => continue,
            };
            println!("    offset {:>5} ms  →  r = {:+.4}  R² = {:.4}  (n = {})", offset_ms, r, r2, pairs.len());
            if r2 > best_r2 {
                best_r2 = r2;
                best_offset = offset_ms;
            }
        }
        golden_offsets.insert(sym.clone(), (best_offset, best_r2));
        println!("    ★ Golden Offset: {} ms (R² = {:.4})\n", best_offset, best_r2);
    }

    // ----- 2. Cross-Asset Lead Analysis -----
    println!("\n╔═══════════════════════════════════════════════════════════════════╗");
    println!("║  Cross-Asset Lead Analysis (Binance X → Polymarket Y at lag)       ║");
    println!("╚═══════════════════════════════════════════════════════════════════╝\n");

    // (Binance BTC → PM ETH, SOL, XRP); (Binance ETH → PM SOL, XRP)
    let cross_pairs: &[(&str, &str)] = &[
        ("btcusdt", "ethusdt"),
        ("btcusdt", "solusdt"),
        ("btcusdt", "xrpusdt"),
        ("ethusdt", "solusdt"),
        ("ethusdt", "xrpusdt"),
    ];
    for (lead_sym, lag_sym) in cross_pairs {
        let lead_ticks = binance_by_symbol.get(*lead_sym).map(|v| v.as_slice()).unwrap_or(&[]);
        let lag_ticks = polymarket_by_symbol.get(*lag_sym).map(|v| v.as_slice()).unwrap_or(&[]);
        if lead_ticks.is_empty() || lag_ticks.is_empty() {
            continue;
        }
        println!("  Binance {} → Polymarket {}:", lead_sym.to_uppercase(), lag_sym.to_uppercase());
        for &lag_ms in CROSS_LAGS_MS {
            let pairs = paired_series_at_offset(lead_ticks, lag_ticks, lag_ms);
            if let Some((r, r2)) = correlation_and_r2(&pairs) {
                println!("    lag {:>4} ms  →  r = {:+.4}  R² = {:.4}  (n = {})", lag_ms, r, r2, pairs.len());
            }
        }
        println!();
    }

    // ----- 3. Result Matrix & Lead-Lag Highlights -----
    println!("\n╔═══════════════════════════════════════════════════════════════════╗");
    println!("║  R² Correlation Matrix (max R² over lags 0–3000 ms)                ║");
    println!("╚═══════════════════════════════════════════════════════════════════╝\n");

    let symbols_vec: Vec<String> = SYMBOLS.iter().map(|s| (*s).to_string()).collect();
    print!("              ");
    for pm in &symbols_vec {
        print!("  {:>10}", pm.to_uppercase());
    }
    println!();
    println!("  ------------{}", "------------".repeat(SYMBOLS.len()));

    let mut lead_lag_highlights: Vec<(String, String, u128, f64)> = Vec::new();
    for binance_sym in &symbols_vec {
        print!("  Binance {:4} ", binance_sym.to_uppercase());
        let lead_ticks = binance_by_symbol.get(binance_sym).map(|v| v.as_slice()).unwrap_or(&[]);
        for pm_sym in &symbols_vec {
            let lag_ticks = polymarket_by_symbol.get(pm_sym).map(|v| v.as_slice()).unwrap_or(&[]);
            let mut best_r2 = f64::NEG_INFINITY;
            let mut best_lag = 0u128;
            for &lag_ms in CROSS_LAGS_MS {
                let pairs = paired_series_at_offset(lead_ticks, lag_ticks, lag_ms);
                if let Some((_, r2)) = correlation_and_r2(&pairs) {
                    if r2 > best_r2 {
                        best_r2 = r2;
                        best_lag = lag_ms;
                    }
                }
            }
            if best_r2 > LEAD_LAG_R2_MIN && best_lag > LEAD_LAG_MS_MIN {
                lead_lag_highlights.push((binance_sym.clone(), pm_sym.clone(), best_lag, best_r2));
            }
            let label = if best_r2.is_finite() {
                format!("{:.3}", best_r2)
            } else {
                "-".to_string()
            };
            print!("  {:>10}", label);
        }
        println!();
    }

    println!("\n  Lead-Lag pairs (R² > {:.2} and lag > {} ms):", LEAD_LAG_R2_MIN, LEAD_LAG_MS_MIN);
    if lead_lag_highlights.is_empty() {
        println!("    (none)");
    } else {
        for (b, p, lag, r2) in &lead_lag_highlights {
            println!("    Binance {} → Polymarket {}  @ {} ms   R² = {:.4}", b.to_uppercase(), p.to_uppercase(), lag, r2);
        }
    }

    // ----- 4. Volatility Thresholding -----
    println!("\n╔═══════════════════════════════════════════════════════════════════╗");
    println!("║  Volatility Thresholding (R² during High vs Normal volatility)     ║");
    println!("║  High vol = price move > {:.2}% in {} s                            ║", HIGH_VOL_PCT, HIGH_VOL_WINDOW_MS / 1000);
    println!("╚═══════════════════════════════════════════════════════════════════╝\n");

    for symbol in SYMBOLS {
        let sym = (*symbol).to_string();
        let binance_ticks = binance_by_symbol.get(&sym).map(|v| v.as_slice()).unwrap_or(&[]);
        let polymarket_ticks = polymarket_by_symbol.get(&sym).map(|v| v.as_slice()).unwrap_or(&[]);
        if binance_ticks.is_empty() || polymarket_ticks.is_empty() {
            continue;
        }
        let golden = golden_offsets.get(&sym).map(|(o, _)| *o).unwrap_or(0);

        // Tag each Binance tick: is it during high vol? (price moved > 0.05% in last 5s)
        let mut high_vol_binance: Vec<PriceRecord> = Vec::new();
        let mut normal_binance: Vec<PriceRecord> = Vec::new();
        for b in binance_ticks.iter() {
            let t = b.local_timestamp_ms;
            let t_old = t.saturating_sub(HIGH_VOL_WINDOW_MS);
            let p_now = b.price;
            let p_old = price_at_time(binance_ticks, t_old);
            let is_high_vol = match p_old {
                Some(po) if po > 0.0 => (100.0 * (p_now - po).abs() / po) > HIGH_VOL_PCT,
                _ => false,
            };
            if is_high_vol {
                high_vol_binance.push(b.clone());
            } else {
                normal_binance.push(b.clone());
            }
        }

        let pairs_high = paired_series_at_offset(&high_vol_binance, polymarket_ticks, golden);
        let pairs_normal = paired_series_at_offset(&normal_binance, polymarket_ticks, golden);
        let (r2_high, r2_normal) = (
            correlation_and_r2(&pairs_high).map(|(_, r2)| r2),
            correlation_and_r2(&pairs_normal).map(|(_, r2)| r2),
        );
        println!(
            "  {}  High-vol pairs: {:>6}  R² = {}   |   Normal pairs: {:>6}  R² = {}   |   Stronger in {}",
            sym.to_uppercase(),
            pairs_high.len(),
            r2_high.map(|v| format!("{:.4}", v)).unwrap_or_else(|| "-".to_string()),
            pairs_normal.len(),
            r2_normal.map(|v| format!("{:.4}", v)).unwrap_or_else(|| "-".to_string()),
            match (r2_high, r2_normal) {
                (Some(h), Some(n)) if h > n => "HIGH VOL",
                (Some(_), Some(_)) => "normal",
                _ => "N/A",
            }
        );
    }

    println!();
    Ok(())
}

fn compute_average_spread(
    binance: &[PriceRecord],
    polymarket: &[PriceRecord],
) -> (f64, f64, usize) {
    let mut sum_abs = 0.0;
    let mut sum_pct = 0.0;
    let mut count = 0usize;

    for b in binance {
        if let Some(p) = polymarket.iter().filter(|p| p.local_timestamp_ms <= b.local_timestamp_ms).max_by_key(|p| p.local_timestamp_ms) {
            let diff = (b.price - p.price).abs();
            let pct = if p.price > 0.0 { 100.0 * diff / p.price } else { 0.0 };
            sum_abs += diff;
            sum_pct += pct;
            count += 1;
        }
    }
    for p in polymarket {
        if let Some(b) = binance.iter().filter(|b| b.local_timestamp_ms <= p.local_timestamp_ms).max_by_key(|b| b.local_timestamp_ms) {
            let diff = (p.price - b.price).abs();
            let pct = if b.price > 0.0 { 100.0 * diff / b.price } else { 0.0 };
            sum_abs += diff;
            sum_pct += pct;
            count += 1;
        }
    }
    if count == 0 {
        return (0.0, 0.0, 0);
    }
    (
        sum_abs / count as f64,
        sum_pct / count as f64,
        count,
    )
}

fn compute_lead_lag(binance: &[PriceRecord], polymarket: &[PriceRecord]) -> (f64, usize) {
    let mut lags: Vec<i64> = Vec::new();
    for b in binance {
        let target = b.price;
        let tol = 0.0001; // 0.01%
        if let Some(p) = polymarket
            .iter()
            .filter(|p| p.local_timestamp_ms >= b.local_timestamp_ms)
            .find(|p| (p.price - target).abs() / target <= tol)
        {
            let lag = p.local_timestamp_ms as i64 - b.local_timestamp_ms as i64;
            if lag >= 0 {
                lags.push(lag);
            }
        }
    }
    if lags.is_empty() {
        return (0.0, 0);
    }
    let mean = lags.iter().sum::<i64>() as f64 / lags.len() as f64;
    (mean, lags.len())
}

fn compute_directional_accuracy(binance: &[PriceRecord], polymarket: &[PriceRecord]) -> (f64, usize) {
    const THRESHOLD_PCT: f64 = 0.02;
    const WINDOW_MS: u128 = 2000;

    let mut correct = 0usize;
    let mut total = 0usize;

    let binance_sorted: Vec<_> = {
        let mut v = binance.to_vec();
        v.sort_by_key(|r| r.local_timestamp_ms);
        v
    };

    for i in 1..binance_sorted.len() {
        let prev = binance_sorted[i - 1].price;
        let curr = binance_sorted[i].price;
        let pct_change = if prev > 0.0 { 100.0 * (curr - prev) / prev } else { 0.0 };
        if pct_change <= THRESHOLD_PCT {
            continue;
        }
        total += 1;
        let t = binance_sorted[i].local_timestamp_ms;
        let pm_at_t: Option<f64> = polymarket
            .iter()
            .filter(|p| p.local_timestamp_ms <= t)
            .max_by_key(|p| p.local_timestamp_ms)
            .map(|p| p.price);
        let Some(price_at_t) = pm_at_t else { continue };
        let pm_later: Option<f64> = polymarket
            .iter()
            .filter(|p| p.local_timestamp_ms > t && p.local_timestamp_ms <= t + WINDOW_MS)
            .map(|p| p.price)
            .max_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        if let Some(max_pm) = pm_later {
            if max_pm > price_at_t {
                correct += 1;
            }
        }
    }

    let pct = if total == 0 {
        0.0
    } else {
        100.0 * correct as f64 / total as f64
    };
    (pct, total)
}
