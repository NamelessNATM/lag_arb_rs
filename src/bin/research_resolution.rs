//! Resolution research: Binance spot, Polymarket CLOB books, RTDS oracle, opening-window strike.
//!
//! Writes `resolution_research.csv` for the last 3 minutes of each window. Rows are buffered in
//! memory until a market switch or shutdown; then `resolved_correctly` is computed once and all
//! buffered rows are appended in a single forward pass.

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use chrono::Utc;
use clap::{Parser, ValueEnum};
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::{broadcast, watch};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use lag_arb_rs::oracle::OracleClient;
use lag_arb_rs::polymarket::{
    GammaClient, MarketDuration, MarketInfo, MarketManager, OrderbookSnapshot,
};

const CSV_PATH: &str = "resolution_research.csv";

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
enum CliMarketDuration {
    #[value(name = "5m")]
    FiveM,
    #[value(name = "15m")]
    FifteenM,
}

impl From<CliMarketDuration> for MarketDuration {
    fn from(v: CliMarketDuration) -> Self {
        match v {
            CliMarketDuration::FiveM => MarketDuration::FiveMin,
            CliMarketDuration::FifteenM => MarketDuration::FifteenMin,
        }
    }
}

#[derive(Parser, Debug)]
#[command(name = "research_resolution")]
#[command(about = "Log resolution-window order book vs Binance/oracle/strike")]
struct Cli {
    /// Underlying coin (BTC, ETH, SOL, XRP)
    #[arg(long, default_value = "BTC")]
    coin: String,

    /// Polymarket intraday cadence
    #[arg(long, value_enum, default_value = "5m")]
    market_duration: CliMarketDuration,
}

#[derive(Debug, Deserialize)]
struct BinanceTradeMessage {
    #[serde(rename = "p")]
    price: String,
}

fn binance_stream_symbol(coin: &str) -> String {
    match coin.to_uppercase().as_str() {
        "BTC" => "btcusdt".to_string(),
        "ETH" => "ethusdt".to_string(),
        "SOL" => "solusdt".to_string(),
        "XRP" => "xrpusdt".to_string(),
        other => format!("{}usdt", other.to_lowercase()),
    }
}

/// Stream every Binance trade price into `tx` (watch channel).
async fn binance_price_feed(coin: &str, tx: watch::Sender<f64>) {
    let sym = binance_stream_symbol(coin);
    let url = format!("wss://stream.binance.com:9443/ws/{}@trade", sym);
    let mut backoff: u64 = 1;
    loop {
        match connect_async(&url).await {
            Ok((ws, _)) => {
                backoff = 1;
                let (_write, mut read) = ws.split();
                while let Some(msg) = read.next().await {
                    match msg {
                        Ok(Message::Text(text)) => {
                            if let Ok(msg) = serde_json::from_str::<BinanceTradeMessage>(&text) {
                                if let Ok(p) = msg.price.parse::<f64>() {
                                    if p > 0.0 {
                                        let _ = tx.send(p);
                                    }
                                }
                            }
                        }
                        Ok(Message::Binary(bin)) => {
                            if let Ok(text) = String::from_utf8(bin) {
                                if let Ok(msg) = serde_json::from_str::<BinanceTradeMessage>(&text) {
                                    if let Ok(p) = msg.price.parse::<f64>() {
                                        if p > 0.0 {
                                            let _ = tx.send(p);
                                        }
                                    }
                                }
                            }
                        }
                        Ok(Message::Close(_)) | Err(_) => break,
                        _ => {}
                    }
                }
            }
            Err(e) => eprintln!("Binance connect failed ({url}): {e}"),
        }
        eprintln!("Binance reconnecting in {backoff}s...");
        tokio::time::sleep(Duration::from_secs(backoff)).await;
        backoff = (backoff * 2).min(60);
    }
}

fn now_millis_u128() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0))
        .as_millis()
}

fn time_remaining_ms(market: &MarketInfo) -> i64 {
    let Some(end_ts) = market.end_timestamp() else {
        return -1;
    };
    let now_ts = Utc::now().timestamp();
    let remaining = end_ts - now_ts;
    if remaining <= 0 {
        0
    } else {
        remaining * 1000
    }
}

fn best_bid(snapshot: &OrderbookSnapshot) -> f64 {
    snapshot.bids.first().map(|b| b.price).unwrap_or(0.0)
}

fn best_ask(snapshot: &OrderbookSnapshot) -> f64 {
    snapshot.asks.first().map(|a| a.price).unwrap_or(1.0)
}

fn ask_liquidity_top(snapshot: &OrderbookSnapshot) -> f64 {
    snapshot.asks.first().map(|a| a.size).unwrap_or(0.0)
}

/// `resolved_correctly`: at resolution, YES wins iff `final_binance >= strike`; the market was
/// "right" if the last observed mid on the winning side was above 0.5 (same as comparing that
/// side to the stored per-row `fair_value_yes` recomputed from final vs strike, not the stale
/// snapshot-time `fair_value_yes` in each `CsvRow`).
fn compute_resolved_correctly(
    final_binance: f64,
    strike: f64,
    last_yes_mid: f64,
    last_no_mid: f64,
) -> bool {
    let yes_won = final_binance >= strike;
    if yes_won {
        last_yes_mid > 0.5
    } else {
        last_no_mid > 0.5
    }
}

/// One CSV data row for the active market; `resolved_correctly` is filled when the market is flushed.
#[derive(Debug, Clone)]
struct CsvRow {
    timestamp_ms: u128,
    market_slug: String,
    time_remaining_ms: i64,
    strike_price: f64,
    binance_price: f64,
    oracle_price: f64,
    oracle_gap: f64,
    binance_vs_strike: f64,
    yes_mid: f64,
    no_mid: f64,
    yes_ask: f64,
    no_ask: f64,
    yes_bid: f64,
    no_bid: f64,
    spread_yes: f64,
    spread_no: f64,
    yes_ask_liquidity: f64,
    no_ask_liquidity: f64,
    fair_value_yes: f64,
    dislocation: f64,
}

struct CsvState {
    file: std::fs::File,
    pending_rows: Vec<CsvRow>,
}

impl CsvState {
    fn open_append() -> Result<Self> {
        let path = CSV_PATH;
        let exists = std::path::Path::new(path).exists();
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if !exists {
            writeln!(
                file,
                "timestamp_ms,market_slug,time_remaining_ms,strike_price,binance_price,oracle_price,oracle_gap,binance_vs_strike,yes_mid,no_mid,yes_ask,no_ask,yes_bid,no_bid,spread_yes,spread_no,yes_ask_liquidity,no_ask_liquidity,fair_value_yes,dislocation,resolved_correctly"
            )?;
            file.flush()?;
        }
        Ok(Self {
            file,
            pending_rows: Vec::new(),
        })
    }

    fn buffer_row(&mut self, row: CsvRow) {
        self.pending_rows.push(row);
    }

    fn write_resolved_row(&mut self, row: &CsvRow, resolved_correctly: bool) -> Result<()> {
        writeln!(
            self.file,
            "{},{},{},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{}",
            row.timestamp_ms,
            row.market_slug,
            row.time_remaining_ms,
            row.strike_price,
            row.binance_price,
            row.oracle_price,
            row.oracle_gap,
            row.binance_vs_strike,
            row.yes_mid,
            row.no_mid,
            row.yes_ask,
            row.no_ask,
            row.yes_bid,
            row.no_bid,
            row.spread_yes,
            row.spread_no,
            row.yes_ask_liquidity,
            row.no_ask_liquidity,
            row.fair_value_yes,
            row.dislocation,
            resolved_correctly,
        )?;
        Ok(())
    }

    /// If resolution inputs are valid, writes all pending rows with the same `resolved_correctly`
    /// and clears the buffer. Otherwise drops pending rows without writing (same policy as the
    /// prior patch path when inputs were invalid).
    fn flush_pending_rows(
        &mut self,
        final_binance: f64,
        strike: f64,
        last_yes_mid: f64,
        last_no_mid: f64,
    ) -> Result<Option<(bool, usize)>> {
        let n = self.pending_rows.len();
        if n == 0 {
            return Ok(None);
        }
        if final_binance > 0.0 && strike.is_finite() {
            let yes_won = final_binance >= strike;
            let rc = compute_resolved_correctly(final_binance, strike, last_yes_mid, last_no_mid);
            eprintln!(
                "flush_pending_rows: final_binance={final_binance:.8} strike={strike:.8} \
                 yes_won(final_binance>=strike)={yes_won} last_yes_mid={last_yes_mid:.8} \
                 last_no_mid={last_no_mid:.8} resolved_correctly={rc}"
            );
            let rows = std::mem::take(&mut self.pending_rows);
            for row in &rows {
                self.write_resolved_row(row, rc)?;
            }
            self.file.flush()?;
            return Ok(Some((rc, n)));
        }
        self.pending_rows.clear();
        Ok(None)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let coin = cli.coin.to_uppercase();
    match coin.as_str() {
        "BTC" | "ETH" | "SOL" | "XRP" => {}
        _ => return Err(anyhow!("Unsupported --coin {coin}. Use BTC, ETH, SOL, or XRP.")),
    }

    let market_duration: MarketDuration = cli.market_duration.into();

    println!("=== Resolution research ===");
    println!("CSV: {CSV_PATH}");
    println!("Coin: {coin}");
    println!("Market duration: {:?}\n", cli.market_duration);

    let (binance_tx, binance_rx) = watch::channel(0.0f64);
    let coin_bin = coin.clone();
    tokio::spawn(async move {
        binance_price_feed(&coin_bin, binance_tx).await;
    });

    let (oracle_client, mut oracle_rx) = OracleClient::new(&coin);
    tokio::spawn(async move {
        oracle_client.run().await;
    });

    let gamma = GammaClient::new_default()?;
    let mut manager = MarketManager::new(
        coin.clone(),
        gamma,
        market_duration,
        15,
        true,
    );
    let mut book_rx = manager.subscribe_books();
    let mut market_change_rx = manager.subscribe_market_changes();
    manager.start().await?;

    let manager = Arc::new(manager);

    let mut csv = CsvState::open_append()?;

    let mut books: std::collections::HashMap<String, OrderbookSnapshot> =
        std::collections::HashMap::new();

    let mut summary_tick = tokio::time::interval(Duration::from_secs(30));

    let mut rows_collected: u64 = 0;
    let mut last_dislocation: Option<f64> = None;
    let mut last_oracle_price: f64 = 0.0;
    #[allow(unused_assignments)]
    let mut last_oracle_gap: Option<f64> = None;
    let mut last_binance_price: f64 = 0.0;
    let mut last_time_remaining_ms: Option<i64> = None;
    let mut last_yes_mid_obs: f64 = 0.0;
    let mut last_no_mid_obs: f64 = 0.0;
    // First oracle price while time_remaining_ms is in 280_000..=300_000; reset on market_change.
    let mut strike_price: Option<f64> = None;
    // Strike used when flushing pending CSV rows for the active market.
    let mut last_row_strike: Option<f64> = None;

    summary_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    summary_tick.tick().await;

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                let final_binance = *binance_rx.borrow();
                let strike = last_row_strike.unwrap_or(f64::NAN);
                match csv.flush_pending_rows(
                    final_binance,
                    strike,
                    last_yes_mid_obs,
                    last_no_mid_obs,
                )? {
                    Some((rc, n)) => {
                        eprintln!("Ctrl+C: wrote resolved_correctly={rc} (rows={n})");
                    }
                    None => {}
                }
                println!("Total rows collected: {rows_collected}");
                return Ok(());
            }

            _ = summary_tick.tick() => {
                let tr = last_time_remaining_ms.map(|v| format!("{v} ms")).unwrap_or_else(|| "N/A".to_string());
                let dis = last_dislocation.map(|v| format!("{v:.6}")).unwrap_or_else(|| "N/A".to_string());
                let bp = if last_binance_price > 0.0 {
                    format!("{:.4}", last_binance_price)
                } else {
                    "N/A".to_string()
                };
                let op = if last_oracle_price > 0.0 {
                    format!("{:.4}", last_oracle_price)
                } else {
                    "N/A".to_string()
                };
                println!(
                    "[summary] time_remaining_ms={tr} | dislocation={dis} | binance_price={bp} | oracle_price={op} | rows={rows_collected}"
                );
            }

            op = oracle_rx.recv() => {
                match op {
                    Ok(p) if p > 0.0 => {
                        last_oracle_price = p;
                        if strike_price.is_none() {
                            if let Some(m) = manager.current_market().await {
                                let tr = time_remaining_ms(&m);
                                if (280_000..=300_000).contains(&tr) {
                                    strike_price = Some(p);
                                }
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }

            mc = market_change_rx.recv() => {
                let (old_slug, _new_slug) = match mc {
                    Ok(v) => v,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                };
                let final_binance = *binance_rx.borrow();
                let strike = last_row_strike.unwrap_or(f64::NAN);
                match csv.flush_pending_rows(
                    final_binance,
                    strike,
                    last_yes_mid_obs,
                    last_no_mid_obs,
                ) {
                    Ok(Some((rc, n))) => {
                        eprintln!(
                            "Market change {old_slug}: wrote resolved_correctly={rc} (rows={n})"
                        );
                    }
                    Ok(None) => {}
                    Err(e) => eprintln!(
                        "Failed to flush CSV for market change {old_slug}: {e}"
                    ),
                }
                books.clear();
                strike_price = None;
                last_row_strike = None;
                last_yes_mid_obs = 0.0;
                last_no_mid_obs = 0.0;
            }

            snap = book_rx.recv() => {
                let snap = match snap {
                    Ok(v) => v,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                };

                let market = match manager.current_market().await {
                    Some(m) => m,
                    None => continue,
                };

                books.insert(snap.asset_id.clone(), snap);
                let Some(up_id) = market.up_token().map(|s| s.to_string()) else { continue };
                let Some(dn_id) = market.down_token().map(|s| s.to_string()) else { continue };
                let Some(yes_book) = books.get(&up_id) else { continue };
                let Some(no_book) = books.get(&dn_id) else { continue };

                let tr_ms = time_remaining_ms(&market);
                last_time_remaining_ms = Some(tr_ms);

                let binance_price = *binance_rx.borrow();
                let oracle_price = last_oracle_price;
                last_binance_price = binance_price;
                last_oracle_gap = if binance_price > 0.0 && oracle_price > 0.0 {
                    Some(binance_price - oracle_price)
                } else {
                    None
                };

                if tr_ms > 180_000 || tr_ms < 0 {
                    continue;
                }

                if binance_price <= 0.0 || oracle_price <= 0.0 {
                    continue;
                }

                let Some(strike) = strike_price else {
                    continue;
                };

                let yes_bid = best_bid(yes_book);
                let yes_ask = best_ask(yes_book);
                let no_bid = best_bid(no_book);
                let no_ask = best_ask(no_book);

                let yes_mid = yes_book.mid_price();
                let no_mid = no_book.mid_price();
                last_yes_mid_obs = yes_mid;
                last_no_mid_obs = no_mid;

                let spread_yes = yes_ask - yes_bid;
                let spread_no = no_ask - no_bid;
                let yes_ask_liquidity = ask_liquidity_top(yes_book);
                let no_ask_liquidity = ask_liquidity_top(no_book);

                let fair_value_yes = if binance_price >= strike { 1.0 } else { 0.0 };
                let dislocation = fair_value_yes - yes_mid;
                let oracle_gap = last_oracle_gap.unwrap_or_else(|| binance_price - oracle_price);
                let binance_vs_strike = binance_price - strike;

                last_dislocation = Some(dislocation);

                let ts = now_millis_u128();
                csv.buffer_row(CsvRow {
                    timestamp_ms: ts,
                    market_slug: market.slug.clone(),
                    time_remaining_ms: tr_ms,
                    strike_price: strike,
                    binance_price,
                    oracle_price,
                    oracle_gap,
                    binance_vs_strike,
                    yes_mid,
                    no_mid,
                    yes_ask,
                    no_ask,
                    yes_bid,
                    no_bid,
                    spread_yes,
                    spread_no,
                    yes_ask_liquidity,
                    no_ask_liquidity,
                    fair_value_yes,
                    dislocation,
                });
                last_row_strike = Some(strike);
                rows_collected += 1;
            }
        }
    }

    // Final flush for the last active market (no market_change at shutdown).
    let final_binance = *binance_rx.borrow();
    let strike = last_row_strike.unwrap_or(f64::NAN);
    if let Some((rc, n)) =
        csv.flush_pending_rows(final_binance, strike, last_yes_mid_obs, last_no_mid_obs)?
    {
        eprintln!("Shutdown: wrote resolved_correctly={rc} (rows={n})");
    }

    println!("Done. Rows written this session: {rows_collected}");
    Ok(())
}
