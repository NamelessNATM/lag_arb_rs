//! BTC 5m Polymarket limit-order latency harness (live CLOB).
//!
//! Requires `POLY_PRIVATE_KEY`, `POLY_SAFE_ADDRESS`, optional `POLY_CLOB_HOST` / `POLY_CHAIN_ID`.

// Use the shared live CLOB implementation from the library crate.

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use clap::Parser;
use serde::Serialize;
use tokio::sync::Mutex;

use lag_arb_rs::config::Config;
use lag_arb_rs::polymarket::{GammaClient, MarketDuration, MarketManager};

use lag_arb_rs::polymarket::live_clob::{spawn_user_fill_listener, LiveClob};

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

#[derive(Parser, Debug)]
#[command(name = "latency_test")]
#[command(about = "Measure limit-buy fill latency on BTC 5m Polymarket markets")]
struct Cli {
    #[arg(long, default_value = "BTC")]
    coin: String,

    #[arg(long, default_value = "20")]
    markets: u32,

    #[arg(
        long,
        default_value = "5000,3000,2000,1000,500,250,100",
        value_delimiter = ','
    )]
    offsets_ms: Vec<u64>,

    #[arg(long, default_value = "latency_test_results.csv")]
    results_csv: String,

    #[arg(long, default_value_t = 15)]
    gamma_poll_secs: u64,
}

#[derive(Serialize)]
struct LatencyRow {
    submit_time_ms: u128,
    time_remaining_at_submit_ms: i64,
    fill_received: bool,
    fill_latency_ms: String,
    market_slug: String,
    offset_ms: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let cli = Cli::parse();
    let coin = cli.coin.to_uppercase();
    if coin != "BTC" {
        anyhow::bail!("latency_test is built for BTC 5m markets; got {coin}");
    }

    let cfg = Config::from_env().map_err(|e| anyhow!("{e}"))?;

    let mut offsets: Vec<u64> = cli.offsets_ms.clone();
    offsets.sort_by(|a, b| b.cmp(a));

    let gamma = GammaClient::new_default().context("GammaClient")?;
    let mut manager = MarketManager::new(
        coin.clone(),
        gamma,
        MarketDuration::FiveMin,
        cli.gamma_poll_secs,
        true,
        true,
    );
    let mut book_rx = manager.subscribe_books();
    let mut market_change_rx = manager.subscribe_market_changes();
    manager.start().await?;

    let manager = Arc::new(manager);

    tokio::time::timeout(Duration::from_secs(30), book_rx.recv())
        .await
        .map_err(|_| anyhow!("timed out waiting for first orderbook"))?
        .map_err(|_| anyhow!("orderbook channel closed"))?;

    let clob = Arc::new(
        LiveClob::new(
            &cfg.private_key,
            &cfg.safe_address,
            &cfg.clob_host,
            cfg.chain_id,
            cfg.signature_type,
        )
        .await?,
    );
    let _heartbeat = clob.spawn_heartbeat();

    let (cond_tx, cond_rx) = tokio::sync::watch::channel(None::<String>);
    let pending: Arc<Mutex<HashMap<String, tokio::sync::oneshot::Sender<u128>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let _user_listener = spawn_user_fill_listener(clob.api_creds(), cond_rx, Arc::clone(&pending));

    let path = Path::new(&cli.results_csv);
    let write_header = path.metadata().map(|m| m.len() == 0).unwrap_or(true);
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("open {}", cli.results_csv))?;
    let mut csv = csv::Writer::from_writer(file);
    if write_header {
        csv.write_record([
            "submit_time_ms",
            "time_remaining_at_submit_ms",
            "fill_received",
            "fill_latency_ms",
            "market_slug",
            "offset_ms",
        ])?;
    }

    for market_i in 0..cli.markets {
        if market_i > 0 {
            let _ = market_change_rx
                .recv()
                .await
                .context("market change channel closed")?;
        }

        let market = manager
            .current_market()
            .await
            .context("no current market")?;

        let end_ts = market.end_timestamp().context("market end time")?;
        let window_end_ms = end_ts as u128 * 1000;

        if let Some(ref cid) = market.condition_id {
            let _ = cond_tx.send(Some(cid.clone()));
        } else {
            eprintln!(
                "latency_test: warning: no conditionId for slug {}; user WS may not filter",
                market.slug
            );
        }

        let mut orders_this_market: Vec<String> = Vec::new();

        for &offset_ms in &offsets {
            let target_ms = window_end_ms.saturating_sub(offset_ms as u128);
            let n = now_ms();
            if target_ms <= n {
                let row = LatencyRow {
                    submit_time_ms: n,
                    time_remaining_at_submit_ms: (window_end_ms.saturating_sub(n)) as i64,
                    fill_received: false,
                    fill_latency_ms: String::new(),
                    market_slug: market.slug.clone(),
                    offset_ms,
                };
                csv.serialize(&row)?;
                csv.flush()?;
                continue;
            }

            let sleep_ms = target_ms - n;
            tokio::time::sleep(Duration::from_millis(sleep_ms as u64)).await;

            let token = market
                .up_token()
                .context("missing YES/Up token for market")?;

            let (fill_tx, fill_rx) = tokio::sync::oneshot::channel::<u128>();
            let submit_ms = now_ms();
            let time_remaining = (window_end_ms.saturating_sub(submit_ms)) as i64;

            let order_id = match clob
                .post_limit_buy(token, 0.50, 2.0)
                .await
            {
                Ok(id) => id,
                Err(e) => {
                    eprintln!(
                        "latency_test: post_limit_buy failed (offset {}): {}",
                        offset_ms, e
                    );
                    let row = LatencyRow {
                        submit_time_ms: submit_ms,
                        time_remaining_at_submit_ms: time_remaining,
                        fill_received: false,
                        fill_latency_ms: String::new(),
                        market_slug: market.slug.clone(),
                        offset_ms,
                    };
                    csv.serialize(&row)?;
                    csv.flush()?;
                    continue;
                }
            };

            {
                let mut g = pending.lock().await;
                g.insert(order_id.clone(), fill_tx);
            }
            orders_this_market.push(order_id.clone());

            let ms_until_end = (window_end_ms.saturating_sub(submit_ms)) as u64;
            let fill_result =
                tokio::time::timeout(Duration::from_millis(ms_until_end.max(1)), fill_rx).await;

            let (fill_received, fill_lat_str) = match fill_result {
                Ok(Ok(fill_at_ms)) => {
                    let lat = fill_at_ms.saturating_sub(submit_ms);
                    (true, lat.to_string())
                }
                _ => {
                    pending.lock().await.remove(&order_id);
                    (false, String::new())
                }
            };

            let row = LatencyRow {
                submit_time_ms: submit_ms,
                time_remaining_at_submit_ms: time_remaining,
                fill_received,
                fill_latency_ms: fill_lat_str,
                market_slug: market.slug.clone(),
                offset_ms,
            };
            csv.serialize(&row)?;
            csv.flush()?;
        }

        let wait_end = window_end_ms.saturating_sub(now_ms());
        if wait_end > 0 {
            tokio::time::sleep(Duration::from_millis(wait_end.min(60_000) as u64)).await;
        }
        while now_ms() < window_end_ms {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        for oid in &orders_this_market {
            if let Err(e) = clob.cancel_order(oid).await {
                eprintln!("latency_test: cancel {} failed: {}", oid, e);
            }
        }
    }

    println!(
        "latency_test: completed {} markets; wrote {}",
        cli.markets, cli.results_csv
    );
    Ok(())
}
