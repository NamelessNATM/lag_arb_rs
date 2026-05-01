//! Live "plumbing test" for Polymarket CLOB auth, signing, and routing.
//!
//! Run:
//! - `cargo run --bin plumbing_test`
//!
//! Requires environment (same as other live tooling):
//! - `POLY_PRIVATE_KEY`
//! - `POLY_SAFE_ADDRESS`
//! - optional `POLY_CLOB_HOST` (default https://clob.polymarket.com)
//! - optional `POLY_CHAIN_ID` (default 137)
//! - optional `POLY_SIGNATURE_TYPE` (default 2; set 1 for POLY_PROXY)
//! - optional `POLY_BUILDER_CODE` (bytes32 hex) for attribution

use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use lag_arb_rs::config::Config;
use lag_arb_rs::feeds::binance_spot::{BinanceSpotDriftFeed, SpotPriceSnapshot};
use lag_arb_rs::polymarket::{best_ask, GammaClient, MarketDuration, MarketManager, OrderbookSnapshot};

use lag_arb_rs::polymarket::LiveClob;

const COIN: &str = "BTC";
const SAFE_PRICE: f64 = 0.01;
const SAFE_SIZE_SHARES: f64 = 500.0;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    // Match main bot startup: pick rustls crypto provider before first TLS use.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let cfg = Config::from_env().map_err(|e| anyhow!("{e}"))?;

    println!("plumbing_test: starting Binance drift feed ({COIN} 5m open + trade last)...");
    let trade_rx = lag_arb_rs::bootstrap::spawn_binance(COIN);
    let (drift_feed, mut drift_rx) = BinanceSpotDriftFeed::new();
    drift_feed.start(COIN, trade_rx);

    println!("plumbing_test: connecting Gamma + MarketManager (5m)...");
    let gamma = GammaClient::new_default().context("GammaClient")?;
    let mut manager = MarketManager::new(
        COIN.to_string(),
        gamma,
        MarketDuration::FiveMin,
        15,
        true,
        false,
    );
    let mut book_rx = manager.subscribe_books();
    manager.start().await.context("MarketManager::start")?;

    // Wait for initial market + at least one orderbook snapshot.
    let first_book: Arc<OrderbookSnapshot> = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        book_rx.recv(),
    )
    .await
    .map_err(|_| anyhow!("timed out waiting for Polymarket orderbook snapshot"))?
    .map_err(|_| anyhow!("orderbook channel closed"))?;

    // Print a few drift snapshots quickly so we can sanity check kline rollover + trade freshness.
    for _ in 0..3 {
        if let Ok(SpotPriceSnapshot { candle_open_price, last_price, drift_bps, kline_start_ms, .. }) =
            tokio::time::timeout(std::time::Duration::from_secs(5), drift_rx.recv()).await?
        {
            println!(
                "plumbing_test: drift kline_start_ms={} open=${:.2} last=${:.2} drift_bps={:.3}",
                kline_start_ms, candle_open_price, last_price, drift_bps
            );
        }
    }

    let market = manager.current_market().await.context("no current market")?;
    println!(
        "plumbing_test: market slug={} conditionId={}",
        market.slug,
        market.condition_id.clone().unwrap_or_else(|| "<none>".to_string())
    );

    let yes_token_id = market
        .up_token()
        .map(|s| s.to_string())
        .context("missing YES (up) token id in market")?;

    println!("plumbing_test: yes_token_id={yes_token_id}");

    // Best-ask diagnostic (may be for up or down depending on which token the first snapshot was for).
    if let Some(ask) = best_ask(&first_book) {
        println!(
            "plumbing_test: first_book asset_id={} best_ask={:.4}",
            first_book.asset_id, ask
        );
    } else {
        println!(
            "plumbing_test: first_book asset_id={} has no asks yet",
            first_book.asset_id
        );
    }

    println!("plumbing_test: initializing live CLOB client + deriving L2 API key...");
    let has_builder = std::env::var("POLY_BUILDER_CODE")
        .map(|v| !v.trim().is_empty())
        .unwrap_or(false);
    println!("plumbing_test: builder attribution enabled={has_builder}");

    // Pre-warm the TLS connection to the CLOB host so the first order doesn't pay cold-start cost.
    {
        let warm_client = reqwest::Client::builder()
            .tcp_nodelay(true)
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        let _ = warm_client.get(format!("{}/time", cfg.clob_host)).send().await;
    }

    let clob = LiveClob::new(
        &cfg.private_key,
        &cfg.safe_address,
        &cfg.clob_host,
        cfg.chain_id,
        cfg.signature_type,
    )
        .await
        .context("LiveClob::new (auth/signing)")?;

    println!(
        "plumbing_test: placing SAFE BUY (postOnly) price=${:.2}, size={} shares (notional=${:.2})",
        SAFE_PRICE,
        SAFE_SIZE_SHARES,
        SAFE_PRICE * SAFE_SIZE_SHARES
    );

    let (order_id, rtt_ms) = match clob
        .post_limit_buy_with_opts(&yes_token_id, SAFE_PRICE, SAFE_SIZE_SHARES, true)
        .await
    {
        Ok(x) => x,
        Err(e) => {
            eprintln!("plumbing_test: order placement failed (raw): {e}");
            return Err(anyhow!("{e}"));
        }
    };

    println!("plumbing_test: order placed order_id={order_id}");
    println!("plumbing_test: CLOB HTTP RTT = {rtt_ms} ms");

    println!("plumbing_test: cancelling order immediately...");
    let cancel_t0 = std::time::Instant::now();
    if let Err(e) = clob.cancel_order(&order_id).await {
        eprintln!("plumbing_test: cancel failed (raw): {e}");
        return Err(e);
    }
    let cancel_rtt_ms = cancel_t0.elapsed().as_millis();

    println!("plumbing_test: cancellation confirmed for order_id={order_id}");
    println!("plumbing_test: cancel HTTP RTT = {cancel_rtt_ms} ms");
    println!(
        "plumbing_test: place+cancel combined RTT = {} ms",
        rtt_ms + cancel_rtt_ms
    );

    println!("plumbing_test: placing second SAFE BUY to measure warm-cache path...");
    let (order_id2, rtt_ms2) = match clob
        .post_limit_buy_with_opts(&yes_token_id, SAFE_PRICE, SAFE_SIZE_SHARES, true)
        .await
    {
        Ok(x) => x,
        Err(e) => {
            eprintln!("plumbing_test: second order placement failed (raw): {e}");
            return Err(anyhow!("{e}"));
        }
    };
    println!("plumbing_test: second order placed order_id={order_id2}");
    println!("plumbing_test: second CLOB HTTP RTT = {rtt_ms2} ms");

    let cancel2_t0 = std::time::Instant::now();
    if let Err(e) = clob.cancel_order(&order_id2).await {
        eprintln!("plumbing_test: second cancel failed (raw): {e}");
        return Err(e);
    }
    let cancel_rtt_ms2 = cancel2_t0.elapsed().as_millis();
    println!("plumbing_test: second cancellation confirmed for order_id={order_id2}");
    println!("plumbing_test: second cancel HTTP RTT = {cancel_rtt_ms2} ms");
    println!(
        "plumbing_test: second place+cancel combined RTT = {} ms",
        rtt_ms2 + cancel_rtt_ms2
    );
    println!(
        "plumbing_test: combined RTT delta (second-first) = {} ms",
        (rtt_ms2 + cancel_rtt_ms2) as i128 - (rtt_ms + cancel_rtt_ms) as i128
    );
    Ok(())
}

