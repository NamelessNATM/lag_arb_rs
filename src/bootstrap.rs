//! Shared feed and `MarketManager` startup for lag-arb and crash-arb binaries.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::broadcast;

use crate::binance::{BinanceClient, BinanceTick};
use crate::feeds::binance_spot::{BinanceSpotDriftFeed, ClosedKline, SpotPriceSnapshot};
use crate::polymarket::{GammaClient, MarketDuration, MarketManager};

/// Default Gamma HTTP client (same as other call sites).
pub fn connect_gamma() -> Result<GammaClient> {
    GammaClient::new_default()
}

/// Spawn Binance WebSocket in the background; returns a receiver for ticks.
pub fn spawn_binance(coin: &str) -> broadcast::Receiver<BinanceTick> {
    let (mut client, rx) = BinanceClient::new(coin);
    tokio::spawn(async move {
        client.run().await;
    });
    rx
}

/// Spawn Binance trades + 15m kline feed and emit `SpotPriceSnapshot` for drift-from-open,
/// plus closed-candle events via the returned [`ClosedKline`] receiver (subscribe before `start`).
pub fn spawn_binance_spot_snapshots(
    coin: &str,
) -> (
    broadcast::Receiver<SpotPriceSnapshot>,
    broadcast::Receiver<ClosedKline>,
) {
    let trade_rx = spawn_binance(coin);
    let (feed, snap_rx) = BinanceSpotDriftFeed::new();
    let closed_rx = feed.subscribe_closed_klines();
    feed.start(coin, trade_rx);
    (snap_rx, closed_rx)
}

/// Start `MarketManager`, then block until the first orderbook event arrives.
pub async fn start_market_manager(
    coin: String,
    gamma: GammaClient,
    duration: MarketDuration,
    gamma_poll_secs: u64,
    first_book_timeout: Duration,
) -> Result<Arc<MarketManager>> {
    let mut manager_raw = MarketManager::new(
        coin,
        gamma,
        duration,
        gamma_poll_secs,
        true,
        false,
    );
    let mut book_rx = manager_raw.subscribe_books();
    manager_raw.start().await?;
    let manager = Arc::new(manager_raw);

    if tokio::time::timeout(first_book_timeout, book_rx.recv())
        .await
        .is_err()
    {
        anyhow::bail!("Timed out waiting for initial Polymarket orderbook data.");
    }

    Ok(manager)
}
