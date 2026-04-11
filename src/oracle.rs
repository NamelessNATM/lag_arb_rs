//! Polymarket RTDS Oracle/Asset price feed.
//!
//! Subscribes to `crypto_prices` (Binance source) on wss://ws-live-data.polymarket.com
//! to stream the underlying asset price (e.g. ETH/USD). Used for exit logic: sell when
//! Oracle price reaches the Binance target (>= target for UP, <= target for DOWN).

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const RTDS_URL: &str = "wss://ws-live-data.polymarket.com";

/// Map coin symbol to RTDS filter (lowercase, e.g. ethusdt).
fn coin_to_rtds_symbol(coin: &str) -> String {
    format!("{}usdt", coin.to_lowercase())
}

#[derive(Debug, Deserialize)]
struct PricePayload {
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    value: f64,
}

#[derive(Debug, Deserialize)]
struct RtdsMessage {
    #[serde(default)]
    topic: String,
    #[serde(default)]
    #[serde(rename = "type")]
    msg_type: String,
    #[serde(default)]
    payload: Option<PricePayload>,
}

/// Oracle client that streams asset prices from Polymarket RTDS.
pub struct OracleClient {
    coin: String,
    price_tx: broadcast::Sender<f64>,
}

impl OracleClient {
    /// Create a new OracleClient for the given coin (ETH, BTC, SOL, XRP).
    /// Returns the client and a broadcast receiver for price updates.
    pub fn new(coin: &str) -> (Self, broadcast::Receiver<f64>) {
        let (price_tx, rx) = broadcast::channel(128);
        let client = Self {
            coin: coin.to_uppercase(),
            price_tx,
        };
        (client, rx)
    }

    /// Main run loop: connect to RTDS, subscribe to crypto_prices, stream updates.
    pub async fn run(&self) {
        let symbol = coin_to_rtds_symbol(&self.coin);
        let mut backoff_secs: u64 = 1;

        loop {
            match connect_async(RTDS_URL).await {
                Ok((ws_stream, _)) => {
                    backoff_secs = 1;

                    let (mut write, mut read) = ws_stream.split();

                    // Subscribe to crypto_prices. Omit filters to get all symbols (we filter client-side);
                    // the API may reject plain "ethusdt" filter format.
                    let subscribe = serde_json::json!({
                        "action": "subscribe",
                        "subscriptions": [{
                            "topic": "crypto_prices",
                            "type": "update"
                        }]
                    });
                    if let Err(e) = write.send(Message::Text(subscribe.to_string())).await {
                        eprintln!("Oracle RTDS: failed to subscribe: {e}");
                        continue;
                    }

                    let mut ping_interval = tokio::time::interval(Duration::from_secs(5));
                    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                    loop {
                        tokio::select! {
                            msg_result = read.next() => {
                                match msg_result {
                                    Some(Ok(Message::Text(text))) => {
                                        if let Some(price) = self.parse_price(&text, &symbol) {
                                            let _ = self.price_tx.send(price);
                                        }
                                    }
                                    Some(Ok(Message::Binary(bin))) => {
                                        if let Ok(text) = String::from_utf8(bin) {
                                            if let Some(price) = self.parse_price(&text, &symbol) {
                                                let _ = self.price_tx.send(price);
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {}
                                    Some(Ok(Message::Close(frame))) => {
                                        eprintln!("Oracle RTDS closed: {:?}", frame);
                                        break;
                                    }
                                    Some(Err(err)) => {
                                        eprintln!("Oracle RTDS error: {err}");
                                        break;
                                    }
                                    None => break,
                                    _ => {}
                                }
                            }
                            _ = ping_interval.tick() => {
                                if write
                                    .send(Message::Text(r#"{"action":"ping"}"#.to_string()))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    eprintln!("Oracle RTDS connect failed: {err}");
                }
            }

            eprintln!("Oracle RTDS reconnecting in {}s...", backoff_secs);
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(60);
        }
    }

    fn parse_price(&self, text: &str, expected_symbol: &str) -> Option<f64> {
        let msg: RtdsMessage = match serde_json::from_str(text) {
            Ok(m) => m,
            Err(e) => {
                eprintln!("Oracle parse_price: JSON parse failed: {} | raw: {}", e, text);
                return None;
            }
        };
        if msg.topic != "crypto_prices" || msg.msg_type != "update" {
            return None;
        }
        let payload = match &msg.payload {
            Some(p) => p,
            None => {
                eprintln!("Oracle parse_price: crypto_prices message missing payload");
                return None;
            }
        };
        if payload.symbol != expected_symbol || payload.value <= 0.0 {
            return None;
        }
        Some(payload.value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_oracle_receives_prices() {
        let (oracle, mut rx) = OracleClient::new("ETH");

        // Spawn the oracle run loop in the background
        tokio::spawn(async move { oracle.run().await });

        // Wait up to 10 seconds to receive a price
        match tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv()).await {
            Ok(Ok(price)) => println!("✅ SUCCESS! Received Polymarket Oracle Price: {}", price),
            Ok(Err(e)) => println!("❌ Channel error: {}", e),
            Err(_) => println!("⏳ TIMEOUT: Did not receive any price within 10 seconds."),
        }
    }
}
