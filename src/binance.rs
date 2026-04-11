use serde::Deserialize;
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use futures_util::StreamExt;

/// Direction and price from Binance: did the last trade tick up or down, and at what price?
#[derive(Debug, Clone, Copy)]
pub enum BinanceTick {
    Up(f64),
    Down(f64),
}

#[derive(Debug, Deserialize)]
struct BinanceTradeMessage {
    /// Trade price as a string, e.g. "3456.78"
    #[serde(rename = "p")]
    price: String,
}

pub struct BinanceClient {
    symbol: String,
    prev_price: Option<f64>,
    tick_tx: broadcast::Sender<BinanceTick>,
}

impl BinanceClient {
    /// Create a new BinanceClient for the given coin (e.g. "ETH", "BTC").
    /// Returns the client and a broadcast receiver for `BinanceTick` events.
    pub fn new(coin: &str) -> (Self, broadcast::Receiver<BinanceTick>) {
        let symbol = symbol_to_stream(coin);
        let (tick_tx, rx) = broadcast::channel(128);
        let client = Self {
            symbol,
            prev_price: None,
            tick_tx,
        };
        (client, rx)
    }

    /// Main run loop: connects to Binance trades WebSocket and emits Up/Down
    /// ticks whenever the trade price moves relative to the previous trade.
    ///
    /// This method never returns under normal operation; it reconnects with
    /// exponential backoff on errors.
    pub async fn run(&mut self) {
        let base_url = "wss://stream.binance.com:9443/ws";
        let mut backoff_secs: u64 = 1;

        loop {
            let url = format!("{}/{}@trade", base_url, self.symbol);
            match connect_async(&url).await {
                Ok((ws_stream, _response)) => {
                    // Reset backoff after a successful connection.
                    backoff_secs = 1;

                    let (_write, mut read) = ws_stream.split();

                    while let Some(msg_result) = read.next().await {
                        match msg_result {
                            Ok(Message::Text(text)) => {
                                self.handle_message(&text);
                            }
                            Ok(Message::Binary(bin)) => {
                                if let Ok(text) = String::from_utf8(bin) {
                                    self.handle_message(&text);
                                }
                            }
                            Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {
                                // Ignore pings/pongs; tungstenite handles replies.
                            }
                            Ok(Message::Frame(_)) => {
                                // Internal frame type; not expected in this version. Ignore.
                            }
                            Ok(Message::Close(frame)) => {
                                eprintln!("Binance WS closed: {:?}", frame);
                                break;
                            }
                            Err(err) => {
                                eprintln!("Binance WS error: {}", err);
                                break;
                            }
                        }
                    }
                }
                Err(err) => {
                    eprintln!("Failed to connect to Binance WS ({}): {}", url, err);
                }
            }

            // Connection dropped or failed; sleep with exponential backoff then retry.
            eprintln!(
                "Reconnecting to Binance WS {} in {}s...",
                self.symbol, backoff_secs
            );
            tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(60);
        }
    }

    fn handle_message(&mut self, text: &str) {
        let parsed: BinanceTradeMessage = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(_) => {
                // Not a trade payload or malformed; ignore.
                return;
            }
        };

        let price: f64 = match parsed.price.parse() {
            Ok(p) => p,
            Err(_) => return,
        };

        if let Some(prev) = self.prev_price {
            if price > prev {
                let _ = self.tick_tx.send(BinanceTick::Up(price));
            } else if price < prev {
                let _ = self.tick_tx.send(BinanceTick::Down(price));
            }
        }

        self.prev_price = Some(price);
    }
}

fn symbol_to_stream(coin: &str) -> String {
    match coin.to_uppercase().as_str() {
        "BTC" => "btcusdt".to_string(),
        "ETH" => "ethusdt".to_string(),
        "SOL" => "solusdt".to_string(),
        "XRP" => "xrpusdt".to_string(),
        other => format!("{}usdt", other.to_lowercase()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_trade_price_from_json() {
        let json = r#"{ "e": "trade", "p": "3456.78", "q": "0.5", "T": 1234567890 }"#;
        let msg: BinanceTradeMessage =
            serde_json::from_str(json).expect("failed to parse BinanceTradeMessage");
        assert_eq!(msg.price, "3456.78");
        let price: f64 = msg.price.parse().expect("failed to parse price as f64");
        assert!((price - 3456.78).abs() < 1e-9);
    }

    /// NOTE: This is a real-network integration test. It will open a live
    /// WebSocket connection to Binance and wait for the first tick.
    /// Mark or run it explicitly if you do not want network in CI.
    #[tokio::test]
    async fn receives_real_binance_tick() {
        let (mut client, mut rx) = BinanceClient::new("ETH");

        tokio::spawn(async move {
            client.run().await;
        });

        // Wait up to 15 seconds for the first Up/Down tick.
        let tick = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            rx.recv(),
        )
        .await
        .expect("timed out waiting for Binance tick")
        .expect("Binance tick channel closed unexpectedly");

        match tick {
            BinanceTick::Up(_) | BinanceTick::Down(_) => {
                // success
            }
        }
    }
}

