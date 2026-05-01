use std::time::{Duration, Instant};

use serde::Deserialize;
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use futures_util::StreamExt;

use crate::binance::{coin_to_stream_symbol, BinanceTick};

#[derive(Debug, Clone, Copy)]
pub struct SpotPriceSnapshot {
    pub candle_open_price: f64,
    pub last_price: f64,
    pub drift_bps: f64,
    pub kline_start_ms: u64,
    pub observed_at_ms: u64,
    /// Wall-clock ms when last `@trade` was processed (feed health).
    pub last_trade_wall_ms: u64,
    /// Wall-clock ms when last `kline` WS message was processed.
    pub last_kline_wall_ms: u64,
}

impl SpotPriceSnapshot {
    pub fn compute(
        open: f64,
        last: f64,
        kline_start_ms: u64,
        last_trade_wall_ms: u64,
        last_kline_wall_ms: u64,
    ) -> Self {
        let drift_bps = 10_000.0 * (last - open) / open;
        Self {
            candle_open_price: open,
            last_price: last,
            drift_bps,
            kline_start_ms,
            observed_at_ms: now_ms(),
            last_trade_wall_ms,
            last_kline_wall_ms,
        }
    }
}

/// Official candle close from Binance (`k.x == true`) used for Polymarket-style settlement.
#[derive(Debug, Clone, Copy)]
pub struct ClosedKline {
    pub start_ms: u64,
    pub open: f64,
    pub close: f64,
}

/// Binance `kline` envelope message.
#[derive(Debug, Deserialize)]
struct BinanceKlineMessage {
    /// Event time (ms since epoch).
    #[serde(rename = "E")]
    event_time_ms: u64,
    #[serde(rename = "k")]
    kline: BinanceKline,
}

#[derive(Debug, Deserialize)]
struct BinanceKline {
    /// Kline start time (ms since epoch).
    #[serde(rename = "t")]
    start_time_ms: u64,
    /// Interval, e.g. "5m".
    #[serde(rename = "i")]
    interval: String,
    /// Open price.
    #[serde(rename = "o")]
    open: String,
    /// Close price (updates continuously while candle forms).
    #[serde(rename = "c")]
    close: String,
    /// Whether this kline is finalized (`x` in Binance docs).
    #[serde(rename = "x")]
    #[serde(default)]
    is_final: bool,
}

/// Binance kline stream events (in-progress vs finalized candle).
#[derive(Debug, Clone, Copy)]
pub enum KlineEvent {
    Tick {
        start_ms: u64,
        open: f64,
        close: f64,
    },
    Closed {
        start_ms: u64,
        open: f64,
        close: f64,
    },
}

pub struct BinanceKlineClient {
    symbol: String,
    interval: String,
    kline_tx: broadcast::Sender<KlineEvent>,
}

impl BinanceKlineClient {
    pub fn new(coin: &str, interval: &str) -> (Self, broadcast::Receiver<KlineEvent>) {
        let symbol = coin_to_stream_symbol(coin);
        let (kline_tx, rx) = broadcast::channel(128);
        (
            Self {
                symbol,
                interval: interval.to_string(),
                kline_tx,
            },
            rx,
        )
    }

    pub async fn run(&mut self) {
        let base_url = "wss://stream.binance.com:9443/ws";
        let mut backoff_secs: u64 = 1;

        loop {
            let url = format!("{}/{}@kline_{}", base_url, self.symbol, self.interval);
            match connect_async(&url).await {
                Ok((ws_stream, _response)) => {
                    backoff_secs = 1;
                    let (_write, mut read) = ws_stream.split();

                    while let Some(msg_result) = read.next().await {
                        match msg_result {
                            Ok(Message::Text(text)) => self.handle_message(&text),
                            Ok(Message::Binary(bin)) => {
                                if let Ok(text) = String::from_utf8(bin) {
                                    self.handle_message(&text);
                                }
                            }
                            Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
                            Ok(Message::Close(frame)) => {
                                eprintln!("Binance kline WS closed: {:?}", frame);
                                break;
                            }
                            Ok(Message::Frame(_)) => {}
                            Err(err) => {
                                eprintln!("Binance kline WS error: {}", err);
                                break;
                            }
                        }
                    }
                }
                Err(err) => eprintln!("Failed to connect to Binance kline WS ({}): {}", url, err),
            }

            eprintln!(
                "Reconnecting to Binance kline WS {} in {}s...",
                self.symbol, backoff_secs
            );
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(60);
        }
    }

    fn handle_message(&self, text: &str) {
        let parsed: BinanceKlineMessage = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(_) => return,
        };
        if parsed.kline.interval != self.interval {
            return;
        }
        let open: f64 = match parsed.kline.open.parse() {
            Ok(v) => v,
            Err(_) => return,
        };
        let close: f64 = match parsed.kline.close.parse() {
            Ok(v) => v,
            Err(_) => return,
        };
        let start_ms = parsed.kline.start_time_ms;
        let ev = if parsed.kline.is_final {
            KlineEvent::Closed {
                start_ms,
                open,
                close,
            }
        } else {
            KlineEvent::Tick {
                start_ms,
                open,
                close,
            }
        };
        let _ = self.kline_tx.send(ev);

        let _ = parsed.event_time_ms;
    }
}

/// Dual-stream drift feed:
/// - `kline_5m` provides open + bucket rollover.
/// - `@trade` provides low-latency last price.
/// Falls back to kline close if trades are stale.
pub struct BinanceSpotDriftFeed {
    trade_stale_after: Duration,
    kline_stale_after: Duration,
    snapshot_tx: broadcast::Sender<SpotPriceSnapshot>,
    closed_kline_tx: broadcast::Sender<ClosedKline>,
}

impl BinanceSpotDriftFeed {
    pub fn new() -> (Self, broadcast::Receiver<SpotPriceSnapshot>) {
        let (snapshot_tx, rx) = broadcast::channel(256);
        let (closed_kline_tx, _) = broadcast::channel(64);
        (
            Self {
                trade_stale_after: Duration::from_secs(5),
                kline_stale_after: Duration::from_secs(20),
                snapshot_tx,
                closed_kline_tx,
            },
            rx,
        )
    }

    pub fn subscribe_closed_klines(&self) -> broadcast::Receiver<ClosedKline> {
        self.closed_kline_tx.subscribe()
    }

    /// Spawns internal tasks and returns immediately.
    pub fn start(self, coin: &str, mut trade_rx: broadcast::Receiver<BinanceTick>) {
        let (mut kline_client, mut kline_rx) = BinanceKlineClient::new(coin, "5m");

        tokio::spawn(async move {
            kline_client.run().await;
        });

        let snapshot_tx = self.snapshot_tx;
        let closed_kline_tx = self.closed_kline_tx;
        let trade_stale_after = self.trade_stale_after;
        let kline_stale_after = self.kline_stale_after;

        tokio::spawn(async move {
            let mut open: Option<f64> = None;
            let mut kline_start_ms: Option<u64> = None;
            let mut kline_close: Option<f64> = None;

            let mut last_kline_at: Option<Instant> = None;
            let mut last_trade_price: Option<f64> = None;
            let mut last_trade_at: Option<Instant> = None;
            let mut last_trade_wall_ms: u64 = 0;
            let mut last_kline_wall_ms: u64 = 0;

            loop {
                tokio::select! {
                    Ok(ev) = kline_rx.recv() => {
                        let (start_ms, o, c, is_closed) = match ev {
                            KlineEvent::Tick { start_ms, open, close } => (start_ms, open, close, false),
                            KlineEvent::Closed { start_ms, open, close } => (start_ms, open, close, true),
                        };
                        open = Some(o);
                        kline_start_ms = Some(start_ms);
                        kline_close = Some(c);
                        last_kline_at = Some(Instant::now());
                        last_kline_wall_ms = now_ms();

                        if is_closed {
                            let _ = closed_kline_tx.send(ClosedKline {
                                start_ms,
                                open: o,
                                close: c,
                            });
                        }
                    }
                    Ok(tick) = trade_rx.recv() => {
                        let price = match tick {
                            BinanceTick::Up(p, _, _) | BinanceTick::Down(p, _, _) => p
                        };
                        last_trade_price = Some(price);
                        last_trade_at = Some(Instant::now());
                        last_trade_wall_ms = now_ms();
                    }
                }

                // Require a fresh kline; without it we don't know the open or bucket.
                if let (Some(o), Some(start_ms), Some(kline_seen_at)) = (open, kline_start_ms, last_kline_at) {
                    if kline_seen_at.elapsed() > kline_stale_after {
                        continue;
                    }

                    let use_trade = last_trade_at
                        .map(|t| t.elapsed() <= trade_stale_after)
                        .unwrap_or(false);

                    let last = if use_trade {
                        last_trade_price
                    } else {
                        kline_close
                    };

                    if let Some(last_price) = last {
                        let snap = SpotPriceSnapshot::compute(
                            o,
                            last_price,
                            start_ms,
                            last_trade_wall_ms,
                            last_kline_wall_ms,
                        );
                        let _ = snapshot_tx.send(snap);
                    }
                }
            }
        });
    }
}

/// One-shot: fetch a single 5m kline via Binance REST (used for startup backfill).
pub async fn fetch_binance_kline_rest(
    http: &reqwest::Client,
    symbol: &str,
    interval: &str,
    start_time_ms: u64,
) -> Result<(f64, f64), String> {
    let url = format!(
        "https://api.binance.com/api/v3/klines?symbol={}&interval={}&startTime={}&limit=1",
        symbol, interval, start_time_ms
    );
    let text = http
        .get(&url)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .error_for_status()
        .map_err(|e| e.to_string())?
        .text()
        .await
        .map_err(|e| e.to_string())?;
    let v: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| format!("klines json: {e}"))?;
    let row = v
        .as_array()
        .and_then(|a| a.first())
        .ok_or_else(|| "empty klines".to_string())?;
    let open_s = row.get(1).and_then(|x| x.as_str()).ok_or("open")?;
    let close_s = row.get(4).and_then(|x| x.as_str()).ok_or("close")?;
    let open: f64 = open_s.parse().map_err(|_| "open parse".to_string())?;
    let close: f64 = close_s.parse().map_err(|_| "close parse".to_string())?;
    Ok((open, close))
}

/// One-shot: fetch a range of klines via Binance REST.
/// Returns `(open, close)` pairs in ascending time order.
pub async fn fetch_binance_klines_rest(
    http: &reqwest::Client,
    symbol: &str,
    interval: &str,
    start_time_ms: u64,
    limit: u16,
) -> Result<Vec<(f64, f64)>, String> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let url = format!(
        "https://api.binance.com/api/v3/klines?symbol={}&interval={}&startTime={}&limit={}",
        symbol, interval, start_time_ms, limit
    );
    let text = http
        .get(&url)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .error_for_status()
        .map_err(|e| e.to_string())?
        .text()
        .await
        .map_err(|e| e.to_string())?;
    let v: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| format!("klines json: {e}"))?;
    let rows = v.as_array().ok_or_else(|| "klines not array".to_string())?;
    let mut out: Vec<(f64, f64)> = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(arr) = row.as_array() else {
            continue;
        };
        let open_s = arr.get(1).and_then(|x| x.as_str()).ok_or("open")?;
        let close_s = arr.get(4).and_then(|x| x.as_str()).ok_or("close")?;
        let open: f64 = open_s.parse().map_err(|_| "open parse".to_string())?;
        let close: f64 = close_s.parse().map_err(|_| "close parse".to_string())?;
        out.push((open, close));
    }
    Ok(out)
}

fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drift_bps_math_is_correct() {
        let snap = SpotPriceSnapshot::compute(100.0, 101.0, 0, 1, 2);
        assert!((snap.drift_bps - 100.0).abs() < 1e-9);
    }

    #[test]
    fn parses_kline_payload_fields() {
        let json = r#"{
          "e":"kline",
          "E": 1710000000000,
          "s":"BTCUSDT",
          "k":{
            "t":1710000000000,
            "T":1710000899999,
            "s":"BTCUSDT",
            "i":"5m",
            "f":0,
            "L":0,
            "o":"100.0",
            "c":"101.0",
            "x":false
          }
        }"#;

        let msg: BinanceKlineMessage = serde_json::from_str(json).expect("parse kline");
        assert_eq!(msg.event_time_ms, 1710000000000);
        assert_eq!(msg.kline.start_time_ms, 1710000000000);
        assert_eq!(msg.kline.interval, "5m");
        assert_eq!(msg.kline.open, "100.0");
        assert_eq!(msg.kline.close, "101.0");
        assert!(!msg.kline.is_final);
    }
}
