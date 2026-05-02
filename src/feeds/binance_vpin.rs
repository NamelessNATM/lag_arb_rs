//! Binance aggTrade stream → volume-clock buckets and rolling VPIN-style signal.

use std::collections::VecDeque;
use std::time::Duration;

use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const AGG_TRADE_WS_URL: &str = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade";
const BUCKET_VOL: f64 = 8.0;
const VPIN_WINDOW: usize = 50;
const PCTILE_WINDOW: usize = 200;
#[allow(dead_code)]
const VAR_EPS: f64 = 1e-12;

#[derive(Debug, Clone, Copy)]
pub struct VpinSnapshot {
    pub bucket_seq: u64,
    pub vpin: f64,
    pub vpin_pctile: f64,
    pub n_buckets: usize,
}

pub struct BinanceVpinFeed {
    snapshot_tx: broadcast::Sender<VpinSnapshot>,
}

impl BinanceVpinFeed {
    pub fn new() -> (Self, broadcast::Receiver<VpinSnapshot>) {
        let (snapshot_tx, rx) = broadcast::channel(256);
        (Self { snapshot_tx }, rx)
    }

    pub fn start(self) -> JoinHandle<()> {
        let snapshot_tx = self.snapshot_tx;
        tokio::spawn(async move { run_feed_loop(snapshot_tx).await })
    }
}

async fn run_feed_loop(snapshot_tx: broadcast::Sender<VpinSnapshot>) {
    let mut backoff_secs: u64 = 1;

    loop {
        match connect_async(AGG_TRADE_WS_URL).await {
            Ok((ws_stream, _response)) => {
                backoff_secs = 1;
                let mut state = FeedState::new();

                let (_write, mut read) = ws_stream.split();
                while let Some(msg_result) = read.next().await {
                    match msg_result {
                        Ok(Message::Text(text)) => {
                            state.handle_text(&text, &snapshot_tx);
                        }
                        Ok(Message::Binary(bin)) => {
                            if let Ok(text) = String::from_utf8(bin) {
                                state.handle_text(&text, &snapshot_tx);
                            }
                        }
                        Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
                        Ok(Message::Close(frame)) => {
                            eprintln!("Binance VPIN aggTrade WS closed: {:?}", frame);
                            break;
                        }
                        Ok(Message::Frame(_)) => {}
                        Err(err) => {
                            eprintln!("Binance VPIN aggTrade WS error: {}", err);
                            break;
                        }
                    }
                }
            }
            Err(err) => {
                eprintln!(
                    "Failed to connect to Binance VPIN aggTrade WS ({}): {}",
                    AGG_TRADE_WS_URL, err
                );
            }
        }

        eprintln!(
            "Reconnecting to Binance VPIN aggTrade WS in {}s...",
            backoff_secs
        );
        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
        backoff_secs = (backoff_secs * 2).min(60);
    }
}

struct FeedState {
    bucket_seq: u64,
    current_buy_vol: f64,
    current_sell_vol: f64,
    current_total_vol: f64,
    vpin_window: VecDeque<f64>,
    pctile_history: VecDeque<f64>,
}

impl FeedState {
    fn new() -> Self {
        Self {
            bucket_seq: 0,
            current_buy_vol: 0.0,
            current_sell_vol: 0.0,
            current_total_vol: 0.0,
            vpin_window: VecDeque::with_capacity(VPIN_WINDOW),
            pctile_history: VecDeque::with_capacity(PCTILE_WINDOW),
        }
    }

    fn handle_text(&mut self, text: &str, snapshot_tx: &broadcast::Sender<VpinSnapshot>) {
        let parsed: AggTradeMessage = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(_) => return,
        };
        let Ok(price) = parsed.price.parse::<f64>() else {
            return;
        };
        let Ok(qty) = parsed.qty.parse::<f64>() else {
            return;
        };
        self.handle_trade(price, qty, parsed.buyer_is_maker, snapshot_tx);
    }

    fn handle_trade(
        &mut self,
        _price: f64,
        mut qty: f64,
        buyer_is_maker: bool,
        snapshot_tx: &broadcast::Sender<VpinSnapshot>,
    ) {
        while qty > 0.0 {
            let fill = qty.min(BUCKET_VOL - self.current_total_vol);
            let buy_fill = if buyer_is_maker { 0.0 } else { fill };
            let sell_fill = if buyer_is_maker { fill } else { 0.0 };
            self.current_buy_vol += buy_fill;
            self.current_sell_vol += sell_fill;
            self.current_total_vol += fill;
            qty -= fill;
            if self.current_total_vol >= BUCKET_VOL - 1e-9 {
                self.close_bucket(snapshot_tx);
            }
        }
    }

    fn close_bucket(&mut self, snapshot_tx: &broadcast::Sender<VpinSnapshot>) {
        let imbalance = (self.current_buy_vol - self.current_sell_vol).abs() / BUCKET_VOL;

        self.vpin_window.push_back(imbalance);
        if self.vpin_window.len() > VPIN_WINDOW {
            self.vpin_window.pop_front();
        }

        let vpin = self.vpin_window.iter().copied().sum::<f64>() / self.vpin_window.len() as f64;

        self.pctile_history.push_back(vpin);
        if self.pctile_history.len() > PCTILE_WINDOW {
            self.pctile_history.pop_front();
        }

        let n_hist = self.pctile_history.len() as f64;
        let below = self
            .pctile_history
            .iter()
            .filter(|&&v| v < vpin)
            .count() as f64;
        let vpin_pctile = (below / n_hist) * 100.0;

        if self.vpin_window.len() >= 2 {
            let snap = VpinSnapshot {
                bucket_seq: self.bucket_seq,
                vpin,
                vpin_pctile,
                n_buckets: self.vpin_window.len(),
            };
            let _ = snapshot_tx.send(snap);
        }

        self.bucket_seq += 1;
        self.current_buy_vol = 0.0;
        self.current_sell_vol = 0.0;
        self.current_total_vol = 0.0;
    }
}

#[derive(Debug, Deserialize)]
struct AggTradeMessage {
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    qty: String,
    #[serde(rename = "m")]
    buyer_is_maker: bool,
}
