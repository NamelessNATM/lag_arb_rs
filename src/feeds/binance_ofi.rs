//! Binance depth stream → 5-minute bucketed Order Flow Imbalance (OFI) with rolling Z-score.

use std::collections::VecDeque;
use std::time::Duration;

use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const DEPTH_WS_URL: &str = "wss://stream.binance.com:9443/ws/btcusdt@depth20@100ms";
const BUCKET_MS: u64 = 300_000;
const LEVEL_WEIGHTS: [f64; 5] = [1.0, 0.5, 0.25, 0.125, 0.0625];
const VAR_EPS: f64 = 1e-12;
const NORM_CLAMP: f64 = 15.0;
const HISTORY_MAX: usize = 12;

#[derive(Debug, Clone, Copy)]
pub struct OfiSnapshot {
    pub bucket_start_ms: u64,
    pub ofi_raw: f64,
    pub ofi_norm: f64,
    pub n_events: u32,
}

pub struct BinanceOfiFeed {
    snapshot_tx: broadcast::Sender<OfiSnapshot>,
}

impl BinanceOfiFeed {
    pub fn new() -> (Self, broadcast::Receiver<OfiSnapshot>) {
        let (snapshot_tx, rx) = broadcast::channel(256);
        (Self { snapshot_tx }, rx)
    }

    /// Spawn the background task. Returns a JoinHandle.
    pub fn start(self) -> JoinHandle<()> {
        let snapshot_tx = self.snapshot_tx;
        tokio::spawn(async move { run_feed_loop(snapshot_tx).await })
    }
}

async fn run_feed_loop(snapshot_tx: broadcast::Sender<OfiSnapshot>) {
    let mut backoff_secs: u64 = 1;

    loop {
        match connect_async(DEPTH_WS_URL).await {
            Ok((ws_stream, _response)) => {
                backoff_secs = 1;
                let mut state = FeedState::after_reconnect();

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
                            eprintln!("Binance OFI depth WS closed: {:?}", frame);
                            break;
                        }
                        Ok(Message::Frame(_)) => {}
                        Err(err) => {
                            eprintln!("Binance OFI depth WS error: {}", err);
                            break;
                        }
                    }
                }
            }
            Err(err) => {
                eprintln!("Failed to connect to Binance OFI depth WS ({}): {}", DEPTH_WS_URL, err);
            }
        }

        eprintln!(
            "Reconnecting to Binance OFI depth WS in {}s...",
            backoff_secs
        );
        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
        backoff_secs = (backoff_secs * 2).min(60);
    }
}

struct FeedState {
    /// Top 5 bid/ask (price, qty); `None` until first valid message after (re)connect.
    prev_bid: Option<[(f64, f64); 5]>,
    prev_ask: Option<[(f64, f64); 5]>,
    current_bucket: Option<u64>,
    bucket_ofi_sum: f64,
    n_events: u32,
    history: VecDeque<f64>,
    /// After startup: first *completed* bucket is not emitted (no comparable prior bucket).
    first_bucket_closed: bool,
}

impl FeedState {
    fn after_reconnect() -> Self {
        Self {
            prev_bid: None,
            prev_ask: None,
            current_bucket: None,
            bucket_ofi_sum: 0.0,
            n_events: 0,
            history: VecDeque::with_capacity(HISTORY_MAX),
            first_bucket_closed: false,
        }
    }

    fn handle_text(&mut self, text: &str, snapshot_tx: &broadcast::Sender<OfiSnapshot>) {
        let parsed: DepthMessage = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(_) => return,
        };

        let event_time_ms = now_ms();
        let bucket_start = (event_time_ms / BUCKET_MS) * BUCKET_MS;

        if let Some(cur) = self.current_bucket {
            if bucket_start != cur {
                self.close_bucket(cur, snapshot_tx);
                self.current_bucket = Some(bucket_start);
                self.bucket_ofi_sum = 0.0;
                self.n_events = 0;
            }
        } else {
            self.current_bucket = Some(bucket_start);
        }

        let (bid, ask) = parsed.top_five();

        let weighted = if let (Some(pb), Some(pa)) = (self.prev_bid, self.prev_ask) {
            Some(weighted_en(&bid, &ask, &pb, &pa))
        } else {
            None
        };

        self.prev_bid = Some(bid);
        self.prev_ask = Some(ask);

        if let Some(w) = weighted {
            self.bucket_ofi_sum += w;
            self.n_events = self.n_events.saturating_add(1);
        }
    }

    fn close_bucket(&mut self, closed_start_ms: u64, snapshot_tx: &broadcast::Sender<OfiSnapshot>) {
        let sum = self.bucket_ofi_sum;
        let n = self.n_events;

        if !self.first_bucket_closed {
            self.first_bucket_closed = true;
            return;
        }

        self.history.push_back(sum);
        while self.history.len() > HISTORY_MAX {
            self.history.pop_front();
        }

        let ofi_norm = if self.history.len() < 2 {
            eprintln!(
                "Binance OFI: history len {} < 2; ofi_norm=0 for bucket {}",
                self.history.len(),
                closed_start_ms
            );
            0.0
        } else {
            let hist: Vec<f64> = self.history.iter().copied().collect();
            let mean = mean_slice(&hist);
            let var = variance_population(&hist, mean);
            let z = (sum - mean) / (var + VAR_EPS).sqrt();
            z.clamp(-NORM_CLAMP, NORM_CLAMP)
        };

        let snap = OfiSnapshot {
            bucket_start_ms: closed_start_ms,
            ofi_raw: sum,
            ofi_norm,
            n_events: n,
        };
        let _ = snapshot_tx.send(snap);
    }
}

#[derive(Debug, Deserialize)]
struct DepthMessage {
    #[serde(rename = "lastUpdateId")]
    _last_update_id: u64,
    bids: Vec<(String, String)>,
    asks: Vec<(String, String)>,
}

impl DepthMessage {
    fn top_five(&self) -> ([(f64, f64); 5], [(f64, f64); 5]) {
        let mut bid = [(0.0, 0.0); 5];
        let mut ask = [(0.0, 0.0); 5];

        for i in 0..5 {
            if let Some((ps, qs)) = self.bids.get(i) {
                if let (Ok(p), Ok(q)) = (ps.parse::<f64>(), qs.parse::<f64>()) {
                    bid[i] = (p, q);
                }
            }
            if let Some((ps, qs)) = self.asks.get(i) {
                if let (Ok(p), Ok(q)) = (ps.parse::<f64>(), qs.parse::<f64>()) {
                    ask[i] = (p, q);
                }
            }
        }

        (bid, ask)
    }
}

fn weighted_en(
    bid: &[(f64, f64); 5],
    ask: &[(f64, f64); 5],
    prev_bid: &[(f64, f64); 5],
    prev_ask: &[(f64, f64); 5],
) -> f64 {
    let mut acc = 0.0;
    for k in 0..5 {
        let w = LEVEL_WEIGHTS[k];
        let (pb, qb) = bid[k];
        let (ppb, pqb) = prev_bid[k];
        let (pa, qa) = ask[k];
        let (ppa, pqa) = prev_ask[k];

        let i_pb_ge = if pb >= ppb { 1.0 } else { 0.0 };
        let i_pb_le = if pb <= ppb { 1.0 } else { 0.0 };
        let i_pa_le = if pa <= ppa { 1.0 } else { 0.0 };
        let i_pa_ge = if pa >= ppa { 1.0 } else { 0.0 };

        let e = i_pb_ge * qb - i_pb_le * pqb - i_pa_le * qa + i_pa_ge * pqa;
        acc += w * e;
    }
    acc
}

fn mean_slice(s: &[f64]) -> f64 {
    let n = s.len() as f64;
    if n == 0.0 {
        return 0.0;
    }
    s.iter().sum::<f64>() / n
}

fn variance_population(s: &[f64], mean: f64) -> f64 {
    if s.is_empty() {
        return 0.0;
    }
    let n = s.len() as f64;
    s.iter().map(|x| {
        let d = x - mean;
        d * d
    }).sum::<f64>()
        / n
}

fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
