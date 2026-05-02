//! Binance 5m kline → rolling Markov transition matrix (Formula 4).

use std::collections::VecDeque;
use std::time::Duration;

use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const KLINE_WS_URL: &str = "wss://stream.binance.com:9443/ws/btcusdt@kline_5m";
const KLINE_REST_URL: &str =
    "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=2016";
const LOOKBACK: usize = 2016; // ~7 days of 5m candles
const N_STATES: usize = 5;

const UNIFORM_ROW: f64 = 1.0 / N_STATES as f64;

#[derive(Debug, Clone)]
pub struct MarkovSnapshot {
    pub p_up: f64,
    pub p_down: f64,
    pub current_state: usize,
    pub n_transitions: usize,
    pub lookback_candles: usize,
}

pub struct BinanceMarkovFeed {
    snapshot_tx: broadcast::Sender<MarkovSnapshot>,
}

impl BinanceMarkovFeed {
    pub fn new() -> (Self, broadcast::Receiver<MarkovSnapshot>) {
        let (snapshot_tx, rx) = broadcast::channel(256);
        (Self { snapshot_tx }, rx)
    }

    pub async fn run(self) {
        let snapshot_tx = self.snapshot_tx;
        let mut states: VecDeque<usize> = VecDeque::with_capacity(LOOKBACK);

        if let Err(e) = rest_backfill(&mut states).await {
            eprintln!("Binance Markov REST backfill failed: {e}; continuing with WebSocket only");
        } else {
            try_emit(&states, &snapshot_tx);
        }

        let mut backoff_secs: u64 = 1;
        loop {
            match connect_async(KLINE_WS_URL).await {
                Ok((ws_stream, _response)) => {
                    backoff_secs = 1;
                    let (_write, mut read) = ws_stream.split();
                    while let Some(msg_result) = read.next().await {
                        match msg_result {
                            Ok(Message::Text(text)) => {
                                handle_kline_text(&text, &mut states, &snapshot_tx);
                            }
                            Ok(Message::Binary(bin)) => {
                                if let Ok(text) = String::from_utf8(bin) {
                                    handle_kline_text(&text, &mut states, &snapshot_tx);
                                } else {
                                    eprintln!("Binance Markov WS: invalid UTF-8 in binary frame");
                                }
                            }
                            Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
                            Ok(Message::Close(frame)) => {
                                eprintln!("Binance Markov WS closed: {:?}", frame);
                                break;
                            }
                            Ok(Message::Frame(_)) => {}
                            Err(err) => {
                                eprintln!("Binance Markov WS error: {}", err);
                                break;
                            }
                        }
                    }
                }
                Err(err) => {
                    eprintln!(
                        "Failed to connect to Binance Markov WS ({}): {}",
                        KLINE_WS_URL, err
                    );
                }
            }

            eprintln!("Reconnecting to Binance Markov WS in {}s...", backoff_secs);
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(60);
        }
    }
}

fn classify(log_return: f64) -> usize {
    if log_return <= -0.002 {
        0
    } else if log_return <= -0.0005 {
        1
    } else if log_return <= 0.0005 {
        2
    } else if log_return <= 0.002 {
        3
    } else {
        4
    }
}

async fn rest_backfill(states: &mut VecDeque<usize>) -> Result<(), String> {
    let client = reqwest::Client::new();
    let resp = client
        .get(KLINE_REST_URL)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let rows: serde_json::Value = resp.json().await.map_err(|e| e.to_string())?;
    let arr = rows
        .as_array()
        .ok_or_else(|| "expected JSON array".to_string())?;

    for row in arr {
        let Some(row) = row.as_array() else {
            eprintln!("Binance Markov REST: skipping non-array kline row");
            continue;
        };
        if row.len() < 5 {
            eprintln!("Binance Markov REST: skipping short kline row");
            continue;
        }
        let Some(open_s) = row[1].as_str() else {
            eprintln!("Binance Markov REST: open not a string, skipping row");
            continue;
        };
        let Some(close_s) = row[4].as_str() else {
            eprintln!("Binance Markov REST: close not a string, skipping row");
            continue;
        };
        let open: f64 = match open_s.parse() {
            Ok(v) => v,
            Err(e) => {
                eprintln!("Binance Markov REST: open parse failed: {e}");
                continue;
            }
        };
        let close: f64 = match close_s.parse() {
            Ok(v) => v,
            Err(e) => {
                eprintln!("Binance Markov REST: close parse failed: {e}");
                continue;
            }
        };
        if open <= 0.0 || close <= 0.0 {
            eprintln!("Binance Markov REST: skipping non-positive open/close");
            continue;
        }
        let log_return = (close / open).ln();
        let st = classify(log_return);
        states.push_back(st);
        while states.len() > LOOKBACK {
            states.pop_front();
        }
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct KlineEnvelope {
    k: KlineInner,
}

#[derive(Debug, Deserialize)]
struct KlineInner {
    x: bool,
    o: String,
    c: String,
}

fn handle_kline_text(
    text: &str,
    states: &mut VecDeque<usize>,
    snapshot_tx: &broadcast::Sender<MarkovSnapshot>,
) {
    let parsed: KlineEnvelope = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("Binance Markov WS: JSON parse failed: {e} (text len {})", text.len());
            return;
        }
    };
    if !parsed.k.x {
        return;
    }
    let open: f64 = match parsed.k.o.parse() {
        Ok(v) => v,
        Err(e) => {
            eprintln!("Binance Markov WS: open parse failed: {e}");
            return;
        }
    };
    let close: f64 = match parsed.k.c.parse() {
        Ok(v) => v,
        Err(e) => {
            eprintln!("Binance Markov WS: close parse failed: {e}");
            return;
        }
    };
    if open <= 0.0 || close <= 0.0 {
        eprintln!("Binance Markov WS: skipping non-positive open/close");
        return;
    }
    let log_return = (close / open).ln();
    let st = classify(log_return);
    states.push_back(st);
    while states.len() > LOOKBACK {
        states.pop_front();
    }

    try_emit(states, snapshot_tx);
}

fn try_emit(states: &VecDeque<usize>, snapshot_tx: &broadcast::Sender<MarkovSnapshot>) {
    if states.len() < 50 {
        return;
    }
    if let Some(snap) = build_snapshot(states) {
        let _ = snapshot_tx.send(snap);
    }
}

fn build_snapshot(states: &VecDeque<usize>) -> Option<MarkovSnapshot> {
    let cur = *states.back()?;
    let n_transitions = states.len().saturating_sub(1);
    if n_transitions == 0 {
        return None;
    }

    let mut count = [[0u64; N_STATES]; N_STATES];
    let mut it = states.iter();
    let mut prev = *it.next()?;
    for &next in it {
        if prev < N_STATES && next < N_STATES {
            count[prev][next] += 1;
        }
        prev = next;
    }

    let mut p = [[0.0f64; N_STATES]; N_STATES];
    for i in 0..N_STATES {
        let row_sum: u64 = count[i].iter().sum();
        if row_sum == 0 {
            for j in 0..N_STATES {
                p[i][j] = UNIFORM_ROW;
            }
        } else {
            let rs = row_sum as f64;
            for j in 0..N_STATES {
                p[i][j] = count[i][j] as f64 / rs;
            }
        }
    }

    let p_up = p[cur][3] + p[cur][4];
    let p_down = p[cur][0] + p[cur][1];

    Some(MarkovSnapshot {
        p_up,
        p_down,
        current_state: cur,
        n_transitions,
        lookback_candles: LOOKBACK,
    })
}
