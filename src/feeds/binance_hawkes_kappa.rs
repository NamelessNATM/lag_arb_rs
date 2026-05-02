//! Binance aggTrade → Hawkes branching ratio; depth20 → AS κ (slope of log-size vs distance).

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const AGG_TRADE_WS_URL: &str = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade";
const DEPTH_WS_URL: &str = "wss://stream.binance.com:9443/ws/btcusdt@depth20@100ms";
const BETA: f64 = 10.0;
const HAWKES_WINDOW: usize = 500;
const HAWKES_FIT_EVERY: u64 = 25;
const MIN_HAWKES_EVENTS: usize = 50;
const DEPTH_FIT_EVERY: u64 = 5;
const KAPPA_HISTORY: usize = 20;
const GRAD_STEPS: usize = 12;
const STEP: f64 = 1e-4;
const VAR_EPS: f64 = 1e-12;

#[derive(Debug, Clone)]
pub struct HawkesKappaSnapshot {
    pub branching_ratio: f64,   // n = α/β; (0, 1) for stationary process
    pub kappa: f64,             // AS price-sensitivity of takers; higher = range-bound
    pub kappa_delta: f64,       // κ now − κ 20-snapshots ago (negative = falling = breakout signal)
    pub n_trades_window: usize, // events in the Hawkes rolling window
}

pub struct BinanceHawkesKappaFeed {
    snapshot_tx: broadcast::Sender<HawkesKappaSnapshot>,
}

struct HawkesResult {
    branching_ratio: f64,
    n_trades: usize,
}

struct KappaResult {
    kappa: f64,
    kappa_delta: f64,
}

impl BinanceHawkesKappaFeed {
    pub fn new() -> (Self, broadcast::Receiver<HawkesKappaSnapshot>) {
        let (snapshot_tx, rx) = broadcast::channel(256);
        (Self { snapshot_tx }, rx)
    }

    pub async fn run(self) {
        let snapshot_tx = self.snapshot_tx;
        let hawkes_cache: Arc<std::sync::RwLock<Option<HawkesResult>>> =
            Arc::new(std::sync::RwLock::new(None));
        let kappa_cache: Arc<std::sync::RwLock<Option<KappaResult>>> =
            Arc::new(std::sync::RwLock::new(None));

        let tx_h = snapshot_tx.clone();
        let hc_h = Arc::clone(&hawkes_cache);
        let kc_h = Arc::clone(&kappa_cache);
        let h1 = tokio::spawn(async move {
            hawkes_loop(tx_h, hc_h, kc_h).await;
        });

        let tx_k = snapshot_tx;
        let hc_k = hawkes_cache;
        let kc_k = kappa_cache;
        let h2 = tokio::spawn(async move {
            kappa_loop(tx_k, hc_k, kc_k).await;
        });

        let _ = tokio::join!(h1, h2);
    }
}

fn attempt_emit(
    snapshot_tx: &broadcast::Sender<HawkesKappaSnapshot>,
    hawkes_cache: &Arc<std::sync::RwLock<Option<HawkesResult>>>,
    kappa_cache: &Arc<std::sync::RwLock<Option<KappaResult>>>,
) {
    let h = hawkes_cache.read().unwrap();
    let k = kappa_cache.read().unwrap();
    if let (Some(hr), Some(kr)) = (h.as_ref(), k.as_ref()) {
        let snap = HawkesKappaSnapshot {
            branching_ratio: hr.branching_ratio,
            kappa: kr.kappa,
            kappa_delta: kr.kappa_delta,
            n_trades_window: hr.n_trades,
        };
        let _ = snapshot_tx.send(snap);
    }
}

fn hawkes_handle_text(
    text: &str,
    timestamps: &mut VecDeque<f64>,
    trade_count: &mut u64,
    snapshot_tx: &broadcast::Sender<HawkesKappaSnapshot>,
    hawkes_cache: &Arc<std::sync::RwLock<Option<HawkesResult>>>,
    kappa_cache: &Arc<std::sync::RwLock<Option<KappaResult>>>,
) {
    let parsed: AggTradeMessage = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => return,
    };
    let ts_sec = parsed.t as f64 / 1000.0;
    timestamps.push_back(ts_sec);
    while timestamps.len() > HAWKES_WINDOW {
        timestamps.pop_front();
    }
    *trade_count += 1;
    if *trade_count % HAWKES_FIT_EVERY != 0 {
        return;
    }
    if let Some((n, n_events)) = fit_hawkes(timestamps) {
        *hawkes_cache.write().unwrap() = Some(HawkesResult {
            branching_ratio: n,
            n_trades: n_events,
        });
        attempt_emit(snapshot_tx, hawkes_cache, kappa_cache);
    }
}

async fn hawkes_loop(
    snapshot_tx: broadcast::Sender<HawkesKappaSnapshot>,
    hawkes_cache: Arc<std::sync::RwLock<Option<HawkesResult>>>,
    kappa_cache: Arc<std::sync::RwLock<Option<KappaResult>>>,
) {
    let mut backoff_secs: u64 = 1;
    loop {
        match connect_async(AGG_TRADE_WS_URL).await {
            Ok((ws_stream, _response)) => {
                backoff_secs = 1;
                let mut timestamps: VecDeque<f64> = VecDeque::with_capacity(HAWKES_WINDOW);
                let mut trade_count: u64 = 0;

                let (_write, mut read) = ws_stream.split();
                while let Some(msg_result) = read.next().await {
                    match msg_result {
                        Ok(Message::Text(text)) => {
                            hawkes_handle_text(
                                &text,
                                &mut timestamps,
                                &mut trade_count,
                                &snapshot_tx,
                                &hawkes_cache,
                                &kappa_cache,
                            );
                        }
                        Ok(Message::Binary(bin)) => {
                            if let Ok(text) = String::from_utf8(bin) {
                                hawkes_handle_text(
                                    &text,
                                    &mut timestamps,
                                    &mut trade_count,
                                    &snapshot_tx,
                                    &hawkes_cache,
                                    &kappa_cache,
                                );
                            }
                        }
                        Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
                        Ok(Message::Close(frame)) => {
                            eprintln!("Binance Hawkes aggTrade WS closed: {:?}", frame);
                            break;
                        }
                        Ok(Message::Frame(_)) => {}
                        Err(err) => {
                            eprintln!("Binance Hawkes aggTrade WS error: {}", err);
                            break;
                        }
                    }
                }
            }
            Err(err) => {
                eprintln!(
                    "Failed to connect to Binance Hawkes aggTrade WS ({}): {}",
                    AGG_TRADE_WS_URL, err
                );
            }
        }

        eprintln!(
            "Reconnecting to Binance Hawkes aggTrade WS in {}s...",
            backoff_secs
        );
        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
        backoff_secs = (backoff_secs * 2).min(60);
    }
}

async fn kappa_loop(
    snapshot_tx: broadcast::Sender<HawkesKappaSnapshot>,
    hawkes_cache: Arc<std::sync::RwLock<Option<HawkesResult>>>,
    kappa_cache: Arc<std::sync::RwLock<Option<KappaResult>>>,
) {
    let mut backoff_secs: u64 = 1;
    loop {
        match connect_async(DEPTH_WS_URL).await {
            Ok((ws_stream, _response)) => {
                backoff_secs = 1;
                let mut depth_event_count: u64 = 0;
                let mut kappa_history: VecDeque<f64> = VecDeque::with_capacity(KAPPA_HISTORY);

                let (_write, mut read) = ws_stream.split();
                while let Some(msg_result) = read.next().await {
                    match msg_result {
                        Ok(Message::Text(text)) => {
                            handle_depth_text(
                                &text,
                                &mut depth_event_count,
                                &mut kappa_history,
                                &snapshot_tx,
                                &hawkes_cache,
                                &kappa_cache,
                            );
                        }
                        Ok(Message::Binary(bin)) => {
                            if let Ok(text) = String::from_utf8(bin) {
                                handle_depth_text(
                                    &text,
                                    &mut depth_event_count,
                                    &mut kappa_history,
                                    &snapshot_tx,
                                    &hawkes_cache,
                                    &kappa_cache,
                                );
                            }
                        }
                        Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
                        Ok(Message::Close(frame)) => {
                            eprintln!("Binance Hawkes κ depth WS closed: {:?}", frame);
                            break;
                        }
                        Ok(Message::Frame(_)) => {}
                        Err(err) => {
                            eprintln!("Binance Hawkes κ depth WS error: {}", err);
                            break;
                        }
                    }
                }
            }
            Err(err) => {
                eprintln!(
                    "Failed to connect to Binance Hawkes κ depth WS ({}): {}",
                    DEPTH_WS_URL, err
                );
            }
        }

        eprintln!(
            "Reconnecting to Binance Hawkes κ depth WS in {}s...",
            backoff_secs
        );
        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
        backoff_secs = (backoff_secs * 2).min(60);
    }
}

fn handle_depth_text(
    text: &str,
    depth_event_count: &mut u64,
    kappa_history: &mut VecDeque<f64>,
    snapshot_tx: &broadcast::Sender<HawkesKappaSnapshot>,
    hawkes_cache: &Arc<std::sync::RwLock<Option<HawkesResult>>>,
    kappa_cache: &Arc<std::sync::RwLock<Option<KappaResult>>>,
) {
    let parsed: DepthMessage = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => return,
    };
    let bids = parse_levels(&parsed.bids);
    let asks = parse_levels(&parsed.asks);
    *depth_event_count = depth_event_count.saturating_add(1);
    if *depth_event_count % DEPTH_FIT_EVERY != 0 {
        return;
    }
    let Some(k) = fit_kappa(&bids, &asks) else {
        return;
    };

    // κ now − κ 20 κ-estimates ago; 0.0 until history is full.
    let kappa_delta = if kappa_history.len() >= KAPPA_HISTORY {
        k - *kappa_history.front().unwrap()
    } else {
        0.0
    };
    if kappa_history.len() >= KAPPA_HISTORY {
        kappa_history.pop_front();
    }
    kappa_history.push_back(k);

    *kappa_cache.write().unwrap() = Some(KappaResult {
        kappa: k,
        kappa_delta,
    });
    attempt_emit(snapshot_tx, hawkes_cache, kappa_cache);
}

fn parse_levels(raw: &[(String, String)]) -> Vec<(f64, f64)> {
    raw.iter()
        .filter_map(|(ps, qs)| {
            let p = ps.parse::<f64>().ok()?;
            let q = qs.parse::<f64>().ok()?;
            Some((p, q))
        })
        .collect()
}

fn fit_hawkes(timestamps: &VecDeque<f64>) -> Option<(f64, usize)> {
    let n = timestamps.len();
    if n < MIN_HAWKES_EVENTS {
        return None;
    }
    let t: Vec<f64> = timestamps.iter().copied().collect();
    let t_first = t[0];
    let t_last = t[n - 1];
    let t_span = t_last - t_first;
    if t_span <= 0.0 || !t_span.is_finite() {
        return None;
    }

    let n_f = n as f64;
    let mut r: Vec<f64> = vec![0.0; n];
    for i in 1..n {
        let dt = t[i] - t[i - 1];
        r[i] = (-BETA * dt).exp() * (1.0 + r[i - 1]);
    }

    let mut mu = n_f / t_span;
    let mut alpha = mu * 0.3;

    for _ in 0..GRAD_STEPS {
        let mut sum_inv_lambda = 0.0;
        let mut sum_r_over_lambda = 0.0;
        for i in 0..n {
            let lambda_i = (mu + alpha * r[i]).max(1e-9);
            sum_inv_lambda += 1.0 / lambda_i;
            sum_r_over_lambda += r[i] / lambda_i;
        }
        let grad_mu = sum_inv_lambda - t_span;

        let mut sum_exp_term = 0.0;
        for i in 0..n {
            let tau_i = t[i] - t_first;
            let residual = t_span - tau_i;
            sum_exp_term += 1.0 - (-BETA * residual).exp();
        }
        let grad_alpha = sum_r_over_lambda - (1.0 / BETA) * sum_exp_term;

        mu = (mu + STEP * grad_mu).clamp(1e-6, 1e3);
        alpha = (alpha + STEP * grad_alpha).clamp(1e-9, BETA * 0.99);
    }

    let branching_ratio = alpha / BETA;
    Some((branching_ratio, n))
}

/// OLS: κ = -Cov(δ, log_s) / Var(δ) on ask levels vs mid.
fn fit_kappa(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> Option<f64> {
    let valid_asks = asks
        .iter()
        .filter(|(p, s)| *p > 0.0 && *s > 0.0)
        .count();
    if valid_asks < 4 {
        return None;
    }
    let bid0 = bids.first()?;
    let ask0 = asks.first()?;
    if bid0.0 <= 0.0 || ask0.0 <= 0.0 {
        return None;
    }
    let mid = (ask0.0 + bid0.0) / 2.0;

    let mut deltas: Vec<f64> = Vec::new();
    let mut log_s: Vec<f64> = Vec::new();
    for (price, size) in asks.iter().take(10) {
        if *size <= 0.0 {
            continue;
        }
        let delta = *price - mid;
        if delta <= 0.0 {
            continue;
        }
        deltas.push(delta);
        log_s.push(size.ln());
    }
    if deltas.len() < 2 {
        return None;
    }

    let m = deltas.len() as f64;
    let mean_d = deltas.iter().sum::<f64>() / m;
    let mean_ls = log_s.iter().sum::<f64>() / m;
    let mut cov_dl = 0.0;
    let mut var_d = 0.0;
    for i in 0..deltas.len() {
        let dd = deltas[i] - mean_d;
        let dl = log_s[i] - mean_ls;
        cov_dl += dd * dl;
        var_d += dd * dd;
    }
    cov_dl /= m;
    var_d /= m;
    if var_d < VAR_EPS {
        return None;
    }
    let kappa = -(cov_dl / var_d);
    if !kappa.is_finite() {
        return None;
    }
    Some(kappa.clamp(0.0, 1000.0))
}

#[derive(Debug, Deserialize)]
struct AggTradeMessage {
    #[serde(rename = "T")]
    t: u64,
}

#[derive(Debug, Deserialize)]
struct DepthMessage {
    #[serde(rename = "lastUpdateId")]
    _last_update_id: u64,
    bids: Vec<(String, String)>,
    asks: Vec<(String, String)>,
}
