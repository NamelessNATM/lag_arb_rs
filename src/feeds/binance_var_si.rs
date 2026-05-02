//! Binance 5m klines + microstructure signals → separation-index features + ridge VAR on direction.

use std::collections::VecDeque;
use std::time::Duration;

use futures_util::StreamExt;
use nalgebra::{DMatrix, DVector};
use serde::Deserialize;
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use super::binance_hawkes_kappa::HawkesKappaSnapshot;
use super::binance_markov::MarkovSnapshot;
use super::binance_ofi::OfiSnapshot;
use super::binance_vpin::VpinSnapshot;

const KLINE_WS_URL: &str = "wss://stream.binance.com:9443/ws/btcusdt@kline_5m";
const KLINE_REST_URL: &str = "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=2016";
const BAR_CAPACITY: usize = 2016;
const SI_LOOKBACKS: [usize; 4] = [12, 24, 96, 480];
const SI_THRESHOLD: f64 = 0.15;
const SI_MIN_CLASS_N: usize = 20;
const VAR_WINDOW: usize = 288;
const VAR_MIN_OBS: usize = 60;
const RIDGE_LAMBDA: f64 = 0.01;

#[derive(Debug, Clone)]
pub struct VarSiSnapshot {
    pub p_up: f64,
    pub p_down: f64,
    pub raw_score: f64,
    pub n_obs: usize,
    pub active_si_count: usize,
    pub n_si_candidates: usize,
}

pub struct BinanceVarSiFeed {
    snapshot_tx: broadcast::Sender<VarSiSnapshot>,
}

impl BinanceVarSiFeed {
    pub fn new() -> (Self, broadcast::Receiver<VarSiSnapshot>) {
        let (tx, rx) = broadcast::channel(512);
        (Self { snapshot_tx: tx }, rx)
    }

    pub async fn run(
        self,
        mut ofi_rx: broadcast::Receiver<OfiSnapshot>,
        mut vpin_rx: broadcast::Receiver<VpinSnapshot>,
        mut hawkes_rx: broadcast::Receiver<HawkesKappaSnapshot>,
        mut markov_rx: broadcast::Receiver<MarkovSnapshot>,
    ) {
        let snapshot_tx = self.snapshot_tx;
        let mut bars: VecDeque<SiBar> = VecDeque::with_capacity(BAR_CAPACITY);
        let mut prev_feats: Option<[f64; 20]> = None;
        let mut si_engine = SiEngine::new();
        let mut var_engine = VarEngine::new();

        let mut cached_ofi: f64 = 0.0;
        let mut cached_vpin: f64 = 0.5;
        let mut cached_kappa: f64 = 0.0;
        let mut cached_hawkes: f64 = 0.5;
        let mut cached_markov: f64 = 0.5;
        let mut cached_direction: f64 = 0.5;

        if let Err(e) = rest_backfill(&mut bars, &mut prev_feats, &mut cached_direction, &mut si_engine).await {
            eprintln!("Binance VAR-SI REST backfill failed: {e}; continuing with empty history");
        }

        let mut backoff_secs: u64 = 1;
        loop {
            match connect_async(KLINE_WS_URL).await {
                Ok((ws_stream, _response)) => {
                    backoff_secs = 1;
                    let (_write, mut read) = ws_stream.split();
                    'ws_inner: loop {
                        tokio::select! {
                            r = ofi_rx.recv() => {
                                match r {
                                    Ok(snap) => {
                                        cached_ofi = snap.ofi_norm;
                                        let row = build_live_row(
                                            &bars,
                                            &var_engine,
                                            cached_direction,
                                            cached_ofi,
                                            cached_vpin,
                                            cached_kappa,
                                            cached_hawkes,
                                            cached_markov,
                                        );
                                        emit_live_prediction(&var_engine, &row, &snapshot_tx);
                                    }
                                    Err(broadcast::error::RecvError::Lagged(n)) => {
                                        eprintln!("Binance VAR-SI: ofi_rx lagged by {n} messages");
                                    }
                                    Err(broadcast::error::RecvError::Closed) => {
                                        eprintln!("Binance VAR-SI: ofi_rx closed");
                                        return;
                                    }
                                }
                            }
                            r = vpin_rx.recv() => {
                                match r {
                                    Ok(snap) => {
                                        cached_vpin = snap.vpin;
                                        let row = build_live_row(
                                            &bars,
                                            &var_engine,
                                            cached_direction,
                                            cached_ofi,
                                            cached_vpin,
                                            cached_kappa,
                                            cached_hawkes,
                                            cached_markov,
                                        );
                                        emit_live_prediction(&var_engine, &row, &snapshot_tx);
                                    }
                                    Err(broadcast::error::RecvError::Lagged(n)) => {
                                        eprintln!("Binance VAR-SI: vpin_rx lagged by {n} messages");
                                    }
                                    Err(broadcast::error::RecvError::Closed) => {
                                        eprintln!("Binance VAR-SI: vpin_rx closed");
                                        return;
                                    }
                                }
                            }
                            r = hawkes_rx.recv() => {
                                match r {
                                    Ok(snap) => {
                                        cached_hawkes = snap.branching_ratio;
                                        cached_kappa = snap.kappa;
                                        let row = build_live_row(
                                            &bars,
                                            &var_engine,
                                            cached_direction,
                                            cached_ofi,
                                            cached_vpin,
                                            cached_kappa,
                                            cached_hawkes,
                                            cached_markov,
                                        );
                                        emit_live_prediction(&var_engine, &row, &snapshot_tx);
                                    }
                                    Err(broadcast::error::RecvError::Lagged(n)) => {
                                        eprintln!("Binance VAR-SI: hawkes_rx lagged by {n} messages");
                                    }
                                    Err(broadcast::error::RecvError::Closed) => {
                                        eprintln!("Binance VAR-SI: hawkes_rx closed");
                                        return;
                                    }
                                }
                            }
                            r = markov_rx.recv() => {
                                match r {
                                    Ok(snap) => {
                                        cached_markov = snap.p_up;
                                        let row = build_live_row(
                                            &bars,
                                            &var_engine,
                                            cached_direction,
                                            cached_ofi,
                                            cached_vpin,
                                            cached_kappa,
                                            cached_hawkes,
                                            cached_markov,
                                        );
                                        emit_live_prediction(&var_engine, &row, &snapshot_tx);
                                    }
                                    Err(broadcast::error::RecvError::Lagged(n)) => {
                                        eprintln!("Binance VAR-SI: markov_rx lagged by {n} messages");
                                    }
                                    Err(broadcast::error::RecvError::Closed) => {
                                        eprintln!("Binance VAR-SI: markov_rx closed");
                                        return;
                                    }
                                }
                            }
                            msg = read.next() => {
                                match msg {
                                    None => {
                                        eprintln!("Binance VAR-SI WS stream ended");
                                        break 'ws_inner;
                                    }
                                    Some(Ok(Message::Text(text))) => {
                                        if let Some(bar) = parse_closed_kline_bar(&text) {
                                            handle_kline_close(
                                                bar,
                                                &mut bars,
                                                &mut prev_feats,
                                                &mut cached_direction,
                                                &mut si_engine,
                                                &mut var_engine,
                                                cached_ofi,
                                                cached_vpin,
                                                cached_kappa,
                                                cached_hawkes,
                                                cached_markov,
                                                &snapshot_tx,
                                            );
                                        }
                                    }
                                    Some(Ok(Message::Binary(bin))) => {
                                        if let Ok(text) = String::from_utf8(bin) {
                                            if let Some(bar) = parse_closed_kline_bar(&text) {
                                                handle_kline_close(
                                                    bar,
                                                    &mut bars,
                                                    &mut prev_feats,
                                                    &mut cached_direction,
                                                    &mut si_engine,
                                                    &mut var_engine,
                                                    cached_ofi,
                                                    cached_vpin,
                                                    cached_kappa,
                                                    cached_hawkes,
                                                    cached_markov,
                                                    &snapshot_tx,
                                                );
                                            }
                                        }
                                    }
                                    Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {}
                                    Some(Ok(Message::Close(frame))) => {
                                        eprintln!("Binance VAR-SI WS closed: {:?}", frame);
                                        break 'ws_inner;
                                    }
                                    Some(Ok(Message::Frame(_))) => {}
                                    Some(Err(err)) => {
                                        eprintln!("Binance VAR-SI WS error: {}", err);
                                        break 'ws_inner;
                                    }
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    eprintln!(
                        "Failed to connect to Binance VAR-SI WS ({}): {}",
                        KLINE_WS_URL, err
                    );
                }
            }

            eprintln!("Reconnecting to Binance VAR-SI WS in {}s...", backoff_secs);
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(60);
        }
    }
}

#[derive(Clone)]
struct SiBar {
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
}

fn sma(bars: &VecDeque<SiBar>, i: usize, tau: usize) -> f64 {
    if i + 1 < tau {
        return 0.0;
    }
    let start = i + 1 - tau;
    let mut s = 0.0;
    for j in start..=i {
        s += bars[j].close;
    }
    s / tau as f64
}

fn bb_position(bars: &VecDeque<SiBar>, i: usize, tau: usize) -> f64 {
    if i + 1 < tau {
        return 0.0;
    }
    let start = i + 1 - tau;
    let m = sma(bars, i, tau);
    let mut acc = 0.0;
    for j in start..=i {
        let d = bars[j].close - m;
        acc += d * d;
    }
    let n = tau as f64;
    let var = acc / n;
    let stddev = var.sqrt();
    if stddev < 1e-9 {
        return 0.0;
    }
    let z = (bars[i].close - m) / (2.0 * stddev);
    z.clamp(-1.0, 1.0)
}

fn cci(bars: &VecDeque<SiBar>, i: usize, tau: usize) -> f64 {
    if i + 1 < tau {
        return 0.0;
    }
    let start = i + 1 - tau;
    let mut tps = Vec::with_capacity(tau);
    for j in start..=i {
        let b = &bars[j];
        tps.push((b.high + b.low + b.close) / 3.0);
    }
    let sma_tp: f64 = tps.iter().sum::<f64>() / tau as f64;
    let mut mad_acc = 0.0;
    for &tp in &tps {
        mad_acc += (tp - sma_tp).abs();
    }
    let mad = mad_acc / tau as f64;
    if mad < 1e-9 {
        return 0.0;
    }
    let tp_i = (bars[i].high + bars[i].low + bars[i].close) / 3.0;
    let v = (tp_i - sma_tp) / (0.015 * mad);
    v.clamp(-200.0, 200.0)
}

fn cmf(bars: &VecDeque<SiBar>, i: usize, tau: usize) -> f64 {
    if i + 1 < tau {
        return 0.0;
    }
    let start = i + 1 - tau;
    let mut mfv_sum = 0.0;
    let mut vol_sum = 0.0;
    for j in start..=i {
        let b = &bars[j];
        vol_sum += b.volume;
        if (b.high - b.low).abs() < 1e-9 {
            continue;
        }
        let mfv = ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) * b.volume;
        mfv_sum += mfv;
    }
    if vol_sum < 1e-9 {
        return 0.0;
    }
    mfv_sum / vol_sum
}

fn roc(bars: &VecDeque<SiBar>, i: usize, tau: usize) -> f64 {
    if i < tau {
        return 0.0;
    }
    let base = bars[i - tau].close;
    if base < 1e-9 {
        return 0.0;
    }
    (bars[i].close / base - 1.0) * 100.0
}

fn compute_all_features(bars: &VecDeque<SiBar>, i: usize) -> [f64; 20] {
    let mut out = [0.0f64; 20];
    for indicator_idx in 0..5 {
        for lookback_idx in 0..4 {
            let fid = indicator_idx * 4 + lookback_idx;
            let tau = SI_LOOKBACKS[lookback_idx];
            let v = match indicator_idx {
                0 => {
                    if i + 1 < tau {
                        0.0
                    } else {
                        sma(bars, i, tau)
                    }
                }
                1 => bb_position(bars, i, tau),
                2 => cci(bars, i, tau),
                3 => cmf(bars, i, tau),
                4 => {
                    if i < tau {
                        0.0
                    } else {
                        roc(bars, i, tau)
                    }
                }
                _ => 0.0,
            };
            out[fid] = v;
        }
    }
    out
}

struct SiEngine {
    history: VecDeque<([f64; 20], bool)>,
}

impl SiEngine {
    fn new() -> Self {
        Self {
            history: VecDeque::with_capacity(BAR_CAPACITY),
        }
    }

    fn push(&mut self, feats: [f64; 20], next_is_up: bool) {
        self.history.push_back((feats, next_is_up));
        while self.history.len() > BAR_CAPACITY {
            self.history.pop_front();
        }
    }

    fn si_scores(&self) -> [f64; 20] {
        let mut scores = [0.0f64; 20];
        for f in 0..20 {
            let mut pos = Vec::new();
            let mut neg = Vec::new();
            for (fv, up) in &self.history {
                if *up {
                    pos.push(fv[f]);
                } else {
                    neg.push(fv[f]);
                }
            }
            if pos.len() < SI_MIN_CLASS_N || neg.len() < SI_MIN_CLASS_N {
                continue;
            }
            let med_pos = median(pos);
            let med_neg = median(neg.clone());
            let p84_neg = percentile_84(neg);
            let denom = p84_neg - med_neg;
            if denom.abs() < 1e-9 {
                continue;
            }
            scores[f] = ((med_pos - med_neg) / denom).clamp(-2.0, 2.0);
        }
        scores
    }
}

fn median(mut v: Vec<f64>) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

fn percentile_84(mut v: Vec<f64>) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let idx = ((0.84 * v.len() as f64).ceil() as usize)
        .saturating_sub(1)
        .min(v.len() - 1);
    v[idx]
}

#[derive(Clone)]
struct FeatureRow {
    direction: f64,
    ofi: f64,
    vpin: f64,
    kappa: f64,
    hawkes_n: f64,
    markov_p_up: f64,
    si_vals: Vec<f64>,
}

struct VarEngine {
    window: VecDeque<VarRow>,
    active_feature_ids: Vec<usize>,
    cached_beta: Option<DVector<f64>>,
    n_si_active: usize,
}

struct VarRow {
    row: FeatureRow,
    si_full: [f64; 20],
}

impl VarEngine {
    fn new() -> Self {
        Self {
            window: VecDeque::with_capacity(VAR_WINDOW),
            active_feature_ids: Vec::new(),
            cached_beta: None,
            n_si_active: 0,
        }
    }

    fn push_row(&mut self, row: FeatureRow, si_full: [f64; 20]) {
        self.window.push_back(VarRow { row, si_full });
        while self.window.len() > VAR_WINDOW {
            self.window.pop_front();
        }
    }

    fn update_active_ids(&mut self, si_scores: &[f64; 20]) {
        self.active_feature_ids.clear();
        for i in 0..20 {
            if si_scores[i] > SI_THRESHOLD {
                self.active_feature_ids.push(i);
            }
        }
        self.n_si_active = self.active_feature_ids.len();
    }

    fn refit(&mut self) {
        let n = self.window.len();
        if n < VAR_MIN_OBS + 1 {
            self.cached_beta = None;
            return;
        }
        let n_rows = n - 1;
        let n_micro = 6;
        let n_cols = 1 + n_micro + self.n_si_active;

        let mut x = DMatrix::zeros(n_rows, n_cols);
        let mut y = DVector::zeros(n_rows);

        for i in 0..n_rows {
            let lag = &self.window[i];
            x[(i, 0)] = 1.0;
            x[(i, 1)] = lag.row.direction;
            x[(i, 2)] = lag.row.ofi;
            x[(i, 3)] = lag.row.vpin;
            x[(i, 4)] = lag.row.kappa;
            x[(i, 5)] = lag.row.hawkes_n;
            x[(i, 6)] = lag.row.markov_p_up;
            for (k, &fid) in self.active_feature_ids.iter().enumerate() {
                x[(i, 7 + k)] = lag.si_full[fid];
            }
            y[i] = self.window[i + 1].row.direction;
        }

        let x_t = x.transpose();
        let xtx = &x_t * &x;
        let mut lhs = xtx;
        let ident = DMatrix::identity(n_cols, n_cols);
        lhs += ident * RIDGE_LAMBDA;
        let rhs = &x_t * &y;

        let lu = lhs.lu();
        self.cached_beta = lu.solve(&rhs);
    }

    fn predict_live(&self, live_row: &FeatureRow) -> Option<VarSiSnapshot> {
        let beta = self.cached_beta.as_ref()?;
        let n = self.window.len();
        if n < VAR_MIN_OBS {
            return None;
        }
        let n_micro = 6;
        let n_cols = 1 + n_micro + self.n_si_active;
        if beta.len() != n_cols {
            return None;
        }

        let mut x_new = DVector::zeros(n_cols);
        x_new[0] = 1.0;
        x_new[1] = live_row.direction;
        x_new[2] = live_row.ofi;
        x_new[3] = live_row.vpin;
        x_new[4] = live_row.kappa;
        x_new[5] = live_row.hawkes_n;
        x_new[6] = live_row.markov_p_up;
        for (k, &v) in live_row.si_vals.iter().enumerate() {
            x_new[7 + k] = v;
        }

        let raw_score = x_new.dot(beta);
        let p_up = 1.0 / (1.0 + (-raw_score).exp());
        let p_down = 1.0 - p_up;

        Some(VarSiSnapshot {
            p_up,
            p_down,
            raw_score,
            n_obs: n,
            active_si_count: self.n_si_active,
            n_si_candidates: 20,
        })
    }
}

fn build_live_row(
    bars: &VecDeque<SiBar>,
    var_engine: &VarEngine,
    cached_direction: f64,
    cached_ofi: f64,
    cached_vpin: f64,
    cached_kappa: f64,
    cached_hawkes: f64,
    cached_markov: f64,
) -> FeatureRow {
    let si_vals: Vec<f64> = var_engine
        .active_feature_ids
        .iter()
        .map(|&id| {
            if bars.is_empty() {
                0.0
            } else {
                let i = bars.len() - 1;
                compute_all_features(bars, i)[id]
            }
        })
        .collect();
    FeatureRow {
        direction: cached_direction,
        ofi: cached_ofi,
        vpin: cached_vpin,
        kappa: cached_kappa,
        hawkes_n: cached_hawkes,
        markov_p_up: cached_markov,
        si_vals,
    }
}

fn emit_live_prediction(
    var_engine: &VarEngine,
    live_row: &FeatureRow,
    snapshot_tx: &broadcast::Sender<VarSiSnapshot>,
) {
    if let Some(snap) = var_engine.predict_live(live_row) {
        let _ = snapshot_tx.send(snap);
    }
}

fn handle_kline_close(
    bar: SiBar,
    bars: &mut VecDeque<SiBar>,
    prev_feats: &mut Option<[f64; 20]>,
    cached_direction: &mut f64,
    si_engine: &mut SiEngine,
    var_engine: &mut VarEngine,
    cached_ofi: f64,
    cached_vpin: f64,
    cached_kappa: f64,
    cached_hawkes: f64,
    cached_markov: f64,
    snapshot_tx: &broadcast::Sender<VarSiSnapshot>,
) {
    bars.push_back(bar);
    while bars.len() > BAR_CAPACITY {
        bars.pop_front();
    }
    let i = bars.len() - 1;
    let current_feats = compute_all_features(bars, i);

    if bars.len() >= 2 {
        let next_is_up = bars[i].close > bars[i - 1].close;
        if let Some(pf) = prev_feats.as_ref() {
            si_engine.push(*pf, next_is_up);
        }
        *cached_direction = if bars[i].close > bars[i - 1].close {
            1.0
        } else {
            0.0
        };
    }
    *prev_feats = Some(current_feats);

    let si_scores = si_engine.si_scores();
    var_engine.update_active_ids(&si_scores);

    let si_vals: Vec<f64> = var_engine
        .active_feature_ids
        .iter()
        .map(|&id| current_feats[id])
        .collect();
    let row = FeatureRow {
        direction: *cached_direction,
        ofi: cached_ofi,
        vpin: cached_vpin,
        kappa: cached_kappa,
        hawkes_n: cached_hawkes,
        markov_p_up: cached_markov,
        si_vals,
    };
    var_engine.push_row(row, current_feats);
    var_engine.refit();
    let live = build_live_row(
        bars,
        var_engine,
        *cached_direction,
        cached_ofi,
        cached_vpin,
        cached_kappa,
        cached_hawkes,
        cached_markov,
    );
    emit_live_prediction(var_engine, &live, snapshot_tx);
}

async fn rest_backfill(
    bars: &mut VecDeque<SiBar>,
    prev_feats: &mut Option<[f64; 20]>,
    cached_direction: &mut f64,
    si_engine: &mut SiEngine,
) -> Result<(), String> {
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
            continue;
        };
        if row.len() < 6 {
            continue;
        }
        let parse_f = |j: usize| -> Option<f64> {
            row[j].as_str()?.parse().ok()
        };
        let Some(open) = parse_f(1) else { continue };
        let Some(high) = parse_f(2) else { continue };
        let Some(low) = parse_f(3) else { continue };
        let Some(close) = parse_f(4) else { continue };
        let Some(volume) = parse_f(5) else { continue };
        bars.push_back(SiBar {
            open,
            high,
            low,
            close,
            volume,
        });
        while bars.len() > BAR_CAPACITY {
            bars.pop_front();
        }
    }

    for i in 0..bars.len().saturating_sub(1) {
        let feats = compute_all_features(bars, i);
        let next_is_up = bars[i + 1].close > bars[i].close;
        si_engine.push(feats, next_is_up);
    }

    if bars.len() >= 2 {
        let i = bars.len() - 2;
        *prev_feats = Some(compute_all_features(bars, i));
        *cached_direction = if bars[bars.len() - 1].close > bars[bars.len() - 2].close {
            1.0
        } else {
            0.0
        };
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
    h: String,
    l: String,
    c: String,
    v: String,
}

fn parse_closed_kline_bar(text: &str) -> Option<SiBar> {
    let parsed: KlineEnvelope = serde_json::from_str(text).ok()?;
    if !parsed.k.x {
        return None;
    }
    let open: f64 = parsed.k.o.parse().ok()?;
    let high: f64 = parsed.k.h.parse().ok()?;
    let low: f64 = parsed.k.l.parse().ok()?;
    let close: f64 = parsed.k.c.parse().ok()?;
    let volume: f64 = parsed.k.v.parse().ok()?;
    Some(SiBar {
        open,
        high,
        low,
        close,
        volume,
    })
}
