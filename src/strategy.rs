//! BUY-only lag-arb scaffold (Phase 1 cleanup).
//!
//! Phase 1 goal: remove all exit/sell/unwind logic while keeping enough structure
//! to ingest Binance + Polymarket books and emit BUY-only intents.

use std::collections::{HashMap, HashSet};
use std::io::{ErrorKind, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::path::PathBuf;

use thiserror::Error;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::pusd_balance::fetch_pusd_balance;
use crate::execution::{ExecutionError, OrderIntent};
use crate::feeds::binance_spot::{
    fetch_binance_kline_rest, fetch_binance_klines_rest, ClosedKline, SpotPriceSnapshot,
};
use crate::feeds::polymarket_book::{BestAskFeed, BestAskSnapshot};
use crate::polymarket::{
    walk_book_for_fak_buy, ClobClient, ClobError, LiveClob, MarketInfo, MarketManager,
    OrderBookResponse, OrderbookLevel, OrderbookSnapshot, UpDownSide,
};
use crate::signals::fair_price::{fair_price_down, fair_price_up, FairPriceParams};
use crate::sizing;
use crate::status::{RecentLogBuffer, StatusSnapshot};
use crate::risk::inventory::{
    Clock, InventoryError, InventoryTracker, ResolutionSummary, SystemClock,
};
use crate::risk::inventory_persist;
use crate::logging::phase5_csv::{ErrorClass, Phase5CsvLogger, Phase5OrderRow, Phase5TickRow};
use crate::logging::resolution_audit::{ResolutionAuditLogger, ResolutionAuditRow, ResolvedVia};

const BTC_5M_SLUG_PREFIX: &str = "btc-updown-5m-";
const WINDOW_SEC: i64 = 300;
/// Do not trade during the first N seconds of the window.
const TRADABLE_HEAD_SEC: i64 = 60;
/// Latest (largest) τ allowed for trading; τ is seconds remaining until end.
const TAU_MAX_S: i64 = WINDOW_SEC - TRADABLE_HEAD_SEC;
const TRADABLE_SPAN_SEC: f64 = (WINDOW_SEC - TRADABLE_HEAD_SEC) as f64;
const DRIFT_MIN_BPS: f64 = 0.0;
const DRIFT_MAX_BPS: f64 = f64::INFINITY;
const PRICE_CEILING: f64 = 0.49;
const STATUS_UDP_ADDR: &str = "127.0.0.1:42069";

const FIRST_BUY_PUSD: f64 = 4.00;
const FOLLOW_ON_BUY_PUSD: f64 = 2.50;
const MIN_TARGET_NET_SHARES: f64 = 5.0;
/// Absolute hard ceiling on notional per fill (additional balance-aware cap applies too).
const MAX_NOTIONAL_PER_TRADE_PUSD: f64 = 40.0;
const REDEMPTION_DELAY: std::time::Duration = std::time::Duration::from_secs(3);

/// Launcher IPC: lines matching this prefix are kept on disk for `poll_redeemer_confirmations`
/// (see `sync_status` drain) and are not duplicated into the TUI event buffer.
const LAUNCHER_INJECT_PATH: &str = "state/launcher_inject.txt";
const REDEEMER_STATE_CONFIRMED_PREFIX: &str = "[REDEEMER] STATE_CONFIRMED for ";

fn line_is_redeemer_state_confirmed(line: &str) -> bool {
    line.trim_end()
        .strip_prefix(REDEEMER_STATE_CONFIRMED_PREFIX)
        .is_some()
}

/// Returns the `condition_id` when the line is a well-formed STATE_CONFIRMED marker.
fn redeemer_state_confirmed_condition_id(line: &str) -> Option<&str> {
    let line = line.trim_end();
    let rest = line.strip_prefix(REDEEMER_STATE_CONFIRMED_PREFIX)?;
    let id = rest.trim();
    (!id.is_empty()).then_some(id)
}

const BTC_5M_PARAMS: FairPriceParams = FairPriceParams {
    sigma_bps_per_sqrt_s: 0.581,
    mu_bps_per_s: 0.0,
};

#[cfg(test)]
use static_assertions::const_assert;

#[cfg(test)]
const_assert!(BTC_5M_PARAMS.sigma_bps_per_sqrt_s == 0.581);
#[cfg(test)]
const_assert!(BTC_5M_PARAMS.mu_bps_per_s == 0.0);

#[derive(Debug, Error)]
pub enum StrategyError {
    #[error("Order execution failed: {0}")]
    ExecutionFailed(String),
    #[error("No active market available")]
    NoActiveMarket,
    #[error("Config error: {0}")]
    Config(String),
}

/// Direction of the Polymarket trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Up,
    Down,
}

/// Lightweight position view for UI/logging (source of truth is `InventoryTracker` lots).
#[derive(Debug, Clone)]
pub struct Position {
    pub side: Side,
    pub token_id: String,
    pub market_slug: String,
    pub entry_price: f64,
    pub shares: f64,
    pub cost_basis_pusd: f64,
    pub opened_at: Instant,
}

/// Market-context state only. Hold-to-resolution is enforced by the absence of any SELL logic.
#[derive(Debug, Clone)]
pub enum BotState {
    Idle,
    ActiveMarket { slug: String },
}

/// High-level config for the strategy (derived from CLI + env config).
#[derive(Debug, Clone)]
pub struct StrategyConfig {
    pub coin: String,
    pub paper: bool,
    pub edge_floor: f64,
    pub pace_edge_slope: f64,
    pub pace_r_normal: f64,
    pub pace_r_boost: f64,
}

impl From<&Config> for StrategyConfig {
    fn from(c: &Config) -> Self {
        Self {
            coin: c.coin.clone(),
            paper: c.paper,
            edge_floor: c.edge_floor,
            pace_edge_slope: pace_slope_from_env(),
            pace_r_normal: pace_r_normal_from_env(),
            pace_r_boost: pace_r_boost_from_env(),
        }
    }
}

/// Lightweight trading statistics (session counters).
#[derive(Debug, Default)]
pub struct TradingStats {
    pub trades_opened: u32,
    pub trades_closed: u32, // stays 0 in Phase 1 (no exits)
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub total_pnl_pusd: f64, // stays 0 in Phase 1 (no exits)
}

/// Result of async Gamma confirmation (~30s after Binance kline provisional resolve).
struct GammaResolutionNotice {
    slug: String,
    provisional: Side,
    gamma_side_opt: Option<Side>,
    resolved_via: ResolvedVia,
    note: String,
}

impl TradingStats {
    pub fn record_open(&mut self) {
        self.trades_opened += 1;
    }
}

pub struct LagArbStrategy {
    pub cfg: StrategyConfig,
    pub state: BotState,
    pub stats: TradingStats,
    inv: InventoryTracker,
    paper_inventory_path: Option<PathBuf>,
    paper_dirty: bool,
    last_paper_flush: Instant,

    // Phase 4 per-market execution state.
    current_market_slug: Option<String>,
    max_buys_in_market: u32,
    last_favored_side: Option<Side>,
    last_fingerprint_up: Option<QuoteFingerprint>,
    last_fingerprint_down: Option<QuoteFingerprint>,

    // Phase 5 logging.
    phase5: Option<Phase5CsvLogger>,
    decision_tick_counter: u64,

    resolution_audit: Option<ResolutionAuditLogger>,
    gamma_resolution_tx: tokio::sync::mpsc::UnboundedSender<GammaResolutionNotice>,
    gamma_resolution_rx: tokio::sync::mpsc::UnboundedReceiver<GammaResolutionNotice>,

    /// `available_for_kill_check()` at session start (bankroll % / PnL loss bands).
    session_start_kill_check_pusd: f64,
    session_start_realized_pnl_pusd: f64,

    /// Sum of `eval.edge` (fair − ask) at each successful fill this process (for TUI avg).
    session_edge_capture_sum: f64,
    session_edge_capture_n: u32,

    /// Aggregates from [`ResolutionSummary`] for realized EV/$ on settled premium this session.
    session_resolved_stake_pusd: f64,
    session_resolved_net_pnl_pusd: f64,

    market_manager: std::sync::Arc<MarketManager>,
    clob: ClobClient,
    /// Live CLOB executor for non-paper mode. `None` in paper mode (and `execute_buy`
    /// must not call `execute_intent` in that case).
    live_clob: Option<Arc<LiveClob>>,

    spot_rx: broadcast::Receiver<SpotPriceSnapshot>,
    book_rx: broadcast::Receiver<Arc<OrderbookSnapshot>>,
    best_ask_rx: broadcast::Receiver<BestAskSnapshot>,
    best_ask_task: Option<JoinHandle<()>>,
    market_change_rx: broadcast::Receiver<(String, String)>,
    closed_kline_rx: broadcast::Receiver<ClosedKline>,
    /// Paper-only: tick/min-order constraints keyed by `market_slug` (cleared on resolve/switch).
    paper_book_meta_cache: HashMap<String, PaperBookMeta>,
    /// Slug -> Gamma `conditionId`, populated on initial seed and every market rotation.
    /// Used by `on_closed_kline` to enqueue redemptions synchronously without a Gamma fetch.
    slug_condition_ids: HashMap<String, String>,

    last_mid_price_up: Option<f64>,
    last_mid_price_down: Option<f64>,
    last_ask_up: Option<f64>,
    last_ask_down: Option<f64>,
    last_ask_size_up: Option<f64>,
    last_ask_size_down: Option<f64>,
    last_bid_size_up: Option<f64>,
    last_bid_size_down: Option<f64>,
    last_spread_up: Option<f64>,
    last_spread_down: Option<f64>,

    last_spot: Option<SpotPriceSnapshot>,
    last_best_ask_up: Option<BestAskSnapshot>,
    last_best_ask_down: Option<BestAskSnapshot>,
    last_logged_bucket_mismatch: Option<(String, u64)>,
    last_logged_non_tradeable_slug: Option<String>,
    /// Throttle key for cap-blocked event log: `(slug, buy_count, max_buys_in_market)`.
    /// Avoids spamming the recent-events buffer every tick when the cap is reached.
    last_logged_cap_block: Option<(String, u32, u32)>,

    status: StatusSnapshot,
    log_buffer: RecentLogBuffer,
    udp_sock: std::net::UdpSocket,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedPhase4State {
    version: u32,
    // Explicit: we do NOT persist paper inventory accounting.
    // Restarts reset paper balances; this file only prevents buy-spam on restart.
    paper_accounting_resets_on_restart: bool,

    market_slug: String,
    // buy_count is derived from InventoryTracker; do not duplicate it here.
    max_buys_in_market: u32,
    last_favored_side: Option<Side>,
    last_fingerprint: Option<PersistedFingerprint>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct PersistedFingerprint {
    side: Side,
    best_ask_cents: i64,
    fair_cents: i64,
    time_left_bucket_s: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct QuoteFingerprint {
    side: Side,
    best_ask_cents: i64,
    fair_cents: i64,
    time_left_bucket_s: i64,
}

fn round_to_cents(x: f64) -> i64 {
    (x * 100.0).round() as i64
}

fn time_left_bucket_30s(tau_s: i64) -> i64 {
    // nearest 30s bucket
    (((tau_s as f64) / 30.0).round() as i64) * 30
}

/// Capital-scaled max BUY fills per market: compute a balance-based cap and clamp it to a
/// realistic range for a 5m market (avoid runaway fill loops).
pub fn max_buys_per_market(available_balance: f64, safety_factor: f64) -> u32 {
    if !(available_balance.is_finite() && safety_factor.is_finite()) {
        return 0;
    }
    if safety_factor <= 0.0 {
        return 0;
    }
    let budget = (available_balance / safety_factor).max(0.0);
    if !(budget > 0.0) {
        return 0;
    }
    // If we can't even cover the first minimum buy, disable trading for this market.
    if budget + 1e-9 < FIRST_BUY_PUSD {
        return 0;
    }
    let raw = 1.0 + 1.0 * budget.sqrt();
    raw.floor().clamp(4.0, 60.0) as u32
}

#[derive(Debug, Clone)]
struct PaperBookMeta {
    tick: f64,
    min_order_shares: f64,
}

fn slug_ts_from_slug(slug: &str) -> Option<i64> {
    slug.split('-').last()?.parse().ok()
}

fn phase4_state_path() -> &'static str {
    "state/phase4_last_market.json"
}

fn load_phase4_state() -> Option<PersistedPhase4State> {
    let path = std::path::Path::new(phase4_state_path());
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice::<PersistedPhase4State>(&bytes).ok()
}

fn save_phase4_state(s: &PersistedPhase4State) {
    let path = std::path::Path::new(phase4_state_path());
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(bytes) = serde_json::to_vec_pretty(s) {
        let dir = path.parent().unwrap_or_else(|| std::path::Path::new("."));
        let tmp = dir.join(format!(
            ".{}.tmp",
            path.file_name().and_then(|s| s.to_str()).unwrap_or("phase4_last_market.json")
        ));
        let _ = std::fs::write(&tmp, &bytes);
        let _ = std::fs::rename(&tmp, path);
    }
}

impl LagArbStrategy {
    pub async fn new(
        config: Config,
        market_manager: std::sync::Arc<MarketManager>,
        clob: ClobClient,
        live_clob: Option<Arc<LiveClob>>,
        spot_rx: broadcast::Receiver<SpotPriceSnapshot>,
        closed_kline_rx: broadcast::Receiver<ClosedKline>,
    ) -> Result<Self, StrategyError> {
        let cfg = StrategyConfig::from(&config);
        let book_rx = market_manager.subscribe_books();
        let market_change_rx = market_manager.subscribe_market_changes();
        let (_tx, best_ask_rx) = broadcast::channel(1);

        // Hard block: never allow paper persistence env var in live mode.
        if !config.paper && std::env::var("PAPER_INVENTORY_PATH").is_ok() {
            return Err(StrategyError::Config(
                "PAPER_INVENTORY_PATH set but live mode requested; refusing to start.".to_string(),
            ));
        }

        let paper_inventory_path = if config.paper {
            let p = std::env::var("PAPER_INVENTORY_PATH")
                .unwrap_or_else(|_| "state/paper_inventory_v1.json".to_string());
            Some(PathBuf::from(p))
        } else {
            None
        };

        let inv = if config.paper {
            match paper_inventory_path.as_ref() {
                Some(p) => inventory_persist::load_inventory_or_backup_and_fresh(p.as_path())
                    .unwrap_or_else(|| InventoryTracker::new_with_free_balance(100.0)),
                None => InventoryTracker::new_with_free_balance(100.0),
            }
        } else {
            let rpc_url = std::env::var("POLY_RPC_URL").map_err(|_| {
                StrategyError::Config(
                    "POLY_RPC_URL must be set in live mode (Polygon JSON-RPC URL for pUSD balance)"
                        .to_string(),
                )
            })?;
            let rpc_url = rpc_url.trim();
            if rpc_url.is_empty() {
                return Err(StrategyError::Config(
                    "POLY_RPC_URL must be set in live mode (Polygon JSON-RPC URL for pUSD balance)"
                        .to_string(),
                ));
            }
            let bal = fetch_pusd_balance(rpc_url, config.safe_address.as_str())
                .await
                .map_err(|e| {
                    StrategyError::Config(format!("pUSD on-chain balance fetch failed: {e:#}"))
                })?;
            if !bal.is_finite() || bal <= 0.0 {
                return Err(StrategyError::Config(format!(
                    "pUSD on-chain balance invalid (must be finite and > 0): {bal}"
                )));
            }
            InventoryTracker::new_with_free_balance(bal)
        };

        let session_start_kill_check_pusd = inv.available_for_kill_check();
        let session_start_realized_pnl_pusd = inv.realized_pnl_pusd();

        let phase5_dir = std::env::var("PHASE5_LOG_DIR").unwrap_or_else(|_| {
            if config.paper {
                "state/logs".to_string()
            } else {
                "state/logs/live".to_string()
            }
        });
        let phase5_base = std::path::PathBuf::from(&phase5_dir);
        let phase5 = Some(Phase5CsvLogger::new(phase5_base.clone()));
        let resolution_audit = Some(ResolutionAuditLogger::new(&phase5_base));
        let (gamma_resolution_tx, gamma_resolution_rx) = tokio::sync::mpsc::unbounded_channel();

        let udp_sock = std::net::UdpSocket::bind("0.0.0.0:0").map_err(|e| {
            StrategyError::Config(format!("udp bind failed: {e}"))
        })?;
        let _ = udp_sock.set_nonblocking(true);

        let mut out = Self {
            cfg,
            state: BotState::Idle,
            stats: TradingStats::default(),
            inv,
            paper_inventory_path,
            paper_dirty: false,
            last_paper_flush: Instant::now(),
            current_market_slug: None,
            max_buys_in_market: 0,
            last_favored_side: None,
            last_fingerprint_up: None,
            last_fingerprint_down: None,
            phase5,
            decision_tick_counter: 0,
            resolution_audit,
            gamma_resolution_tx,
            gamma_resolution_rx,
            session_start_kill_check_pusd,
            session_start_realized_pnl_pusd,
            session_edge_capture_sum: 0.0,
            session_edge_capture_n: 0,
            session_resolved_stake_pusd: 0.0,
            session_resolved_net_pnl_pusd: 0.0,
            market_manager,
            clob,
            live_clob,
            spot_rx,
            book_rx,
            best_ask_rx,
            best_ask_task: None,
            market_change_rx,
            closed_kline_rx,
            paper_book_meta_cache: HashMap::new(),
            slug_condition_ids: HashMap::new(),
            last_mid_price_up: None,
            last_mid_price_down: None,
            last_ask_up: None,
            last_ask_down: None,
            last_ask_size_up: None,
            last_ask_size_down: None,
            last_bid_size_up: None,
            last_bid_size_down: None,
            last_spread_up: None,
            last_spread_down: None,
            last_spot: None,
            last_best_ask_up: None,
            last_best_ask_down: None,
            last_logged_bucket_mismatch: None,
            last_logged_non_tradeable_slug: None,
            last_logged_cap_block: None,
            status: StatusSnapshot {
                coin: config.coin.clone(),
                paper: config.paper,
                ..StatusSnapshot::default()
            },
            log_buffer: RecentLogBuffer::new(20),
            udp_sock,
        };

        if let Some(p) = load_phase4_state() {
            // Only apply if this is clearly the same slug family (basic sanity).
            if p.version == 1 && p.paper_accounting_resets_on_restart {
                out.current_market_slug = Some(p.market_slug.clone());
                out.max_buys_in_market = p.max_buys_in_market;
                out.last_favored_side = p.last_favored_side;
                if let Some(f) = p.last_fingerprint {
                    let fp = QuoteFingerprint {
                        side: f.side,
                        best_ask_cents: f.best_ask_cents,
                        fair_cents: f.fair_cents,
                        time_left_bucket_s: f.time_left_bucket_s,
                    };
                    match fp.side {
                        Side::Up => out.last_fingerprint_up = Some(fp),
                        Side::Down => out.last_fingerprint_down = Some(fp),
                    }
                }
            }
        }

        // Always recompute the per-market BUY cap from the current paper balance.
        // The persisted value can stale to 0 (e.g. snapshot taken when capital was
        // fully tied up in lots) and must not silently suppress execution.
        let safety_factor = safety_factor_from_env();
        let available = out.inv.available();
        out.max_buys_in_market = max_buys_per_market(available, safety_factor);
        out.push_event(format!(
            "Phase4 cap (startup): max_buys_in_market={} (available={:.2} safety_factor={:.2})",
            out.max_buys_in_market, available, safety_factor
        ));

        out.emit_status_udp();
        Ok(out)
    }

    fn emit_status_udp(&self) {
        let Ok(bytes) = bincode::serialize(&self.status) else {
            return;
        };
        let _ = self.udp_sock.send_to(&bytes, STATUS_UDP_ADDR);
    }

    /// After inventory load: REST-fetch Binance klines for stale held positions (`slug_ts` older than 5m).
    pub async fn bootstrap_binance_resolution_backfill(&mut self) {
        let http = reqwest::Client::new();
        let sym = crate::binance::coin_to_stream_symbol(&self.cfg.coin).to_uppercase();
        let now = chrono::Utc::now().timestamp();

        let mut targets: HashSet<String> = self
            .inv
            .held_lots()
            .iter()
            .filter_map(|l| {
                let ts = slug_ts_from_slug(&l.market_slug)?;
                if ts < now - 300 {
                    Some(l.market_slug.clone())
                } else {
                    None
                }
            })
            .collect();

        for p in self.inv.pending_binance_resolution().to_vec() {
            if p.slug_ts_secs < now - 300 {
                targets.insert(p.market_slug.clone());
            }
        }

        for slug in targets {
            let Some(ts) = slug_ts_from_slug(&slug) else {
                continue;
            };
            if ts >= now - 300 {
                continue;
            }
            let start_ms = (ts as u64).saturating_mul(1000);
            let mut last_err: Option<String> = None;
            let mut ok = false;
            for attempt in 0_u32..5 {
                match fetch_binance_kline_rest(&http, &sym, "5m", start_ms).await {
                    Ok((open, close)) => {
                        let _ = self
                            .on_closed_kline(ClosedKline {
                                start_ms,
                                open,
                                close,
                            })
                            .await;
                        ok = true;
                        break;
                    }
                    Err(e) => {
                        last_err = Some(e);
                        tokio::time::sleep(Duration::from_millis(200 * 2_u64.pow(attempt))).await;
                    }
                }
            }
            if !ok {
                let msg = last_err.unwrap_or_else(|| "unknown".to_string());
                eprintln!(
                    "WARN: Binance REST kline backfill failed for slug={} after 5 attempts: {}; marking RESOLUTION_PENDING",
                    slug, msg
                );
                self.inv.push_pending_binance_resolution(slug, ts);
                self.mark_paper_dirty();
            }
        }
        let _ = self.flush_paper_if_due_best_effort();

        // Best-effort runtime telemetry: realized BTC vol sanity-check.
        if self.cfg.coin.eq_ignore_ascii_case("BTC") {
            self.telemetry_check_btc_realized_vol_24h().await;
        }
    }

    async fn telemetry_check_btc_realized_vol_24h(&mut self) {
        const EXPECTED_SIGMA_BPS_PER_SQRT_S: f64 = 0.581;
        const WINDOW_S: u64 = 24 * 60 * 60;
        const INTERVAL_S: f64 = 300.0; // 5m

        let http = reqwest::Client::new();
        let sym = crate::binance::coin_to_stream_symbol("BTC").to_uppercase();

        let end_ms = now_ms();
        let start_ms = end_ms.saturating_sub(WINDOW_S.saturating_mul(1000));

        // 24h of 5m candles = 288. Add 1 so we can form ~288 returns.
        let klines = match fetch_binance_klines_rest(&http, &sym, "5m", start_ms, 289).await {
            Ok(v) => v,
            Err(e) => {
                self.push_event(format!("WARN telemetry: BTC realized vol fetch failed: {e}"));
                self.status.recent_events = self.log_buffer.snapshot();
                self.emit_status_udp();
                return;
            }
        };

        if klines.len() < 3 {
            self.push_event(format!(
                "WARN telemetry: BTC realized vol needs >=3 klines, got {}",
                klines.len()
            ));
            self.status.recent_events = self.log_buffer.snapshot();
            self.emit_status_udp();
            return;
        }

        // Use close-to-close log returns; estimate per-second sigma from quadratic variation.
        let mut sum_sq: f64 = 0.0;
        let mut n_ret: u64 = 0;
        let mut prev_close: Option<f64> = None;
        for (_open, close) in klines {
            if let Some(pc) = prev_close {
                if close > 0.0 && pc > 0.0 {
                    let r = (close / pc).ln();
                    sum_sq += r * r;
                    n_ret += 1;
                }
            }
            prev_close = Some(close);
        }

        if n_ret < 2 || !(sum_sq.is_finite() && sum_sq >= 0.0) {
            self.push_event("WARN telemetry: BTC realized vol could not be computed".to_string());
            self.status.recent_events = self.log_buffer.snapshot();
            self.emit_status_udp();
            return;
        }

        let total_dt_s = INTERVAL_S * (n_ret as f64);
        if !(total_dt_s > 0.0) {
            return;
        }
        let sigma_per_sqrt_s = (sum_sq / total_dt_s).sqrt();
        let sigma_bps_per_sqrt_s = 10_000.0 * sigma_per_sqrt_s;
        let ratio = sigma_bps_per_sqrt_s / EXPECTED_SIGMA_BPS_PER_SQRT_S;

        let msg = if ratio > 2.0 || ratio < 0.5 {
            format!(
                "ALERT telemetry: BTC realized vol 24h = {:.3} bps/√s (ratio {:.2}x vs {:.3})",
                sigma_bps_per_sqrt_s, ratio, EXPECTED_SIGMA_BPS_PER_SQRT_S
            )
        } else {
            format!(
                "telemetry: BTC realized vol 24h = {:.3} bps/√s (ratio {:.2}x vs {:.3})",
                sigma_bps_per_sqrt_s, ratio, EXPECTED_SIGMA_BPS_PER_SQRT_S
            )
        };

        if ratio > 2.0 || ratio < 0.5 {
            eprintln!("{msg}");
        }
        self.push_event(msg);
        self.status.recent_events = self.log_buffer.snapshot();
        self.emit_status_udp();
    }

    fn apply_resolution_summary(&mut self, summary: ResolutionSummary) {
        let closed_lots = summary
            .resolved_winner_lots
            .saturating_add(summary.resolved_loser_lots);
        self.stats.trades_closed = self.stats.trades_closed.saturating_add(closed_lots);
        self.stats.winning_trades = self
            .stats
            .winning_trades
            .saturating_add(summary.resolved_winner_lots);
        self.stats.losing_trades = self
            .stats
            .losing_trades
            .saturating_add(summary.resolved_loser_lots);
        self.session_resolved_stake_pusd += summary.resolved_total_basis_pusd;
        self.session_resolved_net_pnl_pusd += summary.resolved_expected_net_pnl_pusd;
    }

    async fn on_closed_kline(&mut self, k: ClosedKline) -> Result<(), StrategyError> {
        let slug_ts_secs = (k.start_ms / 1000) as i64;
        let mut slugs: HashSet<String> = self
            .inv
            .held_lots()
            .iter()
            .filter(|l| slug_ts_from_slug(&l.market_slug) == Some(slug_ts_secs))
            .map(|l| l.market_slug.clone())
            .collect();

        for p in self.inv.pending_binance_resolution().to_vec() {
            if p.slug_ts_secs == slug_ts_secs {
                slugs.insert(p.market_slug.clone());
            }
        }

        for slug in slugs {
            let resolved = if k.close >= k.open {
                Side::Up
            } else {
                Side::Down
            };
            let clock = SystemClock;
            let summary = self
                .inv
                .mark_market_resolved(
                    &slug,
                    resolved,
                    &clock,
                    REDEMPTION_DELAY,
                    None,
                    None,
                )
                .map_err(|e| StrategyError::ExecutionFailed(e.to_string()))?;
            self.apply_resolution_summary(summary);

            if !self.cfg.paper && summary.resolved_winner_lots > 0 {
                match self.slug_condition_ids.get(&slug) {
                    Some(cid) => {
                        let line = format!("{cid},false\n");
                        match std::fs::OpenOptions::new()
                            .append(true)
                            .create(true)
                            .open("state/redeem_queue.txt")
                        {
                            Ok(mut f) => {
                                if let Err(e) = f.write_all(line.as_bytes()) {
                                    self.push_event(format!("[REDEEMER] ERROR: queue write failed for {}: {}", slug, e));
                                } else {
                                    self.push_event(format!("[REDEEMER] Queued condition_id={} for slug={}", cid, slug));
                                }
                            }
                            Err(e) => {
                                self.push_event(format!("[REDEEMER] ERROR: could not open redeem_queue.txt: {}", e));
                            }
                        }
                    }
                    None => {
                        self.push_event(format!(
                            "[REDEEMER] WARN: no condition_id cached for slug={} — redeemer not triggered, redeem manually",
                            slug
                        ));
                    }
                }
            }

            if let Some(ref mut audit) = self.resolution_audit {
                audit.log_row_best_effort(&ResolutionAuditRow {
                    timestamp_ms: now_ms(),
                    market_slug: slug.clone(),
                    provisional_side: format!("{:?}", resolved),
                    gamma_side: None,
                    resolved_via: ResolvedVia::ProvisionalKline,
                    notes: "Immediate credit at Binance 5m candle close (provisional)."
                        .to_string(),
                });
            }

            let gamma = self.market_manager.gamma_client();
            let tx = self.gamma_resolution_tx.clone();
            Self::spawn_gamma_confirmation_poll(gamma, slug.clone(), resolved, tx);

            self.paper_book_meta_cache.remove(&slug);
            self.mark_paper_dirty();
        }

        let _ = self.flush_paper_if_due_best_effort();
        self.sync_status(None).await;
        Ok(())
    }

    fn spawn_gamma_confirmation_poll(
        gamma: crate::polymarket::GammaClient,
        slug: String,
        provisional: Side,
        tx: tokio::sync::mpsc::UnboundedSender<GammaResolutionNotice>,
    ) {
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            let polled = gamma.get_market_by_slug(&slug).await;
            let notice = match polled {
                Ok(Some(m)) => {
                    let gamma_lbl = crate::polymarket::try_resolved_up_down(&m);
                    let gamma_side_opt = gamma_lbl.and_then(|s| match s {
                        "Up" => Some(Side::Up),
                        "Down" => Some(Side::Down),
                        _ => None,
                    });
                    let (resolved_via, note) = match gamma_side_opt {
                        None => (
                            ResolvedVia::ProvisionalKline,
                            "Gamma outcome not decisive at confirmation poll (still settling)."
                                .to_string(),
                        ),
                        Some(g) if g == provisional => (
                            ResolvedVia::ConfirmedGamma,
                            "Gamma agrees with provisional Binance kline settlement.".to_string(),
                        ),
                        Some(g) => {
                            // TODO: If we ever observe Gamma disagreeing with kline >0.1% of the time, revisit this and consider Gamma-only with delayed crediting.
                            (
                                ResolvedVia::CorrectedGamma,
                                format!(
                                    "DISCREPANCY: provisional={provisional:?} gamma oracle={g:?} — automated inventory reversal not implemented; reconcile manually."
                                ),
                            )
                        }
                    };
                    GammaResolutionNotice {
                        slug,
                        provisional,
                        gamma_side_opt,
                        resolved_via,
                        note,
                    }
                }
                Ok(None) => GammaResolutionNotice {
                    slug,
                    provisional,
                    gamma_side_opt: None,
                    resolved_via: ResolvedVia::ProvisionalKline,
                    note: "Gamma GET returned 404 at confirmation poll.".to_string(),
                },
                Err(e) => GammaResolutionNotice {
                    slug,
                    provisional,
                    gamma_side_opt: None,
                    resolved_via: ResolvedVia::ProvisionalKline,
                    note: format!("Gamma confirmation poll error: {e}"),
                },
            };
            let _ = tx.send(notice);
        });
    }

    async fn handle_gamma_resolution_note(
        &mut self,
        note: GammaResolutionNotice,
    ) -> Result<(), StrategyError> {
        if let Some(ref mut audit) = self.resolution_audit {
            audit.log_row_best_effort(&ResolutionAuditRow {
                timestamp_ms: now_ms(),
                market_slug: note.slug.clone(),
                provisional_side: format!("{:?}", note.provisional),
                gamma_side: note.gamma_side_opt.map(|s| format!("{s:?}")),
                resolved_via: note.resolved_via,
                notes: note.note.clone(),
            });
        }
        let prefix = match note.resolved_via {
            ResolvedVia::CorrectedGamma => "CRITICAL ",
            _ => "",
        };
        self.push_event(format!(
            "{}Gamma confirm slug={} provisional={:?} gamma={:?}: {}",
            prefix,
            note.slug,
            note.provisional,
            note.gamma_side_opt,
            note.note
        ));
        self.sync_status(None).await;
        Ok(())
    }

    pub async fn run(&mut self) -> Result<(), StrategyError> {
        self.sync_status(None).await;

        // Build initial best-ask feed for current market if available.
        if let Ok(m) = self.current_market().await {
            self.rebuild_best_ask_feed(&m);
            // Yield so the BestAskFeed task spawned above can subscribe to book_tx
            // before we replay the cached snapshots through it.
            tokio::task::yield_now().await;
            // Re-broadcast cached orderbook snapshots for both tokens. This ensures
            // book_rx (on_book) and the BestAskFeed task (on_best_ask) both receive
            // the initial state without waiting for the next WS price_change event.
            if let Some(up_id) = m.up_token().map(|s| s.to_string()) {
                if let Some(snap) = self.market_manager.current_orderbook(&up_id) {
                    let _ = self.market_manager.book_tx.send(snap);
                }
            }
            if let Some(down_id) = m.down_token().map(|s| s.to_string()) {
                if let Some(snap) = self.market_manager.current_orderbook(&down_id) {
                    let _ = self.market_manager.book_tx.send(snap);
                }
            }
        }

        self.cache_condition_id_for_current_market().await;

        let mut vol_interval = tokio::time::interval(Duration::from_secs(60 * 60));
        let mut redeemer_poll_interval = tokio::time::interval(Duration::from_secs(10));

        loop {
            tokio::select! {
                _ = redeemer_poll_interval.tick(), if !self.cfg.paper => {
                    self.poll_redeemer_confirmations().await?;
                }
                _ = vol_interval.tick(), if self.cfg.coin.eq_ignore_ascii_case("BTC") => {
                    self.telemetry_check_btc_realized_vol_24h().await;
                }
                recv = self.spot_rx.recv() => {
                    match &recv {
                        Ok(_) => {}
                        Err(e) => {
                            match e {
                                broadcast::error::RecvError::Lagged(_n) => {}
                                broadcast::error::RecvError::Closed => {
                                    eprintln!("ERROR [run] spot_rx closed — Binance feed task died");
                                }
                            }
                        }
                    }
                    if let Ok(snap) = recv {
                        self.on_spot(snap).await?;
                    }
                }
                recv = self.best_ask_rx.recv() => {
                    if let Ok(snap) = recv {
                        self.on_best_ask(snap).await?;
                    } else if let Err(broadcast::error::RecvError::Closed) = recv {
                        eprintln!("ERROR [run] best_ask_rx closed — BestAskFeed task died");
                    }
                }
                recv = self.book_rx.recv() => {
                    if let Ok(snapshot) = recv {
                        self.on_book(snapshot).await?;
                    } else if let Err(broadcast::error::RecvError::Closed) = recv {
                        eprintln!("ERROR [run] book_rx closed — MarketWebSocket task died");
                    }
                }
                recv = self.market_change_rx.recv() => {
                    if let Ok((old_slug, new_slug)) = recv {
                        self.on_market_change(&old_slug, &new_slug).await?;
                    } else if let Err(broadcast::error::RecvError::Closed) = recv {
                        eprintln!("ERROR [run] market_change_rx closed — Polymarket market-change broadcast died");
                    }
                }
                recv = self.closed_kline_rx.recv() => {
                    if let Ok(k) = recv {
                        self.on_closed_kline(k).await?;
                    } else if let Err(broadcast::error::RecvError::Closed) = recv {
                        eprintln!("ERROR [run] closed_kline_rx closed — Binance closed-kline feed task died");
                    }
                }
                note = self.gamma_resolution_rx.recv() => {
                    if let Some(n) = note {
                        self.handle_gamma_resolution_note(n).await?;
                    }
                }
            }
        }
    }

    pub fn shutdown(&mut self) {
        // Synchronous final flush: avoid losing the debounce window on Ctrl+C / SIGTERM.
        let _ = self.flush_paper_now_best_effort();
    }

    async fn cache_condition_id_for_current_market(&mut self) {
        if let Some(m) = self.market_manager.current_market().await {
            if let Some(cid) = m.condition_id {
                self.slug_condition_ids.insert(m.slug, cid);
            }
        }
    }

    async fn current_market(&self) -> Result<MarketInfo, StrategyError> {
        match self.market_manager.current_market().await {
            Some(m) => Ok(m),
            None => Err(StrategyError::NoActiveMarket),
        }
    }

    async fn on_market_change(&mut self, old_slug: &str, new_slug: &str) -> Result<(), StrategyError> {
        self.cache_condition_id_for_current_market().await;

        self.push_event(format!("Market changed: {} -> {}", old_slug, new_slug));

        // Reset per-market state on change.
        self.current_market_slug = Some(new_slug.to_string());
        self.last_fingerprint_up = None;
        self.last_fingerprint_down = None;
        self.last_favored_side = None;

        // Recompute scaled cap (paper inventory balance is the source of truth in paper mode).
        let safety_factor = safety_factor_from_env();
        self.max_buys_in_market = max_buys_per_market(self.inv.available(), safety_factor);
        self.push_event(format!(
            "Phase4 cap: max_buys_in_market={} (available={:.2} safety_factor={:.2})",
            self.max_buys_in_market,
            self.inv.available(),
            safety_factor
        ));

        save_phase4_state(&PersistedPhase4State {
            version: 1,
            paper_accounting_resets_on_restart: true,
            market_slug: new_slug.to_string(),
            max_buys_in_market: self.max_buys_in_market,
            last_favored_side: self.last_favored_side,
            last_fingerprint: None,
        });

        self.paper_book_meta_cache.remove(old_slug);

        if let Ok(m) = self.current_market().await {
            self.rebuild_best_ask_feed(&m);
            // Yield so the BestAskFeed task spawned above can subscribe to book_tx
            // before we replay the cached snapshots through it.
            tokio::task::yield_now().await;
            // Re-broadcast cached orderbook snapshots for both tokens so on_book and
            // the BestAskFeed task both receive initial state for the new market
            // without waiting for the next WS price_change event.
            if let Some(up_id) = m.up_token().map(|s| s.to_string()) {
                if let Some(snap) = self.market_manager.current_orderbook(&up_id) {
                    let _ = self.market_manager.book_tx.send(snap);
                }
            }
            if let Some(down_id) = m.down_token().map(|s| s.to_string()) {
                if let Some(snap) = self.market_manager.current_orderbook(&down_id) {
                    let _ = self.market_manager.book_tx.send(snap);
                }
            }
        }

        // Pre-warm token metadata cache for the new market's token IDs (fire-and-forget).
        // Removes the ~20ms tick-size + neg-risk preflight from the first order's critical path.
        if let Some(lc) = self.live_clob.clone() {
            if let Some(m) = self.market_manager.current_market().await {
                for token_id in m.token_ids.values().cloned() {
                    let lc = Arc::clone(&lc);
                    tokio::spawn(async move {
                        lc.prefetch_token_meta(token_id).await;
                    });
                }
            }
        }
        self.sync_status(None).await;
        Ok(())
    }

    // (Resolution is handled by InventoryTracker + on_market_change; no network calls.)

    fn rebuild_best_ask_feed(&mut self, market: &MarketInfo) {
        if let Some(handle) = self.best_ask_task.take() {
            handle.abort();
        }

        let Some(yes) = market.up_token() else {
            return;
        };
        let Some(no) = market.down_token() else {
            return;
        };

        let (feed, rx) = BestAskFeed::new(yes.to_string(), no.to_string());
        let handle = feed.start(self.market_manager.subscribe_books());

        self.best_ask_rx = rx;
        self.best_ask_task = Some(handle);
        self.last_best_ask_up = None;
        self.last_best_ask_down = None;
    }

    async fn on_spot(&mut self, snap: SpotPriceSnapshot) -> Result<(), StrategyError> {
        self.last_spot = Some(snap);
        self.update_binance_display(snap.last_price).await;
        let res = self.try_trade().await;
        let _ = self.flush_paper_if_due_best_effort();
        self.sync_status(Some(snap.last_price)).await;
        res
    }

    async fn on_best_ask(&mut self, snap: BestAskSnapshot) -> Result<(), StrategyError> {
        match snap.side {
            UpDownSide::Up => self.last_best_ask_up = Some(snap),
            UpDownSide::Down => self.last_best_ask_down = Some(snap),
        }
        let res = self.try_trade().await;
        let _ = self.flush_paper_if_due_best_effort();
        res
    }

    async fn on_book(&mut self, snapshot: Arc<OrderbookSnapshot>) -> Result<(), StrategyError> {
        let mid = snapshot.mid_price();
        if !(mid > 0.0 && mid < 1.0) {
            return Ok(());
        }

        let market = match self.market_manager.current_market().await {
            Some(m) => m,
            None => return Ok(()),
        };

        let best_bid = snapshot.bids.first().map(|b| b.price).unwrap_or(0.0);
        let best_ask = snapshot.asks.first().map(|a| a.price).unwrap_or(0.0);
        let spread = if best_bid > 0.0 && best_ask > 0.0 { best_ask - best_bid } else { 0.0 };

        if Some(snapshot.asset_id.as_str()) == market.up_token() {
            self.last_mid_price_up = Some(mid);
            self.last_ask_up = if best_ask > 0.0 { Some(best_ask) } else { None };
            self.last_spread_up = Some(spread);
            self.last_ask_size_up = snapshot.asks.first().map(|a| a.size);
            self.last_bid_size_up = snapshot.bids.first().map(|b| b.size);
        } else if Some(snapshot.asset_id.as_str()) == market.down_token() {
            self.last_mid_price_down = Some(mid);
            self.last_ask_down = if best_ask > 0.0 { Some(best_ask) } else { None };
            self.last_spread_down = Some(spread);
            self.last_ask_size_down = snapshot.asks.first().map(|a| a.size);
            self.last_bid_size_down = snapshot.bids.first().map(|b| b.size);
        }

        self.update_orderbook_view(&snapshot, mid).await;
        self.sync_status(Some(mid)).await;
        Ok(())
    }

    async fn try_trade(&mut self) -> Result<(), StrategyError> {
    // Tick redemption state machine (paper mode).
    if self.cfg.paper {
        let clock = SystemClock;
        let redeemed = self
            .inv
            .tick_redemptions(&clock)
            .map_err(|e| StrategyError::ExecutionFailed(e.to_string()))?;
        self.mark_paper_dirty();
        if redeemed > 0 {
            // Irreversible free-balance change: flush immediately.
            let _ = self.flush_paper_now_best_effort();
        }
    }

        let Some(spot) = self.last_spot else {
            return Ok(());
        };

        let market = self.current_market().await?;

        let now_ms = now_ms();

        // Time-left / tau gate.
        let end_ts = match market.end_timestamp() {
            Some(t) => t,
            None => return Ok(()),
        };
        let now_s = chrono::Utc::now().timestamp();
        let tau_s_i64 = end_ts - now_s;
        // Skip ended/invalid windows.
        if tau_s_i64 <= 0 {
            return Ok(());
        }
        // "First 60 seconds no trades": when τ is still near the full window length,
        // we are early in the window and should not trade yet.
        if tau_s_i64 > TAU_MAX_S {
            return Ok(());
        }
        let decision_tick_id = self.decision_tick_counter;
        self.decision_tick_counter = self.decision_tick_counter.wrapping_add(1);

        // Per-market cap gate (buy_count derived from inventory). Computed BEFORE
        // eval_signal so pace-aware edge uses the current spend curve.
        let buy_count = self.inv.count_buys_for_market(&market.slug);
        let cap_blocked = self.max_buys_in_market == 0 || buy_count >= self.max_buys_in_market;

        let edge_gate = EdgeGateParams {
            edge_floor: self.cfg.edge_floor,
            pace_slope: self.cfg.pace_edge_slope,
            pace_r_normal: self.cfg.pace_r_normal,
            pace_r_boost: self.cfg.pace_r_boost,
            buy_count,
            max_buys: self.max_buys_in_market,
        };

        let eval_res = eval_signal(
            &market.slug,
            market.slug_timestamp(),
            &spot,
            self.last_best_ask_up.as_ref(),
            self.last_best_ask_down.as_ref(),
            tau_s_i64,
            now_ms,
            edge_gate,
        );

        self.log_phase5_tick_best_effort(
            decision_tick_id,
            &market,
            &spot,
            tau_s_i64,
            now_ms,
            eval_res.as_ref().ok(),
            eval_res.as_ref().err(),
            cap_blocked,
        );

        let eval = match eval_res {
            Ok(v) => v,
            Err(GateFail::NonTradeableSlug) => {
                if self.last_logged_non_tradeable_slug.as_deref() != Some(market.slug.as_str()) {
                    self.push_event(format!(
                        "Gate: non-tradeable market slug {} (expected prefix {})",
                        market.slug, BTC_5M_SLUG_PREFIX
                    ));
                    self.last_logged_non_tradeable_slug = Some(market.slug.clone());
                }
                return Ok(());
            }
            Err(GateFail::BucketMismatch { slug_ts: _, kline_start_ms }) => {
                let key = (market.slug.clone(), kline_start_ms);
                if self.last_logged_bucket_mismatch.as_ref() != Some(&key) {
                    self.push_event(format!(
                        "Gate: window mismatch (market_slug_ts={:?} spot_kline_start_ms={}); will not trade until aligned",
                        market.slug_timestamp(), kline_start_ms
                    ));
                    self.last_logged_bucket_mismatch = Some(key);
                }
                return Ok(());
            }
            Err(_) => return Ok(()),
        };

        // No single-position rail in Phase 4: hold-to-resolution is enforced by BUY-only invariants.

        if cap_blocked {
            // Throttle: only emit a recent-events line when (slug, buy_count, cap) changes.
            let key = (market.slug.clone(), buy_count, self.max_buys_in_market);
            if self.last_logged_cap_block.as_ref() != Some(&key) {
                let safety_factor = safety_factor_from_env();
                self.push_event(format!(
                    "Cap blocked: market_slug={} max_buys_in_market={} buy_count={} available={:.2} safety_factor={:.2}",
                    market.slug,
                    self.max_buys_in_market,
                    buy_count,
                    self.inv.available(),
                    safety_factor,
                ));
                self.last_logged_cap_block = Some(key);
            }
            return Ok(());
        }

        // De-dup fingerprint: cents rounding for prices, 30s buckets for time-left.
        let fp = QuoteFingerprint {
            side: eval.favored_side,
            best_ask_cents: round_to_cents(eval.best_ask),
            fair_cents: round_to_cents(eval.fair_price),
            time_left_bucket_s: time_left_bucket_30s(tau_s_i64),
        };
        // Favored flip: reset per-side fingerprint but keep shared buy_count/cap.
        if let Some(prev) = self.last_favored_side {
            if prev != fp.side {
                match fp.side {
                    Side::Up => self.last_fingerprint_up = None,
                    Side::Down => self.last_fingerprint_down = None,
                }
            }
        }

        match fp.side {
            Side::Up => {
                if self.last_fingerprint_up == Some(fp) {
                    return Ok(());
                }
            }
            Side::Down => {
                if self.last_fingerprint_down == Some(fp) {
                    return Ok(());
                }
            }
        }

        self.push_event(format!(
            "Signal: favored={:?} drift_bps={:.3} tau_s={} ask={:.4} fair={:.4} edge={:.4} (ref_edge_floor={:.4})",
            eval.favored_side,
            spot.drift_bps,
            tau_s_i64,
            eval.best_ask,
            eval.fair_price,
            eval.edge,
            self.cfg.edge_floor
        ));

        match self
            .execute_buy(
                decision_tick_id,
                eval.favored_side,
                &market,
                eval.best_ask,
                eval.edge,
            )
            .await
        {
            Ok(Some(_p)) => {}
            Ok(None) => {}
            Err(e) => self.push_event(format!("Buy failed: {e}")),
        }

        self.last_favored_side = Some(eval.favored_side);
        match fp.side {
            Side::Up => self.last_fingerprint_up = Some(fp),
            Side::Down => self.last_fingerprint_down = Some(fp),
        }

        if let Some(slug) = self.current_market_slug.clone().or(Some(market.slug.clone())) {
            save_phase4_state(&PersistedPhase4State {
                version: 1,
                paper_accounting_resets_on_restart: true,
                market_slug: slug,
                max_buys_in_market: self.max_buys_in_market,
                last_favored_side: self.last_favored_side,
                last_fingerprint: Some(PersistedFingerprint {
                    side: fp.side,
                    best_ask_cents: fp.best_ask_cents,
                    fair_cents: fp.fair_cents,
                    time_left_bucket_s: fp.time_left_bucket_s,
                }),
            });
        }

        Ok(())
    }

    async fn execute_buy(
        &mut self,
        decision_tick_id: u64,
        side: Side,
        market: &MarketInfo,
        best_ask: f64,
        signal_edge: f64,
    ) -> Result<Option<Position>, StrategyError> {
        let token_id = match side {
            Side::Up => market.up_token(),
            Side::Down => market.down_token(),
        }
        .ok_or_else(|| StrategyError::ExecutionFailed("missing token id for side".to_string()))?;

        let price = best_ask;

        let _spread = match side {
            Side::Up => self.last_spread_up,
            Side::Down => self.last_spread_down,
        }
        .unwrap_or(0.0);

        let mut target_net_shares = MIN_TARGET_NET_SHARES;
        let mut paper_meta: Option<PaperBookMeta> = None;

        if self.cfg.paper {
            let meta = if let Some(cached) = self.paper_book_meta_cache.get(&market.slug) {
                cached.clone()
            } else {
                let ob = self
                    .clob
                    .get_order_book(token_id)
                    .await
                    .map_err(|e| StrategyError::ExecutionFailed(e.to_string()))?;
                let tick_s = ob.tick_size_or_default();
                let tick: f64 = tick_s
                    .parse()
                    .map_err(|_| StrategyError::ExecutionFailed("tick parse".to_string()))?;
                let Some(min_order_shares) = ob.min_order_size else {
                    eprintln!(
                        "WARN: CLOB missing min_order_size for token {}; skipping paper order until fixed",
                        token_id
                    );
                    self.log_phase5_order_best_effort(Phase5OrderRow {
                        timestamp_ms: now_ms(),
                        decision_tick_id,
                        market_slug: market.slug.clone(),
                        side: format!("{:?}", side),
                        order_id: None,
                        notional_pusd: 0.0,
                        submitted_price: price,
                        expected_fill_price: best_ask,
                        actual_fill_price: None,
                        slippage_bps: None,
                        levels_consumed: None,
                        size_shares: 0.0,
                        latency_submit_to_ack_ms: None,
                        latency_http_rtt_ms: None,
                        response_status: "skipped".to_string(),
                        error_class: ErrorClass::Rejected,
                        error: Some("MISSING_CLOB_MIN_ORDER_SIZE".to_string()),
                    });
                    return Ok(None);
                };
                let pm = PaperBookMeta {
                    tick,
                    min_order_shares,
                };
                self.paper_book_meta_cache
                    .insert(market.slug.clone(), pm.clone());
                pm
            };
            target_net_shares = target_net_shares.max(meta.min_order_shares);
            paper_meta = Some(meta);
        }

        let required_notional =
            sizing::required_collateral_for_target_net_shares(target_net_shares, price).ok_or_else(
                || StrategyError::ExecutionFailed("could not compute required notional".to_string()),
            )?;
        let notional = required_notional;
        // Balance-aware per-fill cap: never allow one fill to exceed 10% of free balance,
        // and always clamp to a sane hard range.
        let free_balance = self.inv.free_balance();
        let abs_cap = (free_balance * 0.10).clamp(7.0, MAX_NOTIONAL_PER_TRADE_PUSD);
        if notional > abs_cap + 1e-9 {
            self.log_phase5_order_best_effort(Phase5OrderRow {
                timestamp_ms: now_ms(),
                decision_tick_id,
                market_slug: market.slug.clone(),
                side: format!("{:?}", side),
                order_id: None,
                notional_pusd: notional,
                submitted_price: price,
                expected_fill_price: best_ask,
                actual_fill_price: None,
                slippage_bps: None,
                levels_consumed: None,
                size_shares: 0.0,
                latency_submit_to_ack_ms: None,
                latency_http_rtt_ms: None,
                response_status: "skipped".to_string(),
                error_class: ErrorClass::Rejected,
                error: Some(format!(
                    "MIN_SIZE_NOTIONAL_ABOVE_CAP (need={:.4} cap={:.4} free={:.4})",
                    notional, abs_cap, free_balance
                )),
            });
            return Ok(None);
        }

        self.inv
            .reserve(notional)
            .map_err(|e| StrategyError::ExecutionFailed(e.to_string()))?;
        self.mark_paper_dirty();

        if self.cfg.paper {
            let meta = paper_meta.expect("paper metadata must be loaded before reserve");

            let tick_inv = 1.0 / meta.tick;
            let on_grid = best_ask * tick_inv;
            if (on_grid.round() - on_grid).abs() > 1e-6 {
                self.inv.release(notional);
                self.mark_paper_dirty();
                self.log_phase5_order_best_effort(Phase5OrderRow {
                    timestamp_ms: now_ms(),
                    decision_tick_id,
                    market_slug: market.slug.clone(),
                    side: format!("{:?}", side),
                    order_id: None,
                    notional_pusd: notional,
                    submitted_price: price,
                    expected_fill_price: best_ask,
                    actual_fill_price: None,
                    slippage_bps: None,
                    levels_consumed: None,
                    size_shares: 0.0,
                    latency_submit_to_ack_ms: None,
                    latency_http_rtt_ms: None,
                    response_status: "skipped".to_string(),
                    error_class: ErrorClass::Rejected,
                    error: Some("INVALID_ORDER_MIN_TICK_SIZE".to_string()),
                });
                return Ok(None);
            }

            let walk = if let Some(snap) = self.market_manager.current_orderbook(token_id) {
                if snap.asks.is_empty() {
                    walk_book_for_fak_buy(
                        &[OrderbookLevel {
                            price: best_ask,
                            size: 1e12,
                        }],
                        best_ask,
                        notional,
                    )
                } else {
                    walk_book_for_fak_buy(&snap.asks, best_ask, notional)
                }
            } else {
                eprintln!(
                    "WARN: walk simulation degraded for fill on {}; book lock contended",
                    market.slug
                );
                walk_book_for_fak_buy(
                    &[OrderbookLevel {
                        price: best_ask,
                        size: 1e12,
                    }],
                    best_ask,
                    notional,
                )
            };

            let vwap_price = walk.vwap_price;
            let spent_pusd = walk.spent_pusd;
            let levels_consumed = walk.levels_consumed;

            let (net_shares, fee_shares) = sizing::collateral_to_shares(spent_pusd, vwap_price);

            if walk.gross_shares <= 0.0 || net_shares <= 0.0 {
                self.inv.release(notional);
                self.mark_paper_dirty();
                self.log_phase5_order_best_effort(Phase5OrderRow {
                    timestamp_ms: now_ms(),
                    decision_tick_id,
                    market_slug: market.slug.clone(),
                    side: format!("{:?}", side),
                    order_id: None,
                    notional_pusd: notional,
                    submitted_price: price,
                    expected_fill_price: best_ask,
                    actual_fill_price: None,
                    slippage_bps: None,
                    levels_consumed: Some(levels_consumed),
                    size_shares: net_shares,
                    latency_submit_to_ack_ms: None,
                    latency_http_rtt_ms: None,
                    response_status: "skipped".to_string(),
                    error_class: ErrorClass::Rejected,
                    error: Some("LiquidityExhausted".to_string()),
                });
                return Ok(None);
            }

            if net_shares > 30.0 || price < 0.05 {
                self.inv.release(notional);
                self.mark_paper_dirty();
                self.log_phase5_order_best_effort(Phase5OrderRow {
                    timestamp_ms: now_ms(),
                    decision_tick_id,
                    market_slug: market.slug.clone(),
                    side: format!("{:?}", side),
                    order_id: None,
                    notional_pusd: notional,
                    submitted_price: price,
                    expected_fill_price: best_ask,
                    actual_fill_price: None,
                    slippage_bps: None,
                    levels_consumed: Some(levels_consumed),
                    size_shares: net_shares,
                    latency_submit_to_ack_ms: None,
                    latency_http_rtt_ms: None,
                    response_status: "skipped".to_string(),
                    error_class: ErrorClass::Rejected,
                    error: Some("share_cap".to_string()),
                });
                return Ok(None);
            }

            if net_shares + 1e-9 < meta.min_order_shares {
                self.inv.release(notional);
                self.mark_paper_dirty();
                self.log_phase5_order_best_effort(Phase5OrderRow {
                    timestamp_ms: now_ms(),
                    decision_tick_id,
                    market_slug: market.slug.clone(),
                    side: format!("{:?}", side),
                    order_id: None,
                    notional_pusd: notional,
                    submitted_price: price,
                    expected_fill_price: best_ask,
                    actual_fill_price: None,
                    slippage_bps: None,
                    levels_consumed: Some(levels_consumed),
                    size_shares: net_shares,
                    latency_submit_to_ack_ms: None,
                    latency_http_rtt_ms: None,
                    response_status: "skipped".to_string(),
                    error_class: ErrorClass::Rejected,
                    error: Some("INVALID_ORDER_MIN_SIZE".to_string()),
                });
                return Ok(None);
            }

            let clock = SystemClock;
            let lot = self
                .inv
                .commit_partial_fill(
                    notional,
                    spent_pusd,
                    net_shares,
                    fee_shares,
                    vwap_price,
                    &market.slug,
                    side,
                    token_id.to_string(),
                    &clock,
                )
                .map_err(|e| StrategyError::ExecutionFailed(e.to_string()))?;

            self.mark_paper_dirty();
            let _ = self.flush_paper_now_best_effort();

            let fill_price = lot.entry_price;
            let position = Position {
                side: side.clone(),
                token_id: token_id.to_string(),
                market_slug: market.slug.clone(),
                entry_price: fill_price,
                shares: lot.net_shares,
                cost_basis_pusd: lot.cost_basis_pusd,
                opened_at: Instant::now(),
            };

            self.stats.record_open();
            if signal_edge.is_finite() {
                self.session_edge_capture_sum += signal_edge;
                self.session_edge_capture_n += 1;
            }
            self.state = BotState::ActiveMarket {
                slug: market.slug.clone(),
            };

            let slip_bps = if best_ask.abs() > 1e-12 {
                Some(10_000.0 * (vwap_price - best_ask) / best_ask)
            } else {
                None
            };

            self.log_phase5_order_best_effort(Phase5OrderRow {
                timestamp_ms: now_ms(),
                decision_tick_id,
                market_slug: market.slug.clone(),
                side: format!("{:?}", side),
                order_id: None,
                notional_pusd: notional,
                submitted_price: price,
                expected_fill_price: best_ask,
                actual_fill_price: Some(vwap_price),
                slippage_bps: slip_bps,
                levels_consumed: Some(levels_consumed),
                size_shares: lot.net_shares,
                latency_submit_to_ack_ms: Some(0),
                latency_http_rtt_ms: None,
                response_status: "paper".to_string(),
                error_class: ErrorClass::None,
                error: None,
            });

            if let Some(slug) = self.current_market_slug.clone().or(Some(market.slug.clone())) {
                save_phase4_state(&PersistedPhase4State {
                    version: 1,
                    paper_accounting_resets_on_restart: true,
                    market_slug: slug,
                    max_buys_in_market: self.max_buys_in_market,
                    last_favored_side: self.last_favored_side,
                    last_fingerprint: None,
                });
            }

            self.push_event(format!(
                "Bought {:?} @ {:.4} VWAP (net shares {:.4}, fee {:.4} shares, spent {:.4} pUSD) on {}",
                position.side,
                fill_price,
                lot.net_shares,
                fee_shares,
                lot.cost_basis_pusd,
                position.market_slug,
            ));

            if let Err(InventoryError::KillSwitch { .. }) = self.inv.check_kill_switch() {
                return Err(StrategyError::ExecutionFailed("kill switch triggered".to_string()));
            }

            self.sync_status(Some(best_ask)).await;
            return Ok(Some(position));
        }

        // Live: size at touch (inventory still paper-only elsewhere).
        let (shares, _fee_shares) = sizing::collateral_to_shares(notional, price);
        if shares <= 0.0 {
            self.inv.release(notional);
            self.mark_paper_dirty();
            return Err(StrategyError::ExecutionFailed(
                "share size computed as zero".to_string(),
            ));
        }

        if shares > 30.0 || price < 0.05 {
            self.inv.release(notional);
            self.mark_paper_dirty();
            self.log_phase5_order_best_effort(Phase5OrderRow {
                timestamp_ms: now_ms(),
                decision_tick_id,
                market_slug: market.slug.clone(),
                side: format!("{:?}", side),
                order_id: None,
                notional_pusd: notional,
                submitted_price: price,
                expected_fill_price: best_ask,
                actual_fill_price: None,
                slippage_bps: None,
                levels_consumed: None,
                size_shares: shares,
                latency_submit_to_ack_ms: None,
                latency_http_rtt_ms: None,
                response_status: "skipped".to_string(),
                error_class: ErrorClass::Rejected,
                error: Some("share_cap".to_string()),
            });
            return Ok(None);
        }

        let live_clob = self.live_clob.as_ref().ok_or_else(|| {
            StrategyError::ExecutionFailed(
                "live mode without LiveClob (bug: should have been constructed in main)".to_string(),
            )
        })?;
        let submit_t0 = std::time::Instant::now();
        let post_result = live_clob
            .post_fak_limit_buy(token_id, price, shares)
            .await
            .map_err(ExecutionError::from);
        let ack_ms = submit_t0.elapsed().as_millis() as u64;

        match post_result {
            Ok((order_id, http_rtt_ms)) => {
                let latency_http_rtt_ms =
                    Some(u64::try_from(http_rtt_ms).unwrap_or(u64::MAX));
                if signal_edge.is_finite() {
                    self.session_edge_capture_sum += signal_edge;
                    self.session_edge_capture_n += 1;
                }
                let clock = SystemClock;
                let (live_net_shares, live_fee_shares) = sizing::collateral_to_shares(notional, price);
                if let Err(e) = self.inv.commit_partial_fill(
                    notional,
                    notional,
                    live_net_shares,
                    live_fee_shares,
                    price,
                    &market.slug,
                    side,
                    token_id.to_string(),
                    &clock,
                ) {
                    eprintln!("WARN: live commit_partial_fill failed (lot not recorded): {e}");
                    self.inv.release(notional);
                } else {
                    self.state = BotState::ActiveMarket { slug: market.slug.clone() };
                    self.stats.record_open();
                }
                self.mark_paper_dirty();
                self.push_event(format!("Live order placed: order_id={order_id}"));
                self.log_phase5_order_best_effort(Phase5OrderRow {
                    timestamp_ms: now_ms(),
                    decision_tick_id,
                    market_slug: market.slug.clone(),
                    side: format!("{:?}", side),
                    order_id: Some(order_id),
                    notional_pusd: notional,
                    submitted_price: price,
                    expected_fill_price: best_ask,
                    actual_fill_price: Some(best_ask),
                    slippage_bps: Some(0.0),
                    levels_consumed: None,
                    size_shares: shares,
                    latency_submit_to_ack_ms: Some(ack_ms),
                    latency_http_rtt_ms,
                    response_status: "live".to_string(),
                    error_class: ErrorClass::None,
                    error: None,
                });
            }
            Err(e) => {
                self.inv.release(notional);
                self.mark_paper_dirty();
                self.log_phase5_order_best_effort(Phase5OrderRow {
                    timestamp_ms: now_ms(),
                    decision_tick_id,
                    market_slug: market.slug.clone(),
                    side: format!("{:?}", side),
                    order_id: None,
                    notional_pusd: notional,
                    submitted_price: price,
                    expected_fill_price: best_ask,
                    actual_fill_price: None,
                    slippage_bps: None,
                    levels_consumed: None,
                    size_shares: shares,
                    latency_submit_to_ack_ms: Some(ack_ms),
                    latency_http_rtt_ms: None,
                    response_status: "live_err".to_string(),
                    error_class: ErrorClass::Transient,
                    error: Some(e.to_string()),
                });
                return Err(StrategyError::ExecutionFailed(e.to_string()));
            }
        }

        Ok(None)
    }

    async fn update_binance_display(&mut self, price: f64) {
        self.status.binance_price = Some(price);
        self.emit_status_udp();
    }

    async fn poll_redeemer_confirmations(&mut self) -> Result<(), StrategyError> {
        let contents = match std::fs::read_to_string(LAUNCHER_INJECT_PATH) {
            Ok(c) => c,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(StrategyError::ExecutionFailed(e.to_string())),
        };
        for line in contents.lines() {
            let Some(condition_id) = redeemer_state_confirmed_condition_id(line) else {
                continue;
            };
            match self.inv.complete_redemption_by_condition_id(condition_id) {
                Ok(true) => {
                    self.push_event(
                        "[REDEEMER] Winnings redeemed on-chain, bankroll updated".to_string(),
                    );
                    self.sync_status(None).await;
                }
                Ok(false) => {}
                Err(e) => return Err(StrategyError::ExecutionFailed(e.to_string())),
            }
        }
        Ok(())
    }

    async fn sync_status(&mut self, _current_price: Option<f64>) {
        let snap: &mut StatusSnapshot = &mut self.status;

        snap.coin = self.cfg.coin.clone();
        snap.paper = self.cfg.paper;
        snap.edge_floor = self.cfg.edge_floor;

        snap.state = match &self.state {
            BotState::Idle => "Idle".to_string(),
            BotState::ActiveMarket { .. } => "Active".to_string(),
        };

        // Market context (best-effort): slug + time-left.
        let market = self.market_manager.current_market().await;
        snap.market_slug = market.as_ref().map(|m| m.slug.clone());
        snap.time_left_s = market.as_ref().map(|m| {
            let (mins, secs) = m.get_countdown();
            if mins < 0 || secs < 0 {
                -1
            } else {
                mins.saturating_mul(60).saturating_add(secs)
            }
        });

        // Copy inputs / freshness (ms).
        let now = now_ms();
        let spot = self.last_spot.as_ref();
        snap.drift_bps_raw = spot.map(|s| s.drift_bps);
        snap.spot_age_ms = spot.map(|s| now.saturating_sub(s.observed_at_ms));

        let up = self.last_best_ask_up.as_ref();
        let down = self.last_best_ask_down.as_ref();
        snap.up_ask = up.map(|s| s.price);
        snap.down_ask = down.map(|s| s.price);

        let up_age = up.map(|s| now.saturating_sub(s.observed_at_ms));
        let down_age = down.map(|s| now.saturating_sub(s.observed_at_ms));
        snap.ask_age_ms = match (up_age, down_age) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };

        // Evaluate gates + fair/edge from the same helper used by the strategy.
        snap.fair_price = None;
        snap.fair_edge = None;
        snap.gate_fail_reason = None;
        if let (Some(m), Some(s)) = (market.as_ref(), spot) {
            let tau_s_i64 = snap.time_left_s.unwrap_or(-1);
            let slug_for_eval = Some(m.slug.as_str()).or_else(|| match &self.state {
                BotState::ActiveMarket { slug } => Some(slug.as_str()),
                _ => None,
            });
            let buy_count_pre = slug_for_eval
                .map(|sl| self.inv.count_buys_for_market(sl))
                .unwrap_or(0);
            let edge_gate = EdgeGateParams {
                edge_floor: self.cfg.edge_floor,
                pace_slope: self.cfg.pace_edge_slope,
                pace_r_normal: self.cfg.pace_r_normal,
                pace_r_boost: self.cfg.pace_r_boost,
                buy_count: buy_count_pre,
                max_buys: self.max_buys_in_market,
            };
            match eval_signal(
                &m.slug,
                m.slug_timestamp(),
                s,
                up,
                down,
                tau_s_i64,
                now,
                edge_gate,
            ) {
                Ok(ev) => {
                    snap.fair_price = Some(ev.fair_price);
                    snap.fair_edge = Some(ev.edge);
                }
                Err(fail) => {
                    snap.gate_fail_reason = Some(format!("{:?}", fail));
                }
            }
        }

        // Gate booleans (coarse; align with Phase 5 tick CSV booleans).
        let d = snap.drift_bps_raw.unwrap_or(f64::NAN);
        let abs_d = d.abs();
        snap.drift_ok =
            d.is_finite() && d != 0.0 && abs_d >= DRIFT_MIN_BPS && abs_d <= DRIFT_MAX_BPS;
        let tau_s_i64 = snap.time_left_s.unwrap_or(-1);
        snap.time_ok = (tau_s_i64 > 0) && (tau_s_i64 <= TAU_MAX_S);

        // Display-side favored-side selection: drift sign picks side; fall back to Up
        // when drift is unknown/zero so the TUI shows something sensible.
        let display_favored = if d.is_finite() && d < 0.0 {
            Side::Down
        } else {
            Side::Up
        };
        let favored_ask = match display_favored {
            Side::Up => snap.up_ask,
            Side::Down => snap.down_ask,
        };
        snap.price_ok = favored_ask.map(|p| p <= PRICE_CEILING).unwrap_or(false);
        snap.data_ok = spot.is_some() && favored_ask.is_some();

        snap.ev_per_usd_staked = match (snap.fair_edge, favored_ask) {
            (Some(edge), Some(a)) if a > 1e-12 && edge.is_finite() => Some(edge / a),
            _ => None,
        };
        snap.realized_ev_per_usd_session =
            if self.session_resolved_stake_pusd > 1e-9 && self.session_resolved_net_pnl_pusd.is_finite()
            {
                let r =
                    self.session_resolved_net_pnl_pusd / self.session_resolved_stake_pusd;
                r.is_finite().then_some(r)
            } else {
                None
            };

        // Execution counters + inventory (kill-switch visible quantities).
        let slug_for_counts = snap
            .market_slug
            .as_deref()
            .or_else(|| match &self.state {
                BotState::ActiveMarket { slug } => Some(slug.as_str()),
                _ => None,
            })
            .unwrap_or("");
        snap.buy_count = if slug_for_counts.is_empty() {
            0
        } else {
            self.inv.count_buys_for_market(slug_for_counts)
        };
        snap.max_buys_for_market = self.max_buys_in_market;

        if slug_for_counts.is_empty() {
            snap.buys_up_market = 0;
            snap.buys_down_market = 0;
        } else {
            snap.buys_up_market = self.inv.count_lots_for_side(slug_for_counts, Side::Up);
            snap.buys_down_market = self.inv.count_lots_for_side(slug_for_counts, Side::Down);
        }
        snap.total_lots_held = self.inv.held_lots().len();

        snap.session_started_bankroll_pusd = self.session_start_kill_check_pusd;
        snap.pnl_session_pusd = Some(
            self.inv.realized_pnl_pusd() - self.session_start_realized_pnl_pusd,
        );
        snap.trades_opened_session = self.stats.trades_opened;
        snap.trades_closed_session = self.stats.trades_closed;
        snap.lots_won_session = self.stats.winning_trades;
        snap.lots_lost_session = self.stats.losing_trades;
        snap.avg_edge_at_fills = if self.session_edge_capture_n > 0 {
            Some(self.session_edge_capture_sum / f64::from(self.session_edge_capture_n))
        } else {
            None
        };
        snap.edge_capture_fill_count = self.session_edge_capture_n;

        snap.binance_candle_open = spot.map(|s| s.candle_open_price);
        snap.binance_kline_start_ms = spot.map(|s| s.kline_start_ms);
        snap.last_trade_wall_ms = spot.map(|s| s.last_trade_wall_ms);
        snap.last_kline_wall_ms = spot.map(|s| s.last_kline_wall_ms);

        snap.free_balance_pusd = self.inv.free_balance();
        snap.locked_balance_pusd = self.inv.locked_balance();
        snap.pending_redemption_pusd = self.inv.winning_value_pending_redemption_pusd();
        snap.available_for_kill_check_pusd = self.inv.available_for_kill_check();

        snap.recent_events = self.log_buffer.snapshot();

        // Drain launcher-injected TUI events (file-based IPC; fast no-op if file absent).
        // STATE_CONFIRMED lines stay in the file (rewritten) for `poll_redeemer_confirmations`
        // and are not pushed to the TUI (avoids repeating on every book tick).
        if let Ok(contents) = std::fs::read_to_string(LAUNCHER_INJECT_PATH) {
            if !contents.is_empty() {
                let mut kept: Vec<String> = Vec::new();
                for line in contents.lines() {
                    if line_is_redeemer_state_confirmed(line) {
                        kept.push(line.to_string());
                    } else if !line.is_empty() {
                        snap.recent_events.push(line.to_string());
                    }
                }
                let _ = if kept.is_empty() {
                    std::fs::write(LAUNCHER_INJECT_PATH, b"")
                } else {
                    let mut out = kept.join("\n");
                    out.push('\n');
                    std::fs::write(LAUNCHER_INJECT_PATH, out)
                };
                // Cap to avoid unbounded growth.
                while snap.recent_events.len() > 50 {
                    snap.recent_events.remove(0);
                }
            }
        }

        self.stats.total_pnl_pusd = self.inv.realized_pnl_pusd();
        self.emit_status_udp();
    }

    async fn update_orderbook_view(&mut self, snapshot: &OrderbookSnapshot, mid: f64) {
        use crate::polymarket::OrderbookLevel;

        let market = match self.market_manager.current_market().await {
            Some(m) => m,
            None => return,
        };

        let side = if Some(snapshot.asset_id.as_str()) == market.up_token() {
            Some("up")
        } else if Some(snapshot.asset_id.as_str()) == market.down_token() {
            Some("down")
        } else {
            None
        };

        let target = match side {
            Some("up") => &mut self.status.up,
            Some("down") => &mut self.status.down,
            _ => return,
        };

        fn to_levels(levels: &[OrderbookLevel], depth: usize) -> Vec<(f64, f64)> {
            levels.iter().take(depth).map(|lvl| (lvl.price, lvl.size)).collect()
        }

        target.bids = to_levels(&snapshot.bids, 5);
        target.asks = to_levels(&snapshot.asks, 5);
        target.mid = mid;

        let best_bid = snapshot.bids.first().map(|b| b.price).unwrap_or(0.0);
        let best_ask = snapshot.asks.first().map(|a| a.price).unwrap_or(0.0);
        target.spread = if best_bid > 0.0 && best_ask > 0.0 { best_ask - best_bid } else { 0.0 };
        self.emit_status_udp();
    }

    fn push_event(&mut self, msg: String) {
        let now = chrono::Local::now().format("%H:%M:%S.%3f").to_string();
        let log_line = format!("[{}] {}", now, msg);
        self.log_buffer.push(log_line.clone());

        if let Ok(mut file) = std::fs::OpenOptions::new().create(true).append(true).open("trades.log") {
            use std::io::Write;
            let _ = writeln!(file, "{log_line}");
        }
    }

    fn mark_paper_dirty(&mut self) {
        if self.cfg.paper {
            self.paper_dirty = true;
        }
    }

    fn flush_paper_now_best_effort(&mut self) -> Result<(), String> {
        if !self.cfg.paper {
            return Ok(());
        }
        if !self.paper_dirty {
            return Ok(());
        }
        let Some(path) = self.paper_inventory_path.as_ref() else {
            return Ok(());
        };
        inventory_persist::save_inventory_atomic(path.as_path(), &self.inv)
            .map_err(|e| format!("paper inventory flush failed: {e}"))?;
        self.paper_dirty = false;
        self.last_paper_flush = Instant::now();
        Ok(())
    }

    fn flush_paper_if_due_best_effort(&mut self) -> Result<(), String> {
        if !self.cfg.paper {
            return Ok(());
        }
        if !self.paper_dirty {
            return Ok(());
        }
        // Debounce: persist at most every ~250ms unless forced.
        if self.last_paper_flush.elapsed().as_millis() < 250 {
            return Ok(());
        }
        self.flush_paper_now_best_effort()
    }

    fn log_phase5_order_best_effort(&mut self, row: Phase5OrderRow) {
        if let Some(logger) = self.phase5.as_mut() {
            logger.log_order_best_effort(&row);
        }
    }

    fn log_phase5_tick_best_effort(
        &mut self,
        decision_tick_id: u64,
        market: &MarketInfo,
        spot: &SpotPriceSnapshot,
        tau_s_i64: i64,
        now_ms: u64,
        eval: Option<&SignalEval>,
        fail: Option<&GateFail>,
        cap_blocked: bool,
    ) {
        let Some(logger) = self.phase5.as_mut() else {
            return;
        };

        let up = self.last_best_ask_up.as_ref();
        let down = self.last_best_ask_down.as_ref();

        let up_ask = up.map(|s| s.price);
        let down_ask = down.map(|s| s.price);

        let spot_age_ms = Some(now_ms.saturating_sub(spot.observed_at_ms));

        let d = spot.drift_bps;
        let abs_d = d.abs();
        let drift_ok = d.is_finite() && d != 0.0 && abs_d >= DRIFT_MIN_BPS && abs_d <= DRIFT_MAX_BPS;
        let time_ok = (tau_s_i64 > 0) && (tau_s_i64 <= TAU_MAX_S);

        // Favored side for display gates: prefer eval result when available; otherwise
        // infer from drift sign so cap-blocked / pre-eval rows still log the right side.
        let display_favored: Side = match eval {
            Some(e) => e.favored_side,
            None => {
                if d.is_finite() && d < 0.0 {
                    Side::Down
                } else {
                    Side::Up
                }
            }
        };
        let favored_ask_price = match display_favored {
            Side::Up => up_ask,
            Side::Down => down_ask,
        };
        let ask_age_ms = match display_favored {
            Side::Up => up.map(|s| now_ms.saturating_sub(s.observed_at_ms)),
            Side::Down => down.map(|s| now_ms.saturating_sub(s.observed_at_ms)),
        };
        let price_ok = favored_ask_price.map(|p| p <= PRICE_CEILING).unwrap_or(false);
        let data_ok = favored_ask_price.is_some();

        let favored_side = format!("{:?}", display_favored);

        let (best_ask, fair_price, fair_edge) = match eval {
            Some(e) => (Some(e.best_ask), Some(e.fair_price), Some(e.edge)),
            None => (None, None, None),
        };

        // Cap-blocking happens AFTER eval succeeds, so it must be surfaced on the row
        // even when there's no upstream `GateFail`. Funnel analysis filters on this string.
        let gate_fail_reason = if cap_blocked {
            Some("MaxBuysReached".to_string())
        } else {
            fail.map(|f| format!("{:?}", f))
        };

        let buy_count = self.inv.count_buys_for_market(&market.slug);
        let row = Phase5TickRow {
            timestamp_ms: now_ms,
            decision_tick_id,
            market_slug: market.slug.clone(),
            market_id: market.condition_id.clone(),
            favored_side,
            best_ask,
            fair_price,
            fair_edge,
            up_ask,
            down_ask,
            drift_bps_raw: Some(d),
            drift_bps_favored_signed: Some(d),
            time_left_ms: Some(tau_s_i64.saturating_mul(1000)),
            binance_spot_kline_start_ms: Some(spot.kline_start_ms),
            binance_spot_open_price: Some(spot.candle_open_price),
            binance_spot_last_price: Some(spot.last_price),
            spot_age_ms,
            ask_age_ms,
            drift_ok,
            time_ok,
            price_ok,
            data_ok,
            buy_count,
            max_buys_for_market: self.max_buys_in_market,
            available_balance: self.inv.free_balance(),
            locked_balance: self.inv.locked_balance(),
            pending_redemption: self.inv.winning_value_pending_redemption_pusd(),
            gate_fail_reason,
        };

        logger.log_tick_best_effort(&row);
    }
}

fn clob_err(err: ClobError) -> StrategyError {
    StrategyError::ExecutionFailed(err.to_string())
}

fn maker_buy_price_below_ask(best_ask: f64, book_meta: &OrderBookResponse) -> Option<f64> {
    let tick_str = book_meta.tick_size_or_default();
    let tick: f64 = tick_str.parse::<f64>().ok()?;
    if !(tick > 0.0) {
        return None;
    }
    if best_ask <= tick {
        return None;
    }
    let p = best_ask - tick;
    Some((p / tick).floor() * tick)
}

fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn safety_factor_from_env() -> f64 {
    std::env::var("PHASE4_SAFETY_FACTOR")
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(4.0)
}

fn pace_slope_from_env() -> f64 {
    std::env::var("PACE_EDGE_SLOPE")
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(5.0)
}

fn pace_r_normal_from_env() -> f64 {
    std::env::var("PACE_EDGE_R_NORMAL")
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 1.0)
        .unwrap_or(1.10)
}

fn pace_r_boost_from_env() -> f64 {
    std::env::var("PACE_EDGE_R_BOOST")
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 1.0)
        .unwrap_or(1.05)
}

/// Seconds since tradable window start (after `TRADABLE_HEAD_SEC`), clamped to `[0, TRADABLE_SPAN_SEC]`.
fn elapsed_tradable_s(tau_s: i64) -> f64 {
    let raw = (WINDOW_SEC as f64 - tau_s as f64) - (TRADABLE_HEAD_SEC as f64);
    raw.clamp(0.0, TRADABLE_SPAN_SEC)
}

#[derive(Debug, Clone, Copy)]
struct EdgeGateParams {
    edge_floor: f64,
    pace_slope: f64,
    pace_r_normal: f64,
    pace_r_boost: f64,
    buy_count: u32,
    max_buys: u32,
}

fn ahead_count(elapsed_s: f64, buy_count: u32, max_buys: u32) -> u32 {
    if max_buys == 0 {
        return 0;
    }
    let slot_len = TRADABLE_SPAN_SEC / max_buys as f64; // 240s tradable window: 300s market minus 60s blocked at open
    if !(slot_len.is_finite() && slot_len > 0.0) {
        return 0;
    }
    let allowed = (((elapsed_s / slot_len).floor() as u32) + 1).min(max_buys);
    let trade_num = buy_count.saturating_add(1);
    trade_num.saturating_sub(allowed)
}

fn required_edge(tau_s: i64, g: EdgeGateParams) -> f64 {
    let elapsed = elapsed_tradable_s(tau_s);
    let progress = if TRADABLE_SPAN_SEC > 0.0 {
        elapsed / TRADABLE_SPAN_SEC
    } else {
        0.0
    };
    let cap_used = if g.max_buys > 0 {
        g.buy_count as f64 / g.max_buys as f64
    } else {
        1.0
    };
    let pace_gap = cap_used - progress;
    let ahead_raw = ahead_count(elapsed, g.buy_count, g.max_buys);
    let ahead = ahead_raw.min(5);
    let r_eff = g.pace_r_normal * g.pace_r_boost.powi(ahead as i32);

    // Exponential friction term, hard-capped so it can't silently "turn off" the bot.
    let exp_add_raw = g.edge_floor * (r_eff.powi(g.buy_count as i32) - 1.0);
    let exp_add = exp_add_raw.min(g.edge_floor * 4.0);

    // Pace term expressed as a multiple of edge_floor so it's naturally tunable.
    // `pace_slope` is dimensionless here (e.g. 5.0 => add up to 5×edge_floor when far ahead).
    let pace_add = g.edge_floor * g.pace_slope * pace_gap.max(0.0);

    g.edge_floor + pace_add + exp_add
}

/// Deterministic, synchronous Phase 4 driver for offline integration tests.
///
/// - No tokio
/// - No network calls
/// - Uses the same gating logic (`eval_signal`) and the same sizing helper.
#[derive(Debug, Clone)]
pub struct Phase4PaperEngine {
    inv: InventoryTracker,
    safety_factor: f64,
    max_buys_in_market: u32,
    last_favored_side: Option<Side>,
    last_fp_up: Option<QuoteFingerprint>,
    last_fp_down: Option<QuoteFingerprint>,
    last_intent: Option<OrderIntent>,
}

impl Phase4PaperEngine {
    pub fn new(start_balance_pusd: f64, safety_factor: f64) -> Self {
        let inv = InventoryTracker::new_with_free_balance(start_balance_pusd);
        let max_buys_in_market = max_buys_per_market(inv.available(), safety_factor);
        Self {
            inv,
            safety_factor,
            max_buys_in_market,
            last_favored_side: None,
            last_fp_up: None,
            last_fp_down: None,
            last_intent: None,
        }
    }

    pub fn inventory(&self) -> &InventoryTracker {
        &self.inv
    }

    /// Per-market BUY cap derived at construction time (and recomputed on resolve).
    pub fn max_buys_in_market(&self) -> u32 {
        self.max_buys_in_market
    }

    pub fn tick_redemptions(&mut self, clock: &dyn Clock) -> Result<u32, InventoryError> {
        self.inv.tick_redemptions(clock)
    }

    pub fn last_intent(&self) -> Option<&OrderIntent> {
        self.last_intent.as_ref()
    }

    /// Deterministic resolution driver (official candle close vs open).
    pub fn resolve_from_closed_candle(
        &mut self,
        old_slug: &str,
        new_slug: &str,
        candle_open_price: f64,
        candle_close_price: f64,
        clock: &dyn Clock,
    ) -> Result<(), InventoryError> {
        let resolved = if candle_close_price >= candle_open_price {
            Side::Up
        } else {
            Side::Down
        };
        let _ = self
            .inv
            .mark_market_resolved(old_slug, resolved, clock, REDEMPTION_DELAY, None, None)?;

        self.last_favored_side = None;
        self.last_fp_up = None;
        self.last_fp_down = None;
        self.max_buys_in_market = max_buys_per_market(self.inv.available(), self.safety_factor);

        let _ = new_slug;
        Ok(())
    }

    pub fn on_tick(
        &mut self,
        market_slug: &str,
        market_slug_ts: Option<i64>,
        spot: &SpotPriceSnapshot,
        best_ask_up: Option<&BestAskSnapshot>,
        best_ask_down: Option<&BestAskSnapshot>,
        ask_levels_up: &[OrderbookLevel],
        ask_levels_down: &[OrderbookLevel],
        tau_s_i64: i64,
        now_ms: u64,
        clock: &dyn Clock,
    ) -> Result<bool, InventoryError> {
        let _ = self.inv.tick_redemptions(clock)?;

        // Cap gate.
        let buys = self.inv.count_buys_for_market(market_slug);
        if self.max_buys_in_market == 0 || buys >= self.max_buys_in_market {
            return Ok(false);
        }

        const PHASE4_EDGE_FLOOR: f64 = 0.01;
        let edge_gate = EdgeGateParams {
            edge_floor: PHASE4_EDGE_FLOOR,
            pace_slope: pace_slope_from_env(),
            pace_r_normal: pace_r_normal_from_env(),
            pace_r_boost: pace_r_boost_from_env(),
            buy_count: buys,
            max_buys: self.max_buys_in_market,
        };
        let eval = match eval_signal(
            market_slug,
            market_slug_ts,
            spot,
            best_ask_up,
            best_ask_down,
            tau_s_i64,
            now_ms,
            edge_gate,
        ) {
            Ok(v) => v,
            Err(_) => return Ok(false),
        };

        let fp = QuoteFingerprint {
            side: eval.favored_side,
            best_ask_cents: round_to_cents(eval.best_ask),
            fair_cents: round_to_cents(eval.fair_price),
            time_left_bucket_s: time_left_bucket_30s(tau_s_i64),
        };

        // Flip behavior: reset fingerprint for the new side only.
        if let Some(prev) = self.last_favored_side {
            if prev != fp.side {
                match fp.side {
                    Side::Up => self.last_fp_up = None,
                    Side::Down => self.last_fp_down = None,
                }
            }
        }

        let dup = match fp.side {
            Side::Up => self.last_fp_up == Some(fp),
            Side::Down => self.last_fp_down == Some(fp),
        };
        if dup {
            return Ok(false);
        }

        let buy_count = self.inv.count_buys_for_market(market_slug);
        let notional = if buy_count == 0 { FIRST_BUY_PUSD } else { FOLLOW_ON_BUY_PUSD };

        self.inv.reserve(notional)?;

        let asks_slice = match fp.side {
            Side::Up => ask_levels_up,
            Side::Down => ask_levels_down,
        };
        let synth = [OrderbookLevel {
            price: eval.best_ask,
            size: 1e12,
        }];
        let asks_ref: &[OrderbookLevel] = if asks_slice.is_empty() {
            &synth[..]
        } else {
            asks_slice
        };

        let walk = walk_book_for_fak_buy(asks_ref, eval.best_ask, notional);
        let (net_shares, fee_shares) =
            sizing::collateral_to_shares(walk.spent_pusd, walk.vwap_price);
        if walk.gross_shares <= 0.0 || net_shares <= 0.0 {
            self.inv.release(notional);
            return Ok(false);
        }

        let token_id = match fp.side {
            Side::Up => best_ask_up.map(|s| s.token_id.clone()).unwrap_or_default(),
            Side::Down => best_ask_down.map(|s| s.token_id.clone()).unwrap_or_default(),
        };

        self.inv.commit_partial_fill(
            notional,
            walk.spent_pusd,
            net_shares,
            fee_shares,
            walk.vwap_price,
            market_slug,
            fp.side,
            token_id.clone(),
            clock,
        )?;

        self.last_intent = Some(OrderIntent::TakerBuy {
            token_id: token_id.clone(),
            price: eval.best_ask,
            size_shares: net_shares,
        });

        self.last_favored_side = Some(fp.side);
        match fp.side {
            Side::Up => self.last_fp_up = Some(fp),
            Side::Down => self.last_fp_down = Some(fp),
        }
        Ok(true)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum GateFail {
    NonTradeableSlug,
    AskMissing,
    DriftOutOfRange,
    DriftZero,
    TauOutOfRange,
    AskCeiling,
    BucketMismatch { slug_ts: i64, kline_start_ms: u64 },
    FairNone,
    EdgeTooSmall,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct SignalEval {
    favored_side: Side,
    best_ask: f64,
    fair_price: f64,
    edge: f64,
}

fn eval_signal(
    market_slug: &str,
    market_slug_ts: Option<i64>,
    spot: &SpotPriceSnapshot,
    best_ask_up: Option<&BestAskSnapshot>,
    best_ask_down: Option<&BestAskSnapshot>,
    tau_s_i64: i64,
    _now_ms: u64,
    edge_gate: EdgeGateParams,
) -> Result<SignalEval, GateFail> {
    if !market_slug.starts_with(BTC_5M_SLUG_PREFIX) {
        return Err(GateFail::NonTradeableSlug);
    }

    if let Some(slug_ts) = market_slug_ts {
        let kline_ts = (spot.kline_start_ms / 1000) as i64;
        if kline_ts != slug_ts {
            return Err(GateFail::BucketMismatch {
                slug_ts,
                kline_start_ms: spot.kline_start_ms,
            });
        }
    }

    if !(tau_s_i64 > 0 && tau_s_i64 <= TAU_MAX_S) {
        return Err(GateFail::TauOutOfRange);
    }
    let tau_s = tau_s_i64 as f64;

    // Drift magnitude gate BEFORE favored side selection.
    let d = spot.drift_bps;
    let abs_d = d.abs();
    if !(abs_d >= DRIFT_MIN_BPS && abs_d <= DRIFT_MAX_BPS) {
        return Err(GateFail::DriftOutOfRange);
    }
    if d == 0.0 {
        return Err(GateFail::DriftZero);
    }
    // Drift sign selects favored side: positive => Up, negative => Down.
    let favored_side = if d > 0.0 { Side::Up } else { Side::Down };

    let ask_snap = match favored_side {
        Side::Up => best_ask_up.ok_or(GateFail::AskMissing)?,
        Side::Down => best_ask_down.ok_or(GateFail::AskMissing)?,
    };

    let best_ask = ask_snap.price;
    if best_ask > PRICE_CEILING {
        return Err(GateFail::AskCeiling);
    }

    let fair = match favored_side {
        Side::Up => fair_price_up(d, tau_s, BTC_5M_PARAMS),
        Side::Down => fair_price_down(d, tau_s, BTC_5M_PARAMS),
    }
    .ok_or(GateFail::FairNone)?;

    let edge = fair - best_ask;

    let req = required_edge(tau_s_i64, edge_gate);
    if edge < req {
        return Err(GateFail::EdgeTooSmall);
    }

    Ok(SignalEval {
        favored_side,
        best_ask,
        fair_price: fair,
        edge,
    })
}

#[cfg(test)]
mod gating_tests {
    use super::*;

    fn spot(drift_bps: f64, kline_start_ms: u64, observed_at_ms: u64) -> SpotPriceSnapshot {
        SpotPriceSnapshot {
            candle_open_price: 100.0,
            last_price: 100.0,
            drift_bps,
            kline_start_ms,
            observed_at_ms,
            last_trade_wall_ms: observed_at_ms,
            last_kline_wall_ms: observed_at_ms,
        }
    }

    fn ask(side: UpDownSide, price: f64, observed_at_ms: u64) -> BestAskSnapshot {
        BestAskSnapshot {
            token_id: "t".to_string(),
            side,
            price,
            size: 1.0,
            observed_at_ms,
        }
    }

    /// Isolate drift/tau/ask unit tests from edge + pace gates.
    fn gates_off() -> EdgeGateParams {
        EdgeGateParams {
            edge_floor: 0.0,
            pace_slope: 0.0,
            pace_r_normal: 1.0,
            pace_r_boost: 1.0,
            buy_count: 0,
            max_buys: 255,
        }
    }

    #[test]
    fn gate_slug_format() {
        let now = 1_000_000;
        let s = spot(3.0, 1_700_000_000_000, now);
        let a_up = ask(UpDownSide::Up, 0.5, now);
        let err = eval_signal(
            "eth-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            None,
            300,
            now,
            gates_off(),
        )
        .unwrap_err();
        assert_eq!(err, GateFail::NonTradeableSlug);
    }

    #[test]
    fn eval_ignores_spot_and_ask_observed_age() {
        let now: u64 = 1_000_000;
        let old = now.saturating_sub(60_000);
        let s = spot(3.0, 1_700_000_000_000, old);
        let a_up = ask(UpDownSide::Up, 0.49, old);
        let a_down = ask(UpDownSide::Down, 0.49, old);
        let eval = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            Some(&a_down),
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .expect("stale observed_at timestamps should not block eval");
        assert_eq!(eval.favored_side, Side::Up);
    }

    #[test]
    fn gate_drift_before_favored_side() {
        let now = 1_000_000;
        let s = spot(f64::NAN, 1_700_000_000_000, now);
        let a_up = ask(UpDownSide::Up, 0.5, now);
        assert_eq!(
            eval_signal(
                "btc-updown-5m-1700000000",
                Some(1_700_000_000),
                &s,
                Some(&a_up),
                None,
                TAU_MAX_S,
                now,
                gates_off(),
            )
            .unwrap_err(),
            GateFail::DriftOutOfRange
        );
    }

    #[test]
    fn gate_drift_positive_buys_up() {
        // Positive drift => favored side Up; uses Up ask for edge.
        let now = 1_000_000;
        let s = spot(3.0, 1_700_000_000_000, now);
        let a_up = ask(UpDownSide::Up, 0.49, now);
        let a_down = ask(UpDownSide::Down, 0.49, now);
        let eval = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            Some(&a_down),
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .expect("positive drift should evaluate");
        assert_eq!(eval.favored_side, Side::Up);
        assert!((eval.best_ask - 0.49).abs() < 1e-12);
    }

    #[test]
    fn gate_drift_negative_buys_down() {
        // Negative drift => favored side Down; uses Down ask and `fair_price_down(d)`.
        let now = 1_000_000;
        let s = spot(-3.0, 1_700_000_000_000, now);
        let a_up = ask(UpDownSide::Up, 0.49, now);
        let a_down = ask(UpDownSide::Down, 0.49, now);
        let eval = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            Some(&a_down),
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .expect("negative drift should evaluate Down side");
        assert_eq!(eval.favored_side, Side::Down);
        assert!((eval.best_ask - 0.49).abs() < 1e-12);
        // Mirror identity: fair_down(d) == 1 - fair_up(d) for the same d.
        assert!(eval.fair_price > 0.5);
    }

    #[test]
    fn gate_drift_zero_rejected_explicitly() {
        let now = 1_000_000;
        // Choose a non-zero magnitude that would otherwise pass; force drift==0.
        let s = spot(0.0, 1_700_000_000_000, now);
        let a_up = ask(UpDownSide::Up, 0.5, now);
        let a_down = ask(UpDownSide::Down, 0.5, now);
        // Drift==0 is rejected explicitly.
        let err = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            Some(&a_down),
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .unwrap_err();
        assert_eq!(err, GateFail::DriftZero);
    }

    #[test]
    fn gate_uses_favored_side_ask_for_price_ceiling() {
        let now = 1_000_000;

        // Positive drift, Up ask above ceiling => AskCeiling.
        let s_pos = spot(3.0, 1_700_000_000_000, now);
        let up_high = ask(UpDownSide::Up, 0.995, now);
        let down_ok = ask(UpDownSide::Down, 0.40, now);
        let err = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s_pos,
            Some(&up_high),
            Some(&down_ok),
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .unwrap_err();
        assert_eq!(err, GateFail::AskCeiling);

        // Negative drift, Down ask above ceiling => AskCeiling (Down is favored now).
        let s_neg = spot(-3.0, 1_700_000_000_000, now);
        let down_high = ask(UpDownSide::Down, 0.995, now);
        let up_ok = ask(UpDownSide::Up, 0.40, now);
        let err = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s_neg,
            Some(&up_ok),
            Some(&down_high),
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .unwrap_err();
        assert_eq!(err, GateFail::AskCeiling);

        // Negative drift, Down ask passes while Up ask is over-ceiling => evaluation succeeds on Down.
        let eval = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s_neg,
            Some(&up_high),
            Some(&down_ok),
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .expect("negative drift with valid Down ask should evaluate");
        assert_eq!(eval.favored_side, Side::Down);
        assert!((eval.best_ask - 0.40).abs() < 1e-12);
    }

    #[test]
    fn eval_negative_drift_ok_with_old_down_ask_timestamp() {
        let now = 1_000_000;
        let s = spot(-3.0, 1_700_000_000_000, now);
        let a_up_fresh = ask(UpDownSide::Up, 0.49, now);
        let a_down_old = ask(UpDownSide::Down, 0.49, now.saturating_sub(60_000u64));
        let eval = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up_fresh),
            Some(&a_down_old),
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .expect("old Down ask observed_at should not block eval");
        assert_eq!(eval.favored_side, Side::Down);
    }

    #[test]
    fn gate_negative_drift_missing_down_ask_is_ask_missing() {
        // Down is favored; if Down ask is absent, expect AskMissing even with Up present.
        let now = 1_000_000;
        let s = spot(-3.0, 1_700_000_000_000, now);
        let a_up = ask(UpDownSide::Up, 0.49, now);
        let err = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            None,
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .unwrap_err();
        assert_eq!(err, GateFail::AskMissing);
    }

    #[test]
    fn gate_tau_out_of_range() {
        let now = 1_000_000;
        let s = spot(3.0, 1_700_000_000_000, now);
        let a_up = ask(UpDownSide::Up, 0.5, now);
        assert_eq!(
            eval_signal(
                "btc-updown-5m-1700000000",
                Some(1_700_000_000),
                &s,
                Some(&a_up),
                None,
                TAU_MAX_S + 1,
                now,
                gates_off(),
            )
            .unwrap_err(),
            GateFail::TauOutOfRange
        );
    }

    #[test]
    fn gate_tau_well_above_window_is_out_of_range() {
        let now = 1_000_000;
        let s = spot(3.0, 1_700_000_000_000, now);
        let a_up = ask(UpDownSide::Up, 0.49, now);
        let err = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            None,
            800,
            now,
            gates_off(),
        )
        .unwrap_err();
        assert_eq!(err, GateFail::TauOutOfRange);
    }

    #[test]
    fn gate_bucket_mismatch_is_nonfatal_signal_fail() {
        let now = 1_000_000;
        let s = spot(3.0, 1_700_000_001_000, now);
        let a_up = ask(UpDownSide::Up, 0.5, now);
        let err = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            None,
            TAU_MAX_S,
            now,
            gates_off(),
        )
        .unwrap_err();
        assert_eq!(
            err,
            GateFail::BucketMismatch {
                slug_ts: 1_700_000_000,
                kline_start_ms: 1_700_000_001_000
            }
        );
    }

    #[test]
    fn pace_ahead_of_window_requires_higher_edge() {
        let now = 1_000_000;
        // Keep fair near 0.50 so (fair - 0.02) stays under the ask ceiling.
        let s = spot(0.1, 1_700_000_000_000, now);
        let tau = 210_i64;
        let fair = fair_price_up(0.1, tau as f64, BTC_5M_PARAMS).expect("fair");
        let ask_px = fair - 0.02;
        let a_up = ask(UpDownSide::Up, ask_px, now);
        let a_down = ask(UpDownSide::Down, 0.49, now);
        let ahead = EdgeGateParams {
            edge_floor: 0.01,
            pace_slope: 5.0,
            pace_r_normal: 1.0,
            pace_r_boost: 1.0,
            buy_count: 6,
            max_buys: 7,
        };
        let err = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            Some(&a_down),
            tau,
            now,
            ahead,
        )
        .unwrap_err();
        assert_eq!(err, GateFail::EdgeTooSmall);

        let on_pace = EdgeGateParams {
            edge_floor: 0.01,
            pace_slope: 5.0,
            pace_r_normal: 1.0,
            pace_r_boost: 1.0,
            buy_count: 0,
            max_buys: 7,
        };
        let ev = eval_signal(
            "btc-updown-5m-1700000000",
            Some(1_700_000_000),
            &s,
            Some(&a_up),
            Some(&a_down),
            tau,
            now,
            on_pace,
        )
        .expect("same raw edge passes when not ahead on the spend curve");
        assert_eq!(ev.favored_side, Side::Up);
    }

    #[test]
    fn dynamic_r_boost_resets_when_slot_advances() {
        // cap=10 -> tradable span=240s -> slot=24s; with buy_count=1 this is evaluating trade #2.
        let g = EdgeGateParams {
            edge_floor: 0.01,
            pace_slope: 0.0,
            pace_r_normal: 1.10,
            pace_r_boost: 1.05,
            buy_count: 1,
            max_buys: 10,
        };
        // After the 60s head block, elapsed_tradable is (WINDOW - tau - 60).
        // tau=230 => elapsed_tradable=10s (first slot), trade #2 is ahead (allowed=1).
        let req_first_slot = required_edge(230, g);
        // tau=210 => elapsed_tradable=30s (second slot), trade #2 becomes on-schedule (allowed advances).
        let req_second_slot = required_edge(210, g);
        assert!(
            req_first_slot > req_second_slot,
            "expected within-slot pressure to relax after slot advance: first={req_first_slot} second={req_second_slot}"
        );
    }
}

#[cfg(test)]
mod phase4_tests {
    use super::*;

    #[test]
    fn phase4_max_buys_is_sqrt_scaled_and_clamped() {
        // safety_factor=4.0 implies budget=available/4.
        // available=100 => budget=25 => 1+sqrt(25)=6
        assert_eq!(max_buys_per_market(100.0, 4.0), 6);
        // available=200 => budget=50 => 1+sqrt(50)=8.07.. => 8
        assert_eq!(max_buys_per_market(200.0, 4.0), 8);
        // Too-small budget (can't cover first buy) disables trading for the market.
        assert_eq!(max_buys_per_market(10.0, 4.0), 0);
        // Large budget clamps to the hard ceiling.
        assert_eq!(max_buys_per_market(1_000_000.0, 1.0), 60);
    }

    #[test]
    fn fingerprint_rounding_is_cents_and_30s() {
        assert_eq!(round_to_cents(0.501), 50);
        assert_eq!(round_to_cents(0.505), 51);
        assert_eq!(time_left_bucket_30s(301), 300);
        assert_eq!(time_left_bucket_30s(316), 330);
    }

    /// Regression for the "cap stuck at 0" startup bug: with a normal positive paper
    /// balance, the per-market BUY cap must be > 0 at construction time. Proxy for
    /// the same recompute that now runs in `LagArbStrategy::new` after loading the
    /// persisted state.
    #[test]
    fn cap_recomputed_at_startup_when_balance_positive() {
        let eng = Phase4PaperEngine::new(100.0, 4.0);
        assert!(
            eng.max_buys_in_market() > 0,
            "expected cap > 0 with $100 paper balance and safety_factor=4.0, got {}",
            eng.max_buys_in_market()
        );
    }

    /// Defensive: `max_buys_per_market` must return 0 only when the budget genuinely
    /// can't support any trading (non-finite / non-positive inputs).
    #[test]
    fn cap_is_zero_only_for_invalid_or_zero_budget() {
        assert_eq!(max_buys_per_market(f64::NAN, 4.0), 0);
        assert_eq!(max_buys_per_market(100.0, f64::NAN), 0);
        assert_eq!(max_buys_per_market(100.0, 0.0), 0);
        assert_eq!(max_buys_per_market(0.0, 4.0), 0);
    }
}
