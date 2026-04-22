//! Paper crash-arb (Strategy 3): late-window entries on 5m Polymarket markets when YES vs NO
//! **ask-side share liquidity** is imbalanced (`yes_liq / no_liq` below 0.10 or above 10.0) and the
//! buy-side best ask is in `[0.05, 0.95]`. Entry uses that ratio; side (YES vs NO) follows BTC vs oracle strike.
//! After side selection, **Route B** (`ROUTE_B_BANDS`) restricts which `(fill_price, side)` pairs may trade.
//!
//! ## Paper resolution
//! On flush, a row is written with `resolved = pending_gamma` and `pnl_usdc = 0`, then a
//! background task polls Polymarket's Gamma API until the market is closed and `outcomePrices`
//! settle; the CSV row is updated in place and session PnL is applied via the main loop.

use std::collections::{HashSet, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use fs2::FileExt;
use chrono::Utc;
use tokio::sync::{broadcast, mpsc};

use crate::binance::BinanceTick;
use crate::polymarket::{
    try_resolved_up_down, ClobClient, GammaClient, MarketInfo, MarketManager, OrderbookSnapshot,
};
use crate::sizing;
use crate::tui::{RecentLogBuffer, SharedStatus, PositionView, SideBookView, StatusSnapshot};

const CSV_PATH: &str = "crash_trades.csv";
const SIGNAL_CSV_PATH: &str = "crash_signals.csv";
const CONTEXT_CSV_PATH: &str = "crash_context.csv";

/// Gamma resolution typically lags oracle finalization by 1–2 minutes.
const GAMMA_INITIAL_DELAY_SEC: u64 = 120;
/// Poll interval when Gamma has not yet reported a final binary outcome.
const GAMMA_POLL_INTERVAL_SEC: u64 = 300;
/// After [`GAMMA_INITIAL_DELAY_SEC`], at most this many polls (~3h total wait).
const GAMMA_MAX_ATTEMPTS: u32 = 36;
const GAMMA_BASE_URL: &str = "https://gamma-api.polymarket.com";

/// Background gamma resolver → main strategy loop (single-threaded `select!`).
#[derive(Debug)]
pub enum ResolutionUpdate {
    Settled {
        timestamp_ms: u128,
        market_slug: String,
        resolved: String,
        pnl_usdc: f64,
        was_win: bool,
    },
    TimedOut {
        timestamp_ms: u128,
        market_slug: String,
    },
}

async fn run_gamma_resolution_loop(
    gamma: GammaClient,
    tx: mpsc::UnboundedSender<ResolutionUpdate>,
    csv_lock: Arc<Mutex<()>>,
    timestamp_ms: u128,
    market_slug: String,
    side: OutcomeSide,
    shares_bought: f64,
    cost_usdc: f64,
) {
    tokio::time::sleep(Duration::from_secs(GAMMA_INITIAL_DELAY_SEC)).await;
    for attempt in 0..GAMMA_MAX_ATTEMPTS {
        match gamma.get_market_by_slug(&market_slug).await {
            Ok(Some(ref m)) => {
                if let Some(outcome) = try_resolved_up_down(m) {
                    let won = (side == OutcomeSide::Yes && outcome == "Up")
                        || (side == OutcomeSide::No && outcome == "Down");
                    let pnl_usdc = if won {
                        shares_bought - cost_usdc
                    } else {
                        -cost_usdc
                    };
                    let slug_for_err = market_slug.clone();
                    let write_res = {
                        let _g = csv_lock.lock().unwrap();
                        CrashArbStrategy::rewrite_crash_trade_resolution_row(
                            CSV_PATH,
                            timestamp_ms,
                            &market_slug,
                            outcome,
                            pnl_usdc,
                        )
                    };
                    match write_res {
                        Ok(()) => {
                            let _ = tx.send(ResolutionUpdate::Settled {
                                timestamp_ms,
                                market_slug: market_slug.clone(),
                                resolved: outcome.to_string(),
                                pnl_usdc,
                                was_win: won,
                            });
                            return;
                        }
                        Err(e) => {
                            eprintln!("crash_arb: CSV rewrite for {slug_for_err}: {e:#}");
                        }
                    }
                }
            }
            Ok(None) => {}
            Err(e) => {
                eprintln!(
                    "crash_arb: Gamma GET for {} (attempt {}): {e:#}",
                    market_slug,
                    attempt + 1
                );
            }
        }
        tokio::time::sleep(Duration::from_secs(GAMMA_POLL_INTERVAL_SEC)).await;
    }
    let _ = tx.send(ResolutionUpdate::TimedOut {
        timestamp_ms,
        market_slug: market_slug.clone(),
    });
}

/// Route B: per-band side allowlist — `(band_lo_inclusive, band_hi_exclusive, yes_allowed, no_allowed)`.
/// `fill_price >= 0.60` does not fall in any row (ceiling); there is no entry above 0.60.
const ROUTE_B_BANDS: &[(f64, f64, bool, bool)] = &[
    (0.00, 0.20, true, true),    // both sides (cheap-fill tail)
    (0.20, 0.30, false, true),   // NO-only
    (0.30, 0.40, true, true),    // both sides
    (0.40, 0.50, false, false),  // skip valley
    (0.50, 0.60, true, false),   // YES-only
];

/// Returns `Some((csv_reason, tui_line))` when the trade must be skipped; `None` if Route B allows.
fn route_b_skip(fill_price: f64, side: OutcomeSide) -> Option<(&'static str, String)> {
    let band_match = ROUTE_B_BANDS
        .iter()
        .find(|(lo, hi, _, _)| fill_price >= *lo && fill_price < *hi);

    match band_match {
        None => {
            if fill_price >= 0.60 {
                Some((
                    "route_b_ceiling",
                    "Route B: price above ceiling (0.60)".to_string(),
                ))
            } else {
                Some((
                    "route_b_no_band",
                    format!("Route B: no band for fill_price {:.4}", fill_price),
                ))
            }
        }
        Some((lo, hi, yes_ok, no_ok)) => {
            let allowed = match side {
                OutcomeSide::Yes => *yes_ok,
                OutcomeSide::No => *no_ok,
            };
            if allowed {
                None
            } else if *lo == 0.40 && *hi == 0.50 && !*yes_ok && !*no_ok {
                Some(("route_b_valley", "Route B: in valley (skip)".to_string()))
            } else {
                let band_label = format!("{:.2}-{:.2}", lo, hi);
                let tui = format!(
                    "Route B: skipping {} @ {:.4} (band {}, side not allowed)",
                    side.as_str(),
                    fill_price,
                    band_label
                );
                Some(("route_b_band_side", tui))
            }
        }
    }
}

/// Opens the CSV for append (creating if missing) and takes an exclusive advisory lock.
/// Held for the lifetime of the returned `File` so only one `crash_arb` can run against these paths.
fn lock_crash_csv_append(path: &'static str) -> Result<std::fs::File> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("failed to open {path} for advisory lock"))?;
    file.try_lock_exclusive().with_context(|| {
        format!(
            "could not acquire exclusive advisory lock on {path} (another crash_arb may be running)"
        )
    })?;
    Ok(file)
}

#[derive(Debug, Clone)]
pub struct CrashArbConfig {
    /// Target position size in USDC for a full fill.
    pub position_size_usdc: f64,
    /// Reserved (not used by Strategy 3 signal); kept for CLI compatibility.
    pub min_fill_usdc: f64,
}

impl Default for CrashArbConfig {
    fn default() -> Self {
        Self {
            position_size_usdc: 20.0,
            min_fill_usdc: 1.0,
        }
    }
}

fn now_ms_u128() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0))
        .as_millis()
}

fn time_remaining_ms(market: &MarketInfo) -> i64 {
    let Some(end_ts) = market.end_timestamp() else {
        return -1;
    };
    let now_ts = Utc::now().timestamp();
    let remaining = end_ts - now_ts;
    if remaining <= 0 {
        0
    } else {
        remaining * 1000
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutcomeSide {
    Yes,
    No,
}

impl OutcomeSide {
    fn as_str(self) -> &'static str {
        match self {
            Self::Yes => "yes",
            Self::No => "no",
        }
    }
}

fn write_crash_signal_csv(
    timestamp: &str,
    market_slug: &str,
    tr_ms: i64,
    fill_price: f64,
    fill_liquidity: f64,
    liq_ratio: f64,
    yes_ask: f64,
    yes_ask_liquidity: f64,
    no_ask: f64,
    no_ask_liquidity: f64,
    side: &str,
    reason: &str,
    fill_usdc: f64,
) {
    let path = SIGNAL_CSV_PATH;
    let mut file = match OpenOptions::new().create(true).append(true).open(path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("crash_arb: failed to open {path} for append: {e}");
            return;
        }
    };
    let needs_header = match file.metadata() {
        Ok(m) => m.len() == 0,
        Err(e) => {
            eprintln!("crash_arb: failed to stat {path}: {e}");
            return;
        }
    };
    if needs_header {
        if let Err(e) = writeln!(
            &mut file,
            "timestamp,market_slug,time_remaining_ms,fill_price,fill_liquidity,liq_ratio,yes_ask,yes_ask_liquidity,no_ask,no_ask_liquidity,side,reason,fill_usdc"
        ) {
            eprintln!("crash_arb: failed to write header to {path}: {e}");
            return;
        }
    }
    if let Err(e) = writeln!(
        &mut file,
        "{},{},{},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{},{},{:.8}",
        timestamp,
        market_slug,
        tr_ms,
        fill_price,
        fill_liquidity,
        liq_ratio,
        yes_ask,
        yes_ask_liquidity,
        no_ask,
        no_ask_liquidity,
        side,
        reason,
        fill_usdc
    ) {
        eprintln!("crash_arb: failed to write signal row to {path}: {e}");
    }
}

#[derive(Debug, Clone)]
struct PendingTrade {
    market_slug: String,
    timestamp_ms: u128,
    time_remaining_ms: i64,
    fill_price: f64,
    fill_liquidity: f64,
    shares_bought: f64,
    cost_usdc: f64,
    liq_ratio_at_entry: f64,
    side: OutcomeSide,
}

pub struct SessionStats {
    pub opportunities_seen: u64,
    pub trades_taken: u64,
    pub wins: u64,
    pub losses: u64,
    pub total_pnl_usdc: f64,
}

/// 5m paper strategy: one trade per market max; CSV rows on market change or shutdown.
pub struct CrashArbStrategy {
    coin: String,
    market_manager: Arc<MarketManager>,
    #[allow(dead_code)]
    clob: ClobClient,
    status: SharedStatus,

    binance_rx: broadcast::Receiver<BinanceTick>,
    oracle_rx: broadcast::Receiver<f64>,
    book_rx: broadcast::Receiver<OrderbookSnapshot>,
    market_change_rx: broadcast::Receiver<(String, String)>,

    paper: bool,
    cfg: CrashArbConfig,

    last_binance_price: f64,
    last_oracle_price: f64,
    last_binance_tick: Option<String>,
    strike_price: Option<f64>,
    /// Rolling last ~15s of Binance trades: (time, price, quantity, buyer_is_maker).
    binance_history: VecDeque<(Instant, f64, f64, bool)>,
    /// Binance price captured when the current market window opened (proxy for strike).
    window_open_binance: Option<f64>,

    last_yes_bid: f64,
    last_no_bid: f64,

    flood_started_at: Option<Instant>,
    liq_ratio_window_min: f64,
    liq_ratio_window_max: f64,

    traded_this_market: bool,
    last_signal_eval_true: bool,
    /// One non-trade diagnostic row when `time_remaining_ms > 20_000` (before entry window).
    outside_window_diagnostic_logged: bool,
    /// One non-trade diagnostic row during the entry window (`0 < tr_ms <= 20_000`).
    signal_csv_diagnostic_logged: bool,
    /// One `already_traded` row per market when window conditions repeat after a fill.
    already_traded_csv_logged: bool,
    /// One `no_strike` row when ratio qualifies but oracle strike not captured.
    no_strike_diagnostic_logged: bool,
    /// One row when strike + ratio qualify but BTC-resolved side's ask is out of range.
    chosen_leg_invalid_logged: bool,
    /// (entry side, best ask on that side) when the entry signal is true; used to detect stale quotes.
    signal_armed: Option<(OutcomeSide, f64)>,

    last_yes_ask: f64,
    last_yes_ask_liquidity: f64,
    yes_book_ready: bool,
    last_no_ask: f64,
    last_no_ask_liquidity: f64,
    no_book_ready: bool,

    /// Last time we processed an order book snapshot for the current market (UP or DOWN).
    last_book_rx_at: Option<Instant>,
    up_book: SideBookView,
    down_book: SideBookView,

    pending: Option<PendingTrade>,
    log_buffer: RecentLogBuffer,

    gamma: GammaClient,
    resolution_tx: mpsc::UnboundedSender<ResolutionUpdate>,
    resolution_rx: mpsc::UnboundedReceiver<ResolutionUpdate>,
    /// Serializes append and in-place rewrites of `crash_trades.csv`.
    csv_trades_lock: Arc<Mutex<()>>,
    /// `(timestamp_ms, market_slug)` for rows with an in-flight Gamma poll (flush or recovery).
    gamma_inflight: HashSet<(u128, String)>,

    pub opportunities_seen: u64,
    pub trades_taken: u64,
    pub wins: u64,
    pub losses: u64,
    pub total_pnl_usdc: f64,

    /// Advisory exclusive locks on CSV paths (held until strategy drop).
    _csv_lock_trades: std::fs::File,
    _csv_lock_signals: std::fs::File,
    _csv_lock_context: std::fs::File,
}

impl CrashArbStrategy {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        coin: String,
        market_manager: Arc<MarketManager>,
        clob: ClobClient,
        binance_rx: broadcast::Receiver<BinanceTick>,
        oracle_rx: broadcast::Receiver<f64>,
        status: SharedStatus,
        paper: bool,
        cfg: CrashArbConfig,
    ) -> Result<Self> {
        let _csv_lock_trades = lock_crash_csv_append(CSV_PATH)?;
        let _csv_lock_signals = lock_crash_csv_append(SIGNAL_CSV_PATH)?;
        let _csv_lock_context = lock_crash_csv_append(CONTEXT_CSV_PATH)?;

        let gamma = GammaClient::new(Some(GAMMA_BASE_URL.to_string()), None)?;
        let (resolution_tx, resolution_rx) = mpsc::unbounded_channel();
        let csv_trades_lock = Arc::new(Mutex::new(()));

        let book_rx = market_manager.subscribe_books();
        let market_change_rx = market_manager.subscribe_market_changes();

        Ok(Self {
            coin,
            market_manager,
            clob,
            status,
            binance_rx,
            oracle_rx,
            book_rx,
            market_change_rx,
            paper,
            cfg,
            last_binance_price: 0.0,
            last_oracle_price: 0.0,
            last_binance_tick: None,
            strike_price: None,
            binance_history: VecDeque::new(),
            window_open_binance: None,
            last_yes_bid: 0.0,
            last_no_bid: 0.0,
            flood_started_at: None,
            liq_ratio_window_min: f64::INFINITY,
            liq_ratio_window_max: 0.0,
            traded_this_market: false,
            last_signal_eval_true: false,
            outside_window_diagnostic_logged: false,
            signal_csv_diagnostic_logged: false,
            already_traded_csv_logged: false,
            no_strike_diagnostic_logged: false,
            chosen_leg_invalid_logged: false,
            signal_armed: None,
            last_yes_ask: 1.0,
            last_yes_ask_liquidity: 0.0,
            yes_book_ready: false,
            last_no_ask: 1.0,
            last_no_ask_liquidity: 0.0,
            no_book_ready: false,
            last_book_rx_at: None,
            up_book: SideBookView::default(),
            down_book: SideBookView::default(),
            pending: None,
            log_buffer: RecentLogBuffer::new(25),
            gamma,
            resolution_tx,
            resolution_rx,
            csv_trades_lock,
            gamma_inflight: HashSet::new(),
            opportunities_seen: 0,
            trades_taken: 0,
            wins: 0,
            losses: 0,
            total_pnl_usdc: 0.0,
            _csv_lock_trades,
            _csv_lock_signals,
            _csv_lock_context,
        })
    }

    fn open_crash_trades_csv_append(path: &str) -> Result<std::fs::File> {
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if file.metadata()?.len() == 0 {
            writeln!(
                file,
                "timestamp_ms,market_slug,time_remaining_ms,fill_price,fill_liquidity,shares_bought,cost_usdc,liq_ratio_at_entry,side,resolved,pnl_usdc"
            )?;
            file.flush()?;
        }
        Ok(file)
    }

    fn rewrite_crash_trade_resolution_row(
        path: &str,
        timestamp_ms: u128,
        market_slug: &str,
        new_resolved: &str,
        new_pnl: f64,
    ) -> Result<()> {
        let s = std::fs::read_to_string(path)
            .with_context(|| format!("read {path} for gamma resolution rewrite"))?;
        let mut out_lines: Vec<String> = Vec::new();
        let mut found = false;
        for line in s.lines() {
            if line.is_empty() {
                continue;
            }
            if line.starts_with("timestamp_ms,") {
                out_lines.push(line.to_string());
                continue;
            }
            let fields: Vec<&str> = line.split(',').collect();
            if fields.len() >= 11 {
                if let Ok(ts) = fields[0].parse::<u128>() {
                    if ts == timestamp_ms && fields[1] == market_slug {
                        let prefix = fields[0..9].join(",");
                        out_lines.push(format!("{},{},{}", prefix, new_resolved, new_pnl));
                        found = true;
                        continue;
                    }
                }
            }
            out_lines.push(line.to_string());
        }
        if !found {
            anyhow::bail!("no crash_trades row for timestamp_ms={timestamp_ms} market_slug={market_slug}");
        }
        std::fs::write(path, out_lines.join("\n") + "\n")
            .with_context(|| format!("write {path} after gamma resolution"))?;
        Ok(())
    }

    fn spawn_gamma_resolution_task(
        &self,
        timestamp_ms: u128,
        market_slug: String,
        side: OutcomeSide,
        shares_bought: f64,
        cost_usdc: f64,
    ) {
        let gamma = self.gamma.clone();
        let tx = self.resolution_tx.clone();
        let csv_lock = Arc::clone(&self.csv_trades_lock);
        tokio::spawn(async move {
            run_gamma_resolution_loop(
                gamma,
                tx,
                csv_lock,
                timestamp_ms,
                market_slug,
                side,
                shares_bought,
                cost_usdc,
            )
            .await;
        });
    }

    fn apply_resolution_update(&mut self, msg: ResolutionUpdate) {
        match msg {
            ResolutionUpdate::Settled {
                timestamp_ms,
                market_slug,
                resolved,
                pnl_usdc,
                was_win,
            } => {
                self.gamma_inflight
                    .remove(&(timestamp_ms, market_slug.clone()));
                if was_win {
                    self.wins += 1;
                } else {
                    self.losses += 1;
                }
                self.total_pnl_usdc += pnl_usdc;
                self.push_event(format!(
                    "Gamma resolution for {}: {}  pnl={:+.2}",
                    market_slug, resolved, pnl_usdc
                ));
            }
            ResolutionUpdate::TimedOut {
                timestamp_ms,
                market_slug,
            } => {
                self.gamma_inflight
                    .remove(&(timestamp_ms, market_slug.clone()));
                self.push_event(format!(
                    "Gamma resolution timeout for {} after ~3h — row still pending_gamma in CSV",
                    market_slug
                ));
            }
        }
    }

    /// Re-spawn Gamma polls for rows left `pending_gamma` after a restart.
    fn recover_pending_gamma_resolutions(&mut self) {
        let data = match std::fs::read_to_string(CSV_PATH) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("crash_arb: could not read {CSV_PATH} for gamma recovery: {e}");
                return;
            }
        };
        for line in data.lines() {
            if line.is_empty() || line.starts_with("timestamp_ms,") {
                continue;
            }
            let fields: Vec<&str> = line.split(',').collect();
            if fields.len() < 11 {
                continue;
            }
            if fields[9] != "pending_gamma" {
                continue;
            }
            let Ok(timestamp_ms) = fields[0].parse::<u128>() else {
                continue;
            };
            let market_slug = fields[1].to_string();
            let key = (timestamp_ms, market_slug.clone());
            if self.gamma_inflight.contains(&key) {
                continue;
            }
            let side = match fields[8] {
                "yes" => OutcomeSide::Yes,
                "no" => OutcomeSide::No,
                _ => continue,
            };
            let Ok(shares_bought) = fields[5].parse::<f64>() else {
                continue;
            };
            let Ok(cost_usdc) = fields[6].parse::<f64>() else {
                continue;
            };
            self.gamma_inflight.insert(key);
            self.spawn_gamma_resolution_task(
                timestamp_ms,
                market_slug,
                side,
                shares_bought,
                cost_usdc,
            );
        }
    }

    pub fn session_stats(&self) -> SessionStats {
        SessionStats {
            opportunities_seen: self.opportunities_seen,
            trades_taken: self.trades_taken,
            wins: self.wins,
            losses: self.losses,
            total_pnl_usdc: self.total_pnl_usdc,
        }
    }

    fn push_event(&mut self, line: String) {
        self.log_buffer.push(line);
    }

    fn open_crash_context_csv_append(path: &str) -> Result<std::fs::File> {
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if file.metadata()?.len() == 0 {
            writeln!(
                file,
                "timestamp,market_slug,time_remaining_ms,reason,btc_price,strike_price,btc_distance_from_strike,btc_change_5s,btc_change_10s,oracle_price,oracle_lag,yes_ask,yes_bid,yes_mid,no_ask,no_bid,no_mid,yes_ask_liquidity,no_ask_liquidity,liq_ratio,liq_ratio_max_in_window,flood_duration_ms,side,fill_price,fill_usdc,binance_volume_5s,buyer_ratio_5s,up_total_bid_depth,up_total_ask_depth,up_bid_levels,up_ask_levels,down_total_bid_depth,down_total_ask_depth,down_bid_levels,down_ask_levels"
            )?;
            file.flush()?;
        }
        Ok(file)
    }

    fn btc_change_secs(&self, now: Instant, secs_back: u64) -> f64 {
        let current = self.last_binance_price;
        if current <= 0.0 {
            return 0.0;
        }
        let target = now
            .checked_sub(Duration::from_secs(secs_back))
            .unwrap_or(now);
        // Use the last sample at-or-before the target time.
        let mut best: Option<f64> = None;
        for (t, p, _, _) in self.binance_history.iter() {
            if *t <= target {
                best = Some(*p);
            } else {
                break;
            }
        }
        match best {
            Some(past) if past > 0.0 => current - past,
            _ => 0.0,
        }
    }

    fn binance_volume_secs(&self, now: Instant, secs_back: u64) -> f64 {
        let cutoff = now
            .checked_sub(Duration::from_secs(secs_back))
            .unwrap_or(now);
        self.binance_history
            .iter()
            .filter(|(t, _, _, _)| *t >= cutoff)
            .map(|(_, _, q, _)| q)
            .sum()
    }

    fn buyer_ratio_secs(&self, now: Instant, secs_back: u64) -> f64 {
        let cutoff = now
            .checked_sub(Duration::from_secs(secs_back))
            .unwrap_or(now);
        let recent: Vec<_> = self
            .binance_history
            .iter()
            .filter(|(t, _, _, _)| *t >= cutoff)
            .collect();
        if recent.is_empty() {
            return 0.5;
        }
        let buyer_initiated = recent.iter().filter(|(_, _, _, m)| !m).count();
        buyer_initiated as f64 / recent.len() as f64
    }

    fn liq_ratio_extreme_for_side(&self, side: &str) -> f64 {
        match side {
            "yes" => {
                if self.liq_ratio_window_min.is_finite() {
                    self.liq_ratio_window_min
                } else {
                    0.0
                }
            }
            "no" => self.liq_ratio_window_max,
            _ => 0.0,
        }
    }

    fn flood_duration_ms(&self, now: Instant) -> i64 {
        self.flood_started_at
            .map(|t| now.duration_since(t).as_millis() as i64)
            .unwrap_or(0)
    }

    fn write_crash_context_row(
        &self,
        ts: &str,
        market_slug: &str,
        tr_ms: i64,
        reason: &str,
        side: &str,
        liq_ratio: f64,
        fill_price: f64,
        fill_usdc: f64,
    ) {
        let now = Instant::now();
        let btc_price = self.last_binance_price;
        let strike_price = self.strike_price.unwrap_or(0.0);
        let btc_distance_from_strike = if strike_price > 0.0 && btc_price > 0.0 {
            btc_price - strike_price
        } else {
            0.0
        };
        let btc_change_5s = self.btc_change_secs(now, 5);
        let btc_change_10s = self.btc_change_secs(now, 10);
        let oracle_price = self.last_oracle_price;
        let oracle_lag = if btc_price > 0.0 && oracle_price > 0.0 {
            btc_price - oracle_price
        } else {
            0.0
        };

        let yes_mid = if self.last_yes_ask > 0.0 && self.last_yes_bid > 0.0 {
            (self.last_yes_ask + self.last_yes_bid) / 2.0
        } else {
            0.0
        };
        let no_mid = if self.last_no_ask > 0.0 && self.last_no_bid > 0.0 {
            (self.last_no_ask + self.last_no_bid) / 2.0
        } else {
            0.0
        };

        let liq_ratio_max_in_window = self.liq_ratio_extreme_for_side(side);
        let flood_duration_ms = self.flood_duration_ms(now);
        let binance_volume_5s = self.binance_volume_secs(now, 5);
        let buyer_ratio_5s = self.buyer_ratio_secs(now, 5);
        let up_total_bid_depth = self.up_book.total_bid_depth;
        let up_total_ask_depth = self.up_book.total_ask_depth;
        let up_bid_levels = self.up_book.bid_levels;
        let up_ask_levels = self.up_book.ask_levels;
        let down_total_bid_depth = self.down_book.total_bid_depth;
        let down_total_ask_depth = self.down_book.total_ask_depth;
        let down_bid_levels = self.down_book.bid_levels;
        let down_ask_levels = self.down_book.ask_levels;

        // fill_price semantics (research-only):
        // - traded / partial_fill: actual entry fill price
        // - invalid_price_state / route_b_ceiling / route_b_valley / route_b_band_side / route_b_no_band:
        //   rejected touch ask (Route B / fill gates)
        // - all other reasons: 0.0
        let _ = (reason, fill_price); // reason is logged; keep comment tightly coupled.

        let path = CONTEXT_CSV_PATH;
        let mut file = match Self::open_crash_context_csv_append(path) {
            Ok(f) => f,
            Err(e) => {
                eprintln!("crash_arb: failed to open {path} for append: {e}");
                return;
            }
        };
        if let Err(e) = writeln!(
            &mut file,
            "{},{},{},{},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{},{},{},{},{}",
            ts,
            market_slug,
            tr_ms,
            reason,
            btc_price,
            strike_price,
            btc_distance_from_strike,
            btc_change_5s,
            btc_change_10s,
            oracle_price,
            oracle_lag,
            self.last_yes_ask,
            self.last_yes_bid,
            yes_mid,
            self.last_no_ask,
            self.last_no_bid,
            no_mid,
            self.last_yes_ask_liquidity,
            self.last_no_ask_liquidity,
            liq_ratio,
            liq_ratio_max_in_window,
            flood_duration_ms,
            side,
            fill_price,
            fill_usdc,
            binance_volume_5s,
            buyer_ratio_5s,
            up_total_bid_depth,
            up_total_ask_depth,
            up_bid_levels,
            up_ask_levels,
            down_total_bid_depth,
            down_total_ask_depth,
            down_bid_levels,
            down_ask_levels
        ) {
            eprintln!("crash_arb: failed to write context row to {path}: {e}");
        }
    }

    fn write_signal_and_context(
        &self,
        ts: &str,
        market_slug: &str,
        tr_ms: i64,
        fill_price: f64,
        fill_liquidity: f64,
        liq_ratio: f64,
        side: &str,
        reason: &str,
        fill_usdc: f64,
    ) {
        write_crash_signal_csv(
            ts,
            market_slug,
            tr_ms,
            fill_price,
            fill_liquidity,
            liq_ratio,
            self.last_yes_ask,
            self.last_yes_ask_liquidity,
            self.last_no_ask,
            self.last_no_ask_liquidity,
            side,
            reason,
            fill_usdc,
        );
        self.write_crash_context_row(
            ts,
            market_slug,
            tr_ms,
            reason,
            side,
            liq_ratio,
            fill_price,
            fill_usdc,
        );
    }

    /// Diagnostic-only CSV row: no fill, empty side, YES/NO columns from current CLOB state.
    fn write_crash_signal_diagnostic_row(
        &self,
        ts: &str,
        market_slug: &str,
        tr_ms: i64,
        liq_ratio: f64,
        reason: &str,
    ) {
        self.write_signal_and_context(
            ts,
            market_slug,
            tr_ms,
            0.0,
            0.0,
            liq_ratio,
            "",
            reason,
            0.0,
        );
    }

    fn liq_ratio_and_legs(&self) -> (f64, bool, bool) {
        let yes_liq = self.last_yes_ask_liquidity;
        let no_liq = self.last_no_ask_liquidity;
        let liq_ratio = if no_liq > 0.0 {
            yes_liq / no_liq
        } else {
            9999.0
        };
        let buy_yes = liq_ratio < 0.10
            && self.last_yes_ask >= 0.05
            && self.last_yes_ask <= 0.95;
        let buy_no = liq_ratio > 10.0
            && self.last_no_ask >= 0.05
            && self.last_no_ask <= 0.95;
        (liq_ratio, buy_yes, buy_no)
    }

    /// Resolve YES vs NO from BTC distance to oracle strike; tie at zero uses liq_ratio direction.
    fn resolved_side_from_btc_distance(&self, buy_yes: bool, buy_no: bool) -> Option<OutcomeSide> {
        let strike = self.strike_price?;
        let d = self.last_binance_price - strike;
        if d > 0.0 {
            Some(OutcomeSide::Yes)
        } else if d < 0.0 {
            Some(OutcomeSide::No)
        } else if buy_yes {
            Some(OutcomeSide::Yes)
        } else if buy_no {
            Some(OutcomeSide::No)
        } else {
            None
        }
    }

    fn chosen_ask_in_range(&self, side: OutcomeSide) -> bool {
        match side {
            OutcomeSide::Yes => {
                self.yes_book_ready
                    && self.last_yes_ask >= 0.05
                    && self.last_yes_ask <= 0.95
            }
            OutcomeSide::No => {
                self.no_book_ready
                    && self.last_no_ask >= 0.05
                    && self.last_no_ask <= 0.95
            }
        }
    }

    fn diagnostic_reason(&self, liq_ratio: f64, buy_yes: bool, buy_no: bool) -> &'static str {
        if !self.yes_book_ready || !self.no_book_ready {
            return "no_book";
        }
        if liq_ratio >= 0.10 && liq_ratio <= 10.0 {
            return "ratio_in_range";
        }
        if liq_ratio < 0.10 && !buy_yes {
            return "price_out_of_range";
        }
        if liq_ratio > 10.0 && !buy_no {
            return "price_out_of_range";
        }
        "ratio_in_range"
    }

    async fn sync_status(&mut self) {
        let pending = self.pending.as_ref();
        let position = pending.map(|p| {
            let side_str = match p.side {
                OutcomeSide::Yes => "up",
                OutcomeSide::No => "down",
            };
            let cur = match p.side {
                OutcomeSide::Yes => self.last_yes_ask,
                OutcomeSide::No => self.last_no_ask,
            };
            PositionView {
                side: side_str.to_string(),
                entry_price: p.fill_price,
                current_price: cur,
                size_shares: p.shares_bought,
                pnl: 0.0,
                hold_secs: 0,
            }
        });

        let state = if let Some(p) = pending {
            match p.side {
                OutcomeSide::Yes => "PendingYes".to_string(),
                OutcomeSide::No => "PendingNo".to_string(),
            }
        } else {
            "Idle".to_string()
        };

        let mut snap = StatusSnapshot {
            coin: self.coin.clone(),
            paper: self.paper,
            binance_price: (self.last_binance_price > 0.0).then_some(self.last_binance_price),
            binance_last_tick: self.last_binance_tick.clone(),
            oracle_price: (self.last_oracle_price > 0.0).then_some(self.last_oracle_price),
            target_exit_price: None,
            state,
            trades_closed: (self.wins + self.losses) as u32,
            total_pnl_usdc: self.total_pnl_usdc,
            up: self.up_book.clone(),
            down: self.down_book.clone(),
            position,
            recent_events: self.log_buffer.snapshot(),
            ..StatusSnapshot::default()
        };
        snap.last_book_ts = self.last_book_rx_at;

        let mut g = self.status.write().await;
        *g = snap;
    }

    /// Run until Ctrl+C; flushes any pending trade before return.
    pub async fn run(&mut self) -> Result<()> {
        self.sync_status().await;
        self.recover_pending_gamma_resolutions();
        loop {
            // `biased`: when several branches are ready, poll in source order (not random).
            // Prefer `book_rx` before Binance so we do not drop order book snapshots via
            // broadcast `Lagged` when ticks arrive faster than we can run the loop (both sides
            // must stay fresh for the TUI and signal).
            tokio::select! {
                biased;
                _ = tokio::signal::ctrl_c() => {
                    self.flush_pending_shutdown().await?;
                    return Ok(());
                }
                msg = self.resolution_rx.recv() => {
                    if let Some(update) = msg {
                        self.apply_resolution_update(update);
                        self.sync_status().await;
                    }
                }
                recv = self.book_rx.recv() => {
                    match recv {
                        Ok(snapshot) => {
                            self.on_book(snapshot).await?;
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => {
                            self.flush_pending_shutdown().await?;
                            return Ok(());
                        }
                    }
                }
                recv = self.binance_rx.recv() => {
                    match recv {
                        Ok(tick) => {
                            let (p, dir, qty, buyer_is_maker) = match tick {
                                BinanceTick::Up(price, quantity, m) => (price, "Up", quantity, m),
                                BinanceTick::Down(price, quantity, m) => (price, "Down", quantity, m),
                            };
                            self.last_binance_tick = Some(dir.to_string());
                            if p > 0.0 {
                                self.last_binance_price = p;
                                let now = Instant::now();
                                self.binance_history
                                    .push_back((now, p, qty, buyer_is_maker));
                                while let Some((t, _, _, _)) = self.binance_history.front().copied() {
                                    if now.duration_since(t) > Duration::from_secs(15) {
                                        self.binance_history.pop_front();
                                    } else {
                                        break;
                                    }
                                }
                            }
                            self.on_pulse().await?;
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => {
                            self.flush_pending_shutdown().await?;
                            return Ok(());
                        }
                    }
                }
                recv = self.oracle_rx.recv() => {
                    match recv {
                        Ok(p) if p > 0.0 => {
                            self.last_oracle_price = p;
                            if let Some(m) = self.market_manager.current_market().await {
                                self.try_capture_strike_for_market(&m);
                            }
                            self.sync_status().await;
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => {
                            self.flush_pending_shutdown().await?;
                            return Ok(());
                        }
                    }
                }
                recv = self.market_change_rx.recv() => {
                    match recv {
                        Ok((old_slug, _new_slug)) => {
                            self.on_market_change(&old_slug).await?;
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => {
                            self.flush_pending_shutdown().await?;
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    /// First oracle price while `time_remaining_ms` is in 280_000..=300_000 (same as `research_resolution`).
    fn try_capture_strike_for_market(&mut self, market: &MarketInfo) {
        if self.strike_price.is_some() {
            return;
        }
        let p = self.last_oracle_price;
        if p <= 0.0 {
            return;
        }
        let tr = time_remaining_ms(market);
        if (280_000..=300_000).contains(&tr) {
            self.strike_price = Some(p);
        }
    }

    fn snapshot_side_book(snapshot: &OrderbookSnapshot) -> SideBookView {
        let depth = 5usize;
        let total_bid_depth: f64 = snapshot.bids.iter().map(|l| l.size).sum();
        let total_ask_depth: f64 = snapshot.asks.iter().map(|l| l.size).sum();
        let bid_levels = snapshot.bids.len();
        let ask_levels = snapshot.asks.len();
        let bids: Vec<(f64, f64)> = snapshot
            .bids
            .iter()
            .take(depth)
            .map(|l| (l.price, l.size))
            .collect();
        let asks: Vec<(f64, f64)> = snapshot
            .asks
            .iter()
            .take(depth)
            .map(|l| (l.price, l.size))
            .collect();
        let best_bid = snapshot.bids.first().map(|l| l.price);
        let best_ask = snapshot.asks.first().map(|l| l.price);
        let (mid, spread) = match (best_bid, best_ask) {
            (Some(b), Some(a)) if b > 0.0 && a > 0.0 && a < 1.0 => ((b + a) / 2.0, (a - b).max(0.0)),
            (_, Some(a)) if a > 0.0 && a < 1.0 => (a, 0.0),
            (Some(b), _) if b > 0.0 => (b, 0.0),
            _ => (0.0, 0.0),
        };
        SideBookView {
            bids,
            asks,
            mid,
            spread,
            total_bid_depth,
            total_ask_depth,
            bid_levels,
            ask_levels,
        }
    }

    async fn on_book(&mut self, snapshot: OrderbookSnapshot) -> Result<()> {
        let Some(market) = self.market_manager.current_market().await else {
            return Ok(());
        };
        let aid = snapshot.asset_id.as_str();
        let is_up = Some(aid) == market.up_token();
        let is_down = Some(aid) == market.down_token();

        if !is_up && !is_down {
            return Ok(());
        }

        self.last_book_rx_at = Some(Instant::now());

        if is_up {
            self.up_book = Self::snapshot_side_book(&snapshot);
            let best_ask = snapshot.asks.first().map(|a| a.price).unwrap_or(0.0);
            let best_bid = snapshot.bids.first().map(|b| b.price).unwrap_or(0.0);
            let liq = snapshot.asks.first().map(|a| a.size).unwrap_or(0.0);
            if best_ask > 0.0 && best_ask < 1.0 {
                self.last_yes_ask = best_ask;
                self.last_yes_ask_liquidity = liq;
                self.last_yes_bid = if best_bid > 0.0 { best_bid } else { 0.0 };
                let was_ready = self.yes_book_ready;
                self.yes_book_ready = true;
                if !was_ready {
                    self.push_event(format!(
                        "YES book ready: ask={:.4} liq={:.2}",
                        self.last_yes_ask, self.last_yes_ask_liquidity
                    ));
                }
            }
        } else {
            self.down_book = Self::snapshot_side_book(&snapshot);
            let best_ask = snapshot.asks.first().map(|a| a.price).unwrap_or(0.0);
            let best_bid = snapshot.bids.first().map(|b| b.price).unwrap_or(0.0);
            let liq = snapshot.asks.first().map(|a| a.size).unwrap_or(0.0);
            if best_ask > 0.0 && best_ask < 1.0 {
                self.last_no_ask = best_ask;
                self.last_no_ask_liquidity = liq;
                self.last_no_bid = if best_bid > 0.0 { best_bid } else { 0.0 };
                let was_ready = self.no_book_ready;
                self.no_book_ready = true;
                if !was_ready {
                    self.push_event(format!(
                        "NO book ready: ask={:.4} liq={:.2}",
                        self.last_no_ask, self.last_no_ask_liquidity
                    ));
                }
            }
        }

        self.on_pulse().await?;
        self.sync_status().await;
        Ok(())
    }

    async fn on_pulse(&mut self) -> Result<()> {
        let Some(market) = self.market_manager.current_market().await else {
            return Ok(());
        };
        self.try_capture_strike_for_market(&market);
        let tr_ms = time_remaining_ms(&market);
        let slug = market.slug.as_str();

        let in_window = tr_ms > 0 && tr_ms <= 20_000;
        let (liq_ratio, buy_yes, buy_no) = self.liq_ratio_and_legs();
        if liq_ratio > 0.0 {
            self.liq_ratio_window_min = self.liq_ratio_window_min.min(liq_ratio);
            self.liq_ratio_window_max = self.liq_ratio_window_max.max(liq_ratio);
        }
        let ratio_flood = liq_ratio < 0.10 || liq_ratio > 10.0;
        if ratio_flood {
            if self.flood_started_at.is_none() {
                self.flood_started_at = Some(Instant::now());
            }
        } else {
            self.flood_started_at = None;
        }
        let liquidity_ok = buy_yes || buy_no;
        if in_window
            && liquidity_ok
            && self.strike_price.is_none()
            && !self.traded_this_market
            && !self.no_strike_diagnostic_logged
        {
            self.no_strike_diagnostic_logged = true;
            self.signal_csv_diagnostic_logged = true;
            let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
            self.write_crash_signal_diagnostic_row(&ts, slug, tr_ms, liq_ratio, "no_strike");
        }
        let raw_resolved = if liquidity_ok {
            self.resolved_side_from_btc_distance(buy_yes, buy_no)
        } else {
            None
        };
        let entry_side = raw_resolved.filter(|s| self.chosen_ask_in_range(*s));
        if in_window
            && liquidity_ok
            && self.strike_price.is_some()
            && raw_resolved.is_some()
            && entry_side.is_none()
            && !self.traded_this_market
            && !self.chosen_leg_invalid_logged
        {
            self.chosen_leg_invalid_logged = true;
            self.signal_csv_diagnostic_logged = true;
            let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
            self.write_crash_signal_diagnostic_row(&ts, slug, tr_ms, liq_ratio, "price_out_of_range");
        }
        let signal =
            in_window && entry_side.is_some() && !self.traded_this_market;

        if !signal {
            self.signal_armed = None;
        }

        if signal && !self.last_signal_eval_true {
            self.opportunities_seen += 1;
        }
        self.last_signal_eval_true = signal;

        if !self.traded_this_market && !self.outside_window_diagnostic_logged && tr_ms > 20_000 {
            self.outside_window_diagnostic_logged = true;
            let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
            self.write_crash_signal_diagnostic_row(
                &ts, slug, tr_ms, liq_ratio, "outside_window",
            );
        }

        if in_window
            && !signal
            && !self.traded_this_market
            && !self.signal_csv_diagnostic_logged
        {
            self.signal_csv_diagnostic_logged = true;
            let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
            let reason = if !self.yes_book_ready || !self.no_book_ready {
                "no_book"
            } else {
                self.diagnostic_reason(liq_ratio, buy_yes, buy_no)
            };
            self.write_crash_signal_diagnostic_row(&ts, slug, tr_ms, liq_ratio, reason);
        }

        if self.traded_this_market
            && in_window
            && entry_side.is_some()
            && !self.already_traded_csv_logged
        {
            self.already_traded_csv_logged = true;
            let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
            self.write_crash_signal_diagnostic_row(&ts, slug, tr_ms, liq_ratio, "already_traded");
        }

        if signal {
            if let Some(side) = entry_side {
                let current_ask = match side {
                    OutcomeSide::Yes => self.last_yes_ask,
                    OutcomeSide::No => self.last_no_ask,
                };

                let stale = match self.signal_armed {
                    None => {
                        self.signal_armed = Some((side, current_ask));
                        false
                    }
                    Some((armed_side, _armed_ask)) if armed_side != side => {
                        // Entry leg changed (e.g. ratio crossed); re-anchor — do not compare across YES vs NO asks.
                        self.signal_armed = Some((side, current_ask));
                        false
                    }
                    Some((_armed_side, armed_ask)) => (current_ask - armed_ask).abs() > 0.10,
                };
                if stale {
                    let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
                    self.write_crash_signal_diagnostic_row(
                        &ts, slug, tr_ms, liq_ratio, "signal_stale",
                    );
                    self.traded_this_market = true;
                    self.signal_armed = None;
                    self.sync_status().await;
                    return Ok(());
                }
                self.execute_buy(&market, tr_ms, side).await?;
            }
        }
        self.sync_status().await;
        Ok(())
    }

    async fn execute_buy(
        &mut self,
        market: &MarketInfo,
        tr_ms: i64,
        side: OutcomeSide,
    ) -> Result<()> {
        let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
        if self.strike_price.is_none() {
            self.write_signal_and_context(
                &ts,
                &market.slug,
                tr_ms,
                0.0,
                0.0,
                self.liq_ratio_and_legs().0,
                "",
                "no_strike",
                0.0,
            );
            self.push_event("Skipped: no oracle strike captured (no_strike).".to_string());
            return Ok(());
        }
        let (fill_price, liq, liq_ratio) = {
            let (r, _, _) = self.liq_ratio_and_legs();
            match side {
                OutcomeSide::Yes => (self.last_yes_ask, self.last_yes_ask_liquidity, r),
                OutcomeSide::No => (self.last_no_ask, self.last_no_ask_liquidity, r),
            }
        };

        if !self.paper {
            self.push_event(
                "live mode: CLOB place_order not implemented in Rust stub; skipped.".to_string(),
            );
            return Ok(());
        }

        let btc_price = self.last_binance_price;
        let strike = self.strike_price.unwrap();

        if btc_price <= 0.0 || strike <= 0.0 {
            self.write_signal_and_context(
                &ts,
                &market.slug,
                tr_ms,
                fill_price,
                liq,
                liq_ratio,
                side.as_str(),
                "invalid_price_state",
                0.0,
            );
            self.push_event(format!(
                "Skipped: invalid price state — btc {:.8} strike {:.8}.",
                btc_price, strike
            ));
            return Ok(());
        }

        if let Some((csv_reason, tui)) = route_b_skip(fill_price, side) {
            self.write_signal_and_context(
                &ts,
                &market.slug,
                tr_ms,
                fill_price,
                liq,
                liq_ratio,
                side.as_str(),
                csv_reason,
                0.0,
            );
            self.push_event(tui);
            return Ok(());
        }

        // Use the configured max size for the existing out-of-range guard.
        let (shares, _fee_shares) = sizing::usdc_to_shares(self.cfg.position_size_usdc, fill_price);
        let fill_liq_usdc = fill_price * liq;

        if shares <= 0.0 {
            if !self.signal_csv_diagnostic_logged {
                self.signal_csv_diagnostic_logged = true;
                self.write_crash_signal_diagnostic_row(
                    &ts,
                    &market.slug,
                    tr_ms,
                    liq_ratio,
                    "price_out_of_range",
                );
            }
            return Ok(());
        }

        let available_usdc = fill_liq_usdc.max(0.0);
        if available_usdc < 1.0 {
            if !self.signal_csv_diagnostic_logged {
                self.signal_csv_diagnostic_logged = true;
                self.write_crash_signal_diagnostic_row(
                    &ts,
                    &market.slug,
                    tr_ms,
                    liq_ratio,
                    "insufficient_liquidity",
                );
            }
            self.push_event(format!(
                "Skipped: insufficient ask liquidity — {:.4} USDC available at touch (< 1.00).",
                available_usdc
            ));
            return Ok(());
        }

        let fill_usdc = available_usdc.clamp(1.0, self.cfg.position_size_usdc);
        let (shares, _fee_shares) = sizing::usdc_to_shares(fill_usdc, fill_price);
        if shares <= 0.0 {
            // Defensive: should not happen if `fill_price` is valid, but keep behavior safe.
            if !self.signal_csv_diagnostic_logged {
                self.signal_csv_diagnostic_logged = true;
                self.write_crash_signal_diagnostic_row(
                    &ts,
                    &market.slug,
                    tr_ms,
                    liq_ratio,
                    "price_out_of_range",
                );
            }
            return Ok(());
        }

        let reason = if fill_usdc + 1e-9 < self.cfg.position_size_usdc {
            "partial_fill"
        } else {
            "traded"
        };
        self.write_signal_and_context(
            &ts,
            &market.slug,
            tr_ms,
            fill_price,
            liq,
            liq_ratio,
            side.as_str(),
            reason,
            fill_usdc,
        );

        let cost_usdc = fill_usdc;
        self.pending = Some(PendingTrade {
            market_slug: market.slug.clone(),
            timestamp_ms: now_ms_u128(),
            time_remaining_ms: tr_ms,
            fill_price,
            fill_liquidity: liq,
            shares_bought: shares,
            cost_usdc,
            liq_ratio_at_entry: liq_ratio,
            side,
        });
        self.signal_armed = None;
        self.traded_this_market = true;
        self.trades_taken += 1;
        let label = match side {
            OutcomeSide::Yes => "YES",
            OutcomeSide::No => "NO",
        };
        self.push_event(format!(
            "Paper BUY {} @ {:.4} ({:.4} net shares, {:.4} USDC) [liq {:.4} USDC at touch]",
            label,
            fill_price,
            shares,
            cost_usdc,
            fill_liq_usdc
        ));
        Ok(())
    }

    fn reset_for_new_market(&mut self) {
        self.strike_price = None;
        self.window_open_binance = (self.last_binance_price > 0.0).then_some(self.last_binance_price);
        self.flood_started_at = None;
        self.liq_ratio_window_min = f64::INFINITY;
        self.liq_ratio_window_max = 0.0;
        self.traded_this_market = false;
        self.last_signal_eval_true = false;
        self.outside_window_diagnostic_logged = false;
        self.signal_csv_diagnostic_logged = false;
        self.already_traded_csv_logged = false;
        self.no_strike_diagnostic_logged = false;
        self.chosen_leg_invalid_logged = false;
        self.last_yes_ask = 1.0;
        self.last_yes_ask_liquidity = 0.0;
        self.yes_book_ready = false;
        self.last_no_ask = 1.0;
        self.last_no_ask_liquidity = 0.0;
        self.no_book_ready = false;
        self.last_yes_bid = 0.0;
        self.last_no_bid = 0.0;
        self.last_book_rx_at = None;
        self.up_book = SideBookView::default();
        self.down_book = SideBookView::default();
        self.signal_armed = None;
    }

    async fn on_market_change(&mut self, old_slug: &str) -> Result<()> {
        let final_binance = self.last_binance_price;
        self.flush_pending_for_slug(old_slug, final_binance).await?;
        self.reset_for_new_market();
        self.sync_status().await;
        Ok(())
    }

    async fn flush_pending_shutdown(&mut self) -> Result<()> {
        let slug = self
            .pending
            .as_ref()
            .map(|p| p.market_slug.clone())
            .unwrap_or_default();
        if slug.is_empty() {
            return Ok(());
        }
        let final_binance = self.last_binance_price;
        self.flush_pending_for_slug(&slug, final_binance).await?;
        Ok(())
    }

    async fn flush_pending_for_slug(&mut self, slug: &str, _final_binance: f64) -> Result<()> {
        let pending = match self.pending.take() {
            Some(p) if p.market_slug == slug => p,
            Some(p) => {
                self.pending = Some(p);
                return Ok(());
            }
            None => {
                return Ok(());
            }
        };

        let slug_for_msg = pending.market_slug.clone();
        let resolved = "pending_gamma";
        let pnl_usdc = 0.0;

        let inflight_key = (pending.timestamp_ms, pending.market_slug.clone());
        let path = CSV_PATH;
        {
            let _lock = self.csv_trades_lock.lock().unwrap();
            let mut file = Self::open_crash_trades_csv_append(path).map_err(|e| {
                eprintln!("crash_arb: failed to open {path} for trade flush: {e}");
                e
            })?;
            if let Err(e) = writeln!(
                &mut file,
                "{},{},{},{:.8},{:.8},{:.8},{:.8},{:.8},{},{},{}",
                pending.timestamp_ms,
                pending.market_slug,
                pending.time_remaining_ms,
                pending.fill_price,
                pending.fill_liquidity,
                pending.shares_bought,
                pending.cost_usdc,
                pending.liq_ratio_at_entry,
                pending.side.as_str(),
                resolved,
                pnl_usdc
            ) {
                eprintln!("crash_arb: failed to write trade row to {path}: {e}");
                return Err(e.into());
            }
            if let Err(e) = file.flush() {
                eprintln!("crash_arb: failed to flush {path}: {e}");
                return Err(e.into());
            }
        }

        self.gamma_inflight.insert(inflight_key);
        self.spawn_gamma_resolution_task(
            pending.timestamp_ms,
            pending.market_slug.clone(),
            pending.side,
            pending.shares_bought,
            pending.cost_usdc,
        );

        self.push_event(format!(
            "Closed {} (paper): booked pending_gamma (last YES ask {:.4}); Gamma will settle PnL.",
            slug_for_msg, self.last_yes_ask
        ));

        self.sync_status().await;
        Ok(())
    }
}
