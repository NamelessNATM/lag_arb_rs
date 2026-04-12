//! Paper crash-arb: late-window Polymarket YES (up token) entries when the ask is in (0, 0.14),
//! Binance spot is below the captured strike, and ask-side liquidity meets the minimum on 5m markets.
//!
//! ## Paper vs on-chain resolution
//! Strike capture and settlement in this module use **RTDS `crypto_prices`**
//! (Binance-indexed spot via Polymarket’s feed; see [`crate::oracle`]). Real
//! Polymarket markets resolve from the market’s **official oracle / UMA**
//! process, which can disagree with Binance spot. Treat PnL here as a
//! best-effort simulation, not a guarantee of live outcomes.

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use chrono::Utc;
use tokio::sync::broadcast;

use crate::binance::BinanceTick;
use crate::polymarket::{ClobClient, MarketInfo, MarketManager, OrderbookSnapshot};
use crate::sizing;
use crate::tui::{RecentLogBuffer, SharedStatus, PositionView, SideBookView, StatusSnapshot};

const CSV_PATH: &str = "crash_trades.csv";
const SIGNAL_CSV_PATH: &str = "crash_signals.csv";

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

fn write_crash_signal_csv(
    timestamp: &str,
    market_slug: &str,
    tr_ms: i64,
    yes_ask: f64,
    yes_ask_liquidity: f64,
    usdc_available: f64,
    strike_price: f64,
    binance_price: f64,
    binance_vs_strike: f64,
    reason: &str,
) {
    let path = SIGNAL_CSV_PATH;
    let write_header = !std::path::Path::new(path).exists();
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        if write_header {
            let _ = writeln!(
                file,
                "timestamp,market_slug,time_remaining_ms,yes_ask,yes_ask_liquidity,usdc_available,strike_price,binance_price,binance_vs_strike,reason"
            );
        }
        let _ = writeln!(
            file,
            "{},{},{},{:.8},{:.8},{:.8},{:.2},{:.2},{:.2},{}",
            timestamp,
            market_slug,
            tr_ms,
            yes_ask,
            yes_ask_liquidity,
            usdc_available,
            strike_price,
            binance_price,
            binance_vs_strike,
            reason
        );
    }
}

#[derive(Debug, Clone)]
struct PendingTrade {
    market_slug: String,
    timestamp_ms: u128,
    time_remaining_ms: i64,
    binance_price_at_entry: f64,
    yes_ask: f64,
    yes_ask_liquidity: f64,
    shares_bought: f64,
    cost_usdc: f64,
    /// Strike captured for this market window (oracle in 280s–300s remaining); used at flush.
    strike: Option<f64>,
}

pub struct SessionStats {
    pub opportunities_seen: u64,
    pub trades_taken: u64,
    pub wins: u64,
    pub losses: u64,
    pub total_pnl_usdc: f64,
}

/// 5m panic-leg paper strategy: one trade per market max; CSV row written on market change or shutdown.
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
    size_usdc: f64,
    min_fill_usdc: f64,

    last_binance_price: f64,
    last_oracle_price: f64,
    last_binance_tick: Option<String>,
    strike_price: Option<f64>,
    traded_this_market: bool,
    last_signal_eval_true: bool,
    /// One non-trade diagnostic row per market, only during the trade window
    /// (`2_000..=10_000` ms remaining): `in_window && !signal && !traded_this_market`.
    signal_csv_diagnostic_logged: bool,
    /// One `already_traded` row per market when late-window conditions repeat after a fill.
    already_traded_csv_logged: bool,

    last_yes_ask: f64,
    last_yes_ask_liquidity: f64,
    yes_book_ready: bool,
    /// Last time we processed any UP-token order book snapshot from `book_rx` (WS path).
    last_up_book_rx_at: Option<Instant>,
    up_book: SideBookView,

    pending: Option<PendingTrade>,
    csv_file: Option<std::fs::File>,
    log_buffer: RecentLogBuffer,

    pub opportunities_seen: u64,
    pub trades_taken: u64,
    pub wins: u64,
    pub losses: u64,
    pub total_pnl_usdc: f64,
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
        size_usdc: f64,
        min_fill_usdc: f64,
    ) -> Result<Self> {
        let book_rx = market_manager.subscribe_books();
        let market_change_rx = market_manager.subscribe_market_changes();
        let csv_file = Self::open_csv_append()?;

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
            size_usdc,
            min_fill_usdc,
            last_binance_price: 0.0,
            last_oracle_price: 0.0,
            last_binance_tick: None,
            strike_price: None,
            traded_this_market: false,
            last_signal_eval_true: false,
            signal_csv_diagnostic_logged: false,
            already_traded_csv_logged: false,
            last_yes_ask: 1.0,
            last_yes_ask_liquidity: 0.0,
            yes_book_ready: false,
            last_up_book_rx_at: None,
            up_book: SideBookView::default(),
            pending: None,
            csv_file: Some(csv_file),
            log_buffer: RecentLogBuffer::new(25),
            opportunities_seen: 0,
            trades_taken: 0,
            wins: 0,
            losses: 0,
            total_pnl_usdc: 0.0,
        })
    }

    fn open_csv_append() -> Result<std::fs::File> {
        let path = CSV_PATH;
        let exists = std::path::Path::new(path).exists();
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if !exists {
            writeln!(
                file,
                "timestamp_ms,market_slug,time_remaining_ms,binance_price_at_entry,strike_price,binance_vs_strike,yes_ask,yes_ask_liquidity,shares_bought,cost_usdc,resolved,pnl_usdc"
            )?;
            file.flush()?;
        }
        Ok(file)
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

    async fn sync_status(&mut self) {
        let pending = self.pending.as_ref();
        let position = pending.map(|p| PositionView {
            side: "up".to_string(),
            entry_price: p.yes_ask,
            current_price: p.yes_ask,
            size_shares: p.shares_bought,
            pnl: 0.0,
            hold_secs: 0,
        });

        let mut snap = StatusSnapshot {
            coin: self.coin.clone(),
            paper: self.paper,
            binance_price: (self.last_binance_price > 0.0).then_some(self.last_binance_price),
            binance_last_tick: self.last_binance_tick.clone(),
            oracle_price: (self.last_oracle_price > 0.0).then_some(self.last_oracle_price),
            target_exit_price: None,
            state: if pending.is_some() {
                "PendingYES".to_string()
            } else {
                "Idle".to_string()
            },
            trades_closed: (self.wins + self.losses) as u32,
            total_pnl_usdc: self.total_pnl_usdc,
            up: self.up_book.clone(),
            down: SideBookView::default(),
            position,
            recent_events: self.log_buffer.snapshot(),
            ..StatusSnapshot::default()
        };
        snap.last_book_ts = self.last_up_book_rx_at;

        let mut g = self.status.write().await;
        *g = snap;
    }

    /// Run until Ctrl+C; flushes any pending trade before return.
    pub async fn run(&mut self) -> Result<()> {
        self.sync_status().await;
        loop {
            // `biased`: when several branches are ready, poll in source order (not random).
            // Keep high-frequency `book_rx` last so Binance/oracle/market updates are not
            // starved by orderbook bursts; both `binance_rx` and `book_rx` call `on_pulse`.
            tokio::select! {
                biased;
                _ = tokio::signal::ctrl_c() => {
                    self.flush_pending_shutdown()?;
                    return Ok(());
                }
                recv = self.binance_rx.recv() => {
                    match recv {
                        Ok(tick) => {
                            let (p, dir) = match tick {
                                BinanceTick::Up(price) => (price, "Up"),
                                BinanceTick::Down(price) => (price, "Down"),
                            };
                            self.last_binance_tick = Some(dir.to_string());
                            if p > 0.0 {
                                self.last_binance_price = p;
                            }
                            self.on_pulse().await?;
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => {
                            self.flush_pending_shutdown()?;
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
                            self.flush_pending_shutdown()?;
                            return Ok(());
                        }
                    }
                }
                recv = self.book_rx.recv() => {
                    match recv {
                        Ok(snapshot) => {
                            self.on_book(snapshot).await?;
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => {
                            self.flush_pending_shutdown()?;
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
                            self.flush_pending_shutdown()?;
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
        }
    }

    async fn on_book(&mut self, snapshot: OrderbookSnapshot) -> Result<()> {
        let Some(market) = self.market_manager.current_market().await else {
            return Ok(());
        };
        if Some(snapshot.asset_id.as_str()) != market.up_token() {
            return Ok(());
        }
        self.last_up_book_rx_at = Some(Instant::now());
        self.up_book = Self::snapshot_side_book(&snapshot);
        let best_ask = snapshot.asks.first().map(|a| a.price).unwrap_or(0.0);
        let liq = snapshot.asks.first().map(|a| a.size).unwrap_or(0.0);
        if best_ask > 0.0 && best_ask < 1.0 {
            self.last_yes_ask = best_ask;
            self.last_yes_ask_liquidity = liq;
            self.yes_book_ready = true;
        } else {
            self.yes_book_ready = false;
        }
        self.on_pulse().await?;
        self.sync_status().await;
        Ok(())
    }

    fn ask_liquidity_usdc(&self) -> f64 {
        self.last_yes_ask * self.last_yes_ask_liquidity
    }

    async fn on_pulse(&mut self) -> Result<()> {
        let Some(market) = self.market_manager.current_market().await else {
            return Ok(());
        };
        self.try_capture_strike_for_market(&market);
        let tr_ms = time_remaining_ms(&market);
        let slug = market.slug.as_str();

        let in_window = (2_000..=10_000).contains(&tr_ms);
        let liq_usdc = self.ask_liquidity_usdc();
        let price_ok = self.last_yes_ask > 0.0 && self.last_yes_ask < 0.14;
        let depth_ok = liq_usdc >= self.min_fill_usdc;
        let crash_ok = match self.strike_price {
            Some(strike) => self.last_binance_price < strike,
            None => false,
        };

        let signal = in_window
            && self.yes_book_ready
            && price_ok
            && depth_ok
            && crash_ok
            && !self.traded_this_market;

        if signal && !self.last_signal_eval_true {
            self.opportunities_seen += 1;
        }
        self.last_signal_eval_true = signal;

        if in_window
            && !signal
            && !self.traded_this_market
            && !self.signal_csv_diagnostic_logged
        {
            self.signal_csv_diagnostic_logged = true;
            let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
            // In-window but no signal: book and price before strike/crash so we do not
            // log btc_above_strike when the ask was never in band.
            let strike_f = self.strike_price.unwrap_or(0.0);
            let binance_p = self.last_binance_price;
            let bvs = self.last_binance_price - strike_f;
            let reason = if !self.yes_book_ready {
                "no_book"
            } else if !price_ok {
                "ask_not_cheap"
            } else if self.strike_price.is_none() {
                "no_strike"
            } else if !crash_ok {
                "btc_above_strike"
            } else {
                "insufficient_liquidity"
            };
            write_crash_signal_csv(
                &ts,
                slug,
                tr_ms,
                self.last_yes_ask,
                self.last_yes_ask_liquidity,
                liq_usdc,
                strike_f,
                binance_p,
                bvs,
                reason,
            );
        }

        if self.traded_this_market
            && in_window
            && self.yes_book_ready
            && price_ok
            && depth_ok
            && crash_ok
            && !self.already_traded_csv_logged
        {
            self.already_traded_csv_logged = true;
            let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
            let strike_f = self.strike_price.unwrap_or(0.0);
            let binance_p = self.last_binance_price;
            let bvs = self.last_binance_price - strike_f;
            write_crash_signal_csv(
                &ts,
                slug,
                tr_ms,
                self.last_yes_ask,
                self.last_yes_ask_liquidity,
                liq_usdc,
                strike_f,
                binance_p,
                bvs,
                "already_traded",
            );
        }

        if signal {
            self.execute_buy_yes(&market, tr_ms).await?;
        }
        self.sync_status().await;
        Ok(())
    }

    async fn execute_buy_yes(&mut self, market: &MarketInfo, tr_ms: i64) -> Result<()> {
        let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
        let entry = self.last_binance_price;
        let yes_ask_raw = self.last_yes_ask;
        let yes_liq = self.last_yes_ask_liquidity;

        if !self.paper {
            self.push_event(
                "live mode: CLOB place_order not implemented in Rust stub; skipped.".to_string(),
            );
            return Ok(());
        }

        let fill_price = self.last_yes_ask;

        let (shares, _fee_shares) = sizing::usdc_to_shares(self.size_usdc, fill_price);
        let liq_usdc_exec = yes_ask_raw * yes_liq;
        if shares <= 0.0 {
            if !self.signal_csv_diagnostic_logged {
                self.signal_csv_diagnostic_logged = true;
                let strike_f = self.strike_price.unwrap_or(0.0);
                let binance_p = self.last_binance_price;
                let bvs = self.last_binance_price - strike_f;
                write_crash_signal_csv(
                    &ts,
                    &market.slug,
                    tr_ms,
                    yes_ask_raw,
                    yes_liq,
                    liq_usdc_exec,
                    strike_f,
                    binance_p,
                    bvs,
                    "zero_shares",
                );
            }
            return Ok(());
        }

        if yes_liq > 0.0 && yes_liq < shares {
            if !self.signal_csv_diagnostic_logged {
                self.signal_csv_diagnostic_logged = true;
                let strike_f = self.strike_price.unwrap_or(0.0);
                let binance_p = self.last_binance_price;
                let bvs = self.last_binance_price - strike_f;
                write_crash_signal_csv(
                    &ts,
                    &market.slug,
                    tr_ms,
                    yes_ask_raw,
                    yes_liq,
                    liq_usdc_exec,
                    strike_f,
                    binance_p,
                    bvs,
                    "insufficient_liquidity",
                );
            }
            self.push_event(format!(
                "Skipped: insufficient ask liquidity — need {:.4} shares, {:.4} available.",
                shares, yes_liq
            ));
            return Ok(());
        }

        let strike_f = self.strike_price.unwrap_or(0.0);
        let binance_p = self.last_binance_price;
        let bvs = self.last_binance_price - strike_f;
        write_crash_signal_csv(
            &ts,
            &market.slug,
            tr_ms,
            fill_price,
            yes_liq,
            yes_ask_raw * yes_liq,
            strike_f,
            binance_p,
            bvs,
            "traded",
        );

        let cost_usdc = self.size_usdc;
        self.pending = Some(PendingTrade {
            market_slug: market.slug.clone(),
            timestamp_ms: now_ms_u128(),
            time_remaining_ms: tr_ms,
            binance_price_at_entry: entry,
            yes_ask: fill_price,
            yes_ask_liquidity: yes_liq,
            shares_bought: shares,
            cost_usdc,
            strike: self.strike_price,
        });
        self.traded_this_market = true;
        self.trades_taken += 1;
        self.push_event(format!(
            "Paper BUY YES @ {:.4} ({:.4} net shares, {:.4} USDC)",
            fill_price, shares, cost_usdc
        ));
        Ok(())
    }

    fn reset_for_new_market(&mut self) {
        self.strike_price = None;
        self.traded_this_market = false;
        self.last_signal_eval_true = false;
        self.signal_csv_diagnostic_logged = false;
        self.already_traded_csv_logged = false;
        self.last_yes_ask = 1.0;
        self.last_yes_ask_liquidity = 0.0;
        self.yes_book_ready = false;
        self.last_up_book_rx_at = None;
        self.up_book = SideBookView::default();
    }

    async fn on_market_change(&mut self, old_slug: &str) -> Result<()> {
        let final_binance = self.last_binance_price;
        self.flush_pending_for_slug(old_slug, final_binance)?;
        self.reset_for_new_market();
        self.sync_status().await;
        Ok(())
    }

    fn flush_pending_shutdown(&mut self) -> Result<()> {
        let slug = self
            .pending
            .as_ref()
            .map(|p| p.market_slug.clone())
            .unwrap_or_default();
        if slug.is_empty() {
            return Ok(());
        }
        let final_binance = self.last_binance_price;
        self.flush_pending_for_slug(&slug, final_binance)?;
        Ok(())
    }

    fn flush_pending_for_slug(&mut self, slug: &str, final_binance: f64) -> Result<()> {
        eprintln!(
            "flush_pending_for_slug: enter slug={:?} pending.is_some()={} final_binance={} strike_price={:?}",
            slug,
            self.pending.is_some(),
            final_binance,
            self.strike_price
        );
        let pending = match self.pending.take() {
            Some(p) if p.market_slug == slug => p,
            Some(p) => {
                eprintln!(
                    "flush_pending_for_slug: return without write: pending slug mismatch (pending={:?} arg={:?}), restored pending",
                    p.market_slug,
                    slug
                );
                self.pending = Some(p);
                return Ok(());
            }
            None => {
                eprintln!("flush_pending_for_slug: return without write: no pending");
                return Ok(());
            }
        };

        let Some(file) = self.csv_file.as_mut() else {
            eprintln!("flush_pending_for_slug: return without write: csv_file is None");
            return Ok(());
        };

        let strike = pending.strike.unwrap_or(f64::NAN);
        if final_binance > 0.0 && strike.is_finite() {
            let yes_won = final_binance >= strike;
            let pnl = if yes_won {
                pending.shares_bought * 1.0 - pending.cost_usdc
            } else {
                -pending.cost_usdc
            };
            if yes_won {
                self.wins += 1;
            } else {
                self.losses += 1;
            }
            self.total_pnl_usdc += pnl;
            let strike_log = pending.strike.unwrap_or(0.0);
            let bvs_entry = pending.binance_price_at_entry - strike_log;
            writeln!(
                file,
                "{},{},{},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{},{}",
                pending.timestamp_ms,
                pending.market_slug,
                pending.time_remaining_ms,
                pending.binance_price_at_entry,
                strike_log,
                bvs_entry,
                pending.yes_ask,
                pending.yes_ask_liquidity,
                pending.shares_bought,
                pending.cost_usdc,
                yes_won,
                pnl
            )?;
            file.flush()?;
            self.push_event(format!(
                "Settled {}: YES {} | PnL {:.6} USDC",
                pending.market_slug,
                if yes_won { "won" } else { "lost" },
                pnl
            ));
        } else {
            eprintln!(
                "flush_pending_for_slug: return without write: settlement guard failed (need final_binance>0 and finite strike); final_binance={} pending.strike={:?} strike_used={}",
                final_binance,
                pending.strike,
                strike
            );
            eprintln!(
                "crash_arb: dropped pending row for {} (final_binance={}, strike={:?})",
                pending.market_slug, final_binance, pending.strike
            );
        }
        Ok(())
    }
}
