//! Paper crash-arb (Strategy 3): late-window entries on 5m Polymarket markets when YES vs NO
//! **ask-side share liquidity** is imbalanced (`yes_liq / no_liq` below 0.10 or above 10.0) and the
//! buy-side best ask is in `[0.05, 0.95]`. Chooses YES (UP token) or NO (DOWN token) accordingly.
//!
//! ## Paper resolution
//! When a position is flushed (market change or shutdown), `resolved` is inferred from the last
//! observed YES best ask: `Up` if ask ≥ 0.95, `Down` if ask ≤ 0.05, otherwise `pending_manual`
//! (P&L 0 until manually corrected). Oracle / Binance prices are not used for settlement.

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
) {
    let path = SIGNAL_CSV_PATH;
    let write_header = !std::path::Path::new(path).exists();
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        if write_header {
            let _ = writeln!(
                file,
                "timestamp,market_slug,time_remaining_ms,fill_price,fill_liquidity,liq_ratio,yes_ask,yes_ask_liquidity,no_ask,no_ask_liquidity,side,reason"
            );
        }
        let _ = writeln!(
            file,
            "{},{},{},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{},{}",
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
            reason
        );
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
    size_usdc: f64,
    /// Reserved (not used by Strategy 3 signal); kept for CLI compatibility.
    #[allow(dead_code)]
    min_fill_usdc: f64,

    last_binance_price: f64,
    last_oracle_price: f64,
    last_binance_tick: Option<String>,
    strike_price: Option<f64>,
    traded_this_market: bool,
    last_signal_eval_true: bool,
    /// One non-trade diagnostic row when `time_remaining_ms > 20_000` (before entry window).
    outside_window_diagnostic_logged: bool,
    /// One non-trade diagnostic row during the entry window (`0 < tr_ms <= 20_000`).
    signal_csv_diagnostic_logged: bool,
    /// One `already_traded` row per market when window conditions repeat after a fill.
    already_traded_csv_logged: bool,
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
            outside_window_diagnostic_logged: false,
            signal_csv_diagnostic_logged: false,
            already_traded_csv_logged: false,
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
            opportunities_seen: 0,
            trades_taken: 0,
            wins: 0,
            losses: 0,
            total_pnl_usdc: 0.0,
        })
    }

    fn open_crash_trades_csv_append(path: &str) -> Result<std::fs::File> {
        let exists = std::path::Path::new(path).exists();
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        if !exists {
            writeln!(
                file,
                "timestamp_ms,market_slug,time_remaining_ms,fill_price,fill_liquidity,shares_bought,cost_usdc,liq_ratio_at_entry,side,resolved,pnl_usdc"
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

    /// Diagnostic-only CSV row: no fill, empty side, YES/NO columns from current CLOB state.
    fn write_crash_signal_diagnostic_row(
        &self,
        ts: &str,
        market_slug: &str,
        tr_ms: i64,
        liq_ratio: f64,
        reason: &str,
    ) {
        write_crash_signal_csv(
            ts,
            market_slug,
            tr_ms,
            0.0,
            0.0,
            liq_ratio,
            self.last_yes_ask,
            self.last_yes_ask_liquidity,
            self.last_no_ask,
            self.last_no_ask_liquidity,
            "",
            reason,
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

    /// If both YES and NO legs qualify, prefer YES (spec: deterministic tie-break).
    fn entry_side(&self, buy_yes: bool, buy_no: bool) -> Option<OutcomeSide> {
        if buy_yes {
            Some(OutcomeSide::Yes)
        } else if buy_no {
            Some(OutcomeSide::No)
        } else {
            None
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
            let liq = snapshot.asks.first().map(|a| a.size).unwrap_or(0.0);
            if best_ask > 0.0 && best_ask < 1.0 {
                self.last_yes_ask = best_ask;
                self.last_yes_ask_liquidity = liq;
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
            let liq = snapshot.asks.first().map(|a| a.size).unwrap_or(0.0);
            if best_ask > 0.0 && best_ask < 1.0 {
                self.last_no_ask = best_ask;
                self.last_no_ask_liquidity = liq;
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
        let entry_side = self.entry_side(buy_yes, buy_no);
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

        let (shares, _fee_shares) = sizing::usdc_to_shares(self.size_usdc, fill_price);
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

        if liq > 0.0 && liq < shares {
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
                "Skipped: insufficient ask liquidity — need {:.4} shares, {:.4} available.",
                shares, liq
            ));
            return Ok(());
        }

        write_crash_signal_csv(
            &ts,
            &market.slug,
            tr_ms,
            fill_price,
            liq,
            liq_ratio,
            self.last_yes_ask,
            self.last_yes_ask_liquidity,
            self.last_no_ask,
            self.last_no_ask_liquidity,
            side.as_str(),
            "traded",
        );

        let cost_usdc = self.size_usdc;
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
        self.traded_this_market = false;
        self.last_signal_eval_true = false;
        self.outside_window_diagnostic_logged = false;
        self.signal_csv_diagnostic_logged = false;
        self.already_traded_csv_logged = false;
        self.last_yes_ask = 1.0;
        self.last_yes_ask_liquidity = 0.0;
        self.yes_book_ready = false;
        self.last_no_ask = 1.0;
        self.last_no_ask_liquidity = 0.0;
        self.no_book_ready = false;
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
        eprintln!(
            "flush_pending_for_slug: enter slug={:?} pending.is_some()={}",
            slug,
            self.pending.is_some(),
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

        let slug_for_msg = pending.market_slug.clone();
        let resolved: &'static str = if self.last_yes_ask >= 0.95 {
            "Up"
        } else if self.last_yes_ask <= 0.05 {
            "Down"
        } else {
            "pending_manual"
        };

        let won = match resolved {
            "Up" => pending.side == OutcomeSide::Yes,
            "Down" => pending.side == OutcomeSide::No,
            _ => false,
        };

        let pnl_usdc = match resolved {
            "pending_manual" => 0.0,
            _ => {
                if won {
                    pending.shares_bought - pending.cost_usdc
                } else {
                    -pending.cost_usdc
                }
            }
        };

        if resolved != "pending_manual" {
            if won {
                self.wins += 1;
            } else {
                self.losses += 1;
            }
            self.total_pnl_usdc += pnl_usdc;
        }

        let mut file = Self::open_crash_trades_csv_append(CSV_PATH)?;
        writeln!(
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
        )?;
        file.flush()?;

        if resolved == "pending_manual" {
            self.push_event(format!(
                "Closed {} (paper): last YES ask {:.4} — unresolved (CSV pending_manual, pnl 0).",
                slug_for_msg, self.last_yes_ask
            ));
        } else {
            self.push_event(format!(
                "Closed {} (paper): resolved {} P&L {:.4} USDC (session total {:.4} USDC).",
                slug_for_msg, resolved, pnl_usdc, self.total_pnl_usdc
            ));
        }

        self.sync_status().await;
        Ok(())
    }
}
