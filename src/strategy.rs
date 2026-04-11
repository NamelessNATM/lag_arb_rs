//! Lag arbitrage strategy state machine.
//!
//! Binance provides the leading up/down signal; Polymarket CLOB is the
//! execution venue. The strategy enforces a single position at a time via
//! `BotState` (Idle ⇄ Holding).

use std::time::Instant;

use thiserror::Error;
use tokio::sync::broadcast;

use crate::binance::BinanceTick;
use crate::config::Config;
use crate::polymarket::{
    ClobClient, ClobError, MarketInfo, MarketManager, OrderbookSnapshot, OrderBookResponse,
};
use crate::sizing;
use crate::tui::{PositionView, RecentLogBuffer, SharedStatus};

/// Seconds before market end during which we refuse to open new positions.
const ENDING_SOON_THRESHOLD_SECS: i64 = 60;

#[derive(Debug, Error)]
pub enum StrategyError {
    #[error("Order execution failed: {0}")]
    ExecutionFailed(String),
    #[error("Market expired while holding position")]
    MarketExpired,
    #[error("No active market available")]
    NoActiveMarket,
}

/// Direction of the Polymarket trade.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Side {
    Up,
    Down,
}

/// Single lag-arb position (one trade at a time).
#[derive(Debug, Clone)]
pub struct Position {
    pub side: Side,
    pub token_id: String,
    pub market_slug: String,
    pub entry_price: f64,       // best_ask at fill (paper) or mid (live stub)
    pub entry_mid: f64,         // mid at entry — TP/SL trigger
    pub shares: f64,
    pub cost_basis_usdc: f64,   // actual USDC spent including buy fee
    pub opened_at: Instant,
    /// Binance target price: informational Oracle anchor for diagnostics.
    pub target_exit_price: f64,
}

impl Position {
    pub fn is_time_stopped(&self, max_hold_secs: u64) -> bool {
        if max_hold_secs == 0 {
            return false;
        }
        let elapsed = self.opened_at.elapsed();
        // Enforce a minimum 500ms hold before any time stop can trigger.
        if elapsed.as_millis() < 500 {
            return false;
        }
        elapsed.as_secs() >= max_hold_secs
    }

    pub fn realized_pnl(&self, exit_price: f64) -> f64 {
        // True net PnL: sell proceeds minus what we actually paid.
        let (net_proceeds, _) = crate::sizing::sell_net_proceeds(self.shares, exit_price);
        net_proceeds - self.cost_basis_usdc
    }

}

/// Coarse bot state: either flat or holding exactly one position.
#[derive(Debug)]
pub enum BotState {
    Idle,
    Holding(Position),
}

impl BotState {
    /// Convenience accessor for the current position, if any.
    pub fn position(&self) -> Option<&Position> {
        match self {
            BotState::Idle => None,
            BotState::Holding(p) => Some(p),
        }
    }
}

/// High-level config for the strategy (derived from CLI + env config).
#[derive(Debug, Clone)]
pub struct StrategyConfig {
    pub coin: String,
    pub size_usdc: f64,
    pub time_stop_secs: u64,
    pub paper: bool,
}

impl From<&Config> for StrategyConfig {
    fn from(c: &Config) -> Self {
        Self {
            coin: c.coin.clone(),
            size_usdc: c.size,
            time_stop_secs: c.time_stop_secs,
            paper: c.paper,
        }
    }
}

/// Lightweight trading statistics (session PnL, wins/losses).
#[derive(Debug, Default)]
pub struct TradingStats {
    pub trades_opened: u32,
    pub trades_closed: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub total_pnl_usdc: f64,
}

impl TradingStats {
    pub fn record_open(&mut self) {
        self.trades_opened += 1;
    }

    pub fn record_close(&mut self, pnl: f64) {
        self.trades_closed += 1;
        self.total_pnl_usdc += pnl;
        if pnl > 0.0 {
            self.winning_trades += 1;
        } else {
            self.losing_trades += 1;
        }
    }
}

/// One row written to trades.csv per completed trade.
#[derive(Debug)]
struct TradeCsvRow {
    timestamp: String,
    side: String,
    mid: f64,
    spread: f64,
    abs_move: f64,
    move_pct: f64,
    ask_liquidity: f64,
    bid_liquidity: f64,
    time_left_secs: f64,
    oracle_lag: f64,
    entry_price: f64,
    exit_price: f64,
    exit_reason: String,
    pnl: f64,
    duration_ms: u64,
}

impl TradeCsvRow {
    fn write(&self) {
        use std::io::Write;
        let path = "trades.csv";
        let write_header = !std::path::Path::new(path).exists();
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            if write_header {
                let _ = writeln!(
                    file,
                    "timestamp,side,mid,spread,abs_move,move_pct,ask_liquidity,bid_liquidity,time_left_secs,oracle_lag,entry_price,exit_price,exit_reason,pnl,duration_ms"
                );
            }
            let _ = writeln!(
                file,
                "{},{},{:.4},{:.4},{:.4},{:.6},{:.4},{:.4},{:.1},{:.2},{:.4},{:.4},{},{:.6},{}",
                self.timestamp,
                self.side,
                self.mid,
                self.spread,
                self.abs_move,
                self.move_pct,
                self.ask_liquidity,
                self.bid_liquidity,
                self.time_left_secs,
                self.oracle_lag,
                self.entry_price,
                self.exit_price,
                self.exit_reason,
                self.pnl,
                self.duration_ms,
            );
        }
    }
}

/// Appends one row to signals.csv; writes header only if the file does not exist.
fn write_signal_csv(
    timestamp: String,
    side: &str,
    mid: f64,
    spread: f64,
    abs_move: f64,
    move_pct: f64,
    ask_liquidity: f64,
    bid_liquidity: f64,
    time_left_secs: f64,
    oracle_price: f64,
    entry_price: f64,
    rejection_reason: &str,
) {
    use std::io::Write;
    let path = "signals.csv";
    let write_header = !std::path::Path::new(path).exists();
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        if write_header {
            let _ = writeln!(
                file,
                "timestamp,side,mid,spread,abs_move,move_pct,ask_liquidity,bid_liquidity,time_left_secs,oracle_price,entry_price,rejection_reason"
            );
        }
        let _ = writeln!(
            file,
            "{},{},{:.4},{:.4},{:.4},{:.6},{:.4},{:.4},{:.1},{:.4},{:.4},{}",
            timestamp,
            side,
            mid,
            spread,
            abs_move,
            move_pct,
            ask_liquidity,
            bid_liquidity,
            time_left_secs,
            oracle_price,
            entry_price,
            rejection_reason,
        );
    }
}

/// Core lag-arb strategy: consumes Binance ticks, Polymarket order books,
/// and market-change events; places CLOB orders via `ClobClient`.
pub struct LagArbStrategy {
    pub cfg: StrategyConfig,
    pub state: BotState,
    pub stats: TradingStats,

    last_trade_at: Instant,

    market_manager: std::sync::Arc<MarketManager>,
    clob: ClobClient,
    config: Config,

    binance_rx: broadcast::Receiver<BinanceTick>,
    oracle_rx: broadcast::Receiver<f64>,
    book_rx: broadcast::Receiver<OrderbookSnapshot>,
    market_change_rx: broadcast::Receiver<(String, String)>,

    /// Last seen Polymarket mid prices per token (used for order sizing and local PnL).
    last_mid_price_up: Option<f64>,
    last_mid_price_down: Option<f64>,
    last_ask_up: Option<f64>,
    last_ask_down: Option<f64>,
    last_ask_size_up: Option<f64>,
    last_ask_size_down: Option<f64>,
    last_bid_size_up: Option<f64>,
    last_bid_size_down: Option<f64>,
    last_bid_up: Option<f64>,
    last_bid_down: Option<f64>,
    last_spread_up: Option<f64>,
    last_spread_down: Option<f64>,

    /// Last seen Oracle price, used as fallback for time-stop exits.
    last_oracle_price: Option<f64>,
    /// Captured at entry for CSV logging
    last_entry_abs_move: f64,
    last_entry_move_pct: f64,
    last_entry_time_left: f64,
    last_entry_ask_liquidity: f64,
    last_entry_bid_liquidity: f64,
    binance_history: std::collections::VecDeque<(Instant, f64)>,

    /// Shared status snapshot for the TUI.
    status: SharedStatus,
    /// Local recent-events buffer (mirrors into `status` for display).
    log_buffer: RecentLogBuffer,
}

impl LagArbStrategy {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: Config,
        market_manager: std::sync::Arc<MarketManager>,
        clob: ClobClient,
        binance_rx: broadcast::Receiver<BinanceTick>,
        oracle_rx: broadcast::Receiver<f64>,
        status: SharedStatus,
    ) -> Self {
        let cfg = StrategyConfig::from(&config);
        let book_rx = market_manager.subscribe_books();
        let market_change_rx = market_manager.subscribe_market_changes();

        Self {
            cfg,
            state: BotState::Idle,
            stats: TradingStats::default(),
            last_trade_at: Instant::now(),
            market_manager,
            clob,
            config,
            binance_rx,
            oracle_rx,
            book_rx,
            market_change_rx,
            last_mid_price_up: None,
            last_mid_price_down: None,
            last_ask_up: None,
            last_ask_down: None,
            last_ask_size_up: None,
            last_ask_size_down: None,
            last_bid_size_up: None,
            last_bid_size_down: None,
            last_bid_up: None,
            last_bid_down: None,
            last_spread_up: None,
            last_spread_down: None,
            last_oracle_price: None,
            last_entry_abs_move: 0.0,
            last_entry_move_pct: 0.0,
            last_entry_time_left: 0.0,
            last_entry_ask_liquidity: 0.0,
            last_entry_bid_liquidity: 0.0,
            binance_history: std::collections::VecDeque::new(),
            status,
            log_buffer: RecentLogBuffer::new(5),
        }
    }

    /// Main async loop: reacts to Binance ticks, Polymarket book updates, and
    /// market-change events.
    pub async fn run(&mut self) -> Result<(), StrategyError> {
        // Initialize status snapshot before entering the hot loop.
        self.sync_status(None, None).await;

        loop {
            tokio::select! {
                recv = self.binance_rx.recv() => {
                    if let Ok(tick) = recv {
                        self.on_binance_tick(tick).await?;
                    }
                }
                recv = self.oracle_rx.recv() => {
                    if let Ok(oracle_price) = recv {
                        self.on_oracle_price(oracle_price).await?;
                    }
                }
                recv = self.book_rx.recv() => {
                    if let Ok(snapshot) = recv {
                        self.on_book(snapshot).await?;
                    }
                }
                recv = self.market_change_rx.recv() => {
                    if let Ok((old_slug, new_slug)) = recv {
                        self.on_market_change(&old_slug, &new_slug).await?;
                    }
                }
            }
        }
    }

    async fn current_market(&self) -> Result<MarketInfo, StrategyError> {
        match self.market_manager.current_market().await {
            Some(m) => Ok(m),
            None => Err(StrategyError::NoActiveMarket),
        }
    }

    async fn on_binance_tick(&mut self, tick: BinanceTick) -> Result<(), StrategyError> {
        let tick_start = std::time::Instant::now();

        let (raw_side, price) = match tick {
            BinanceTick::Up(p) => (Side::Up, p),
            BinanceTick::Down(p) => (Side::Down, p),
        };

        // 1. Maintain the rolling 2-second price history FIRST so we never lose the current tick
        self.binance_history.push_back((Instant::now(), price));
        while let Some(&(ts, _)) = self.binance_history.front() {
            if ts.elapsed().as_secs_f64() > 2.0 {
                self.binance_history.pop_front();
            } else {
                break;
            }
        }

        // 2. Per-coin cooldown: no new trade within 5s of last trade.
        if self.last_trade_at.elapsed().as_millis() < 5000 {
            // Drain backlog into our history so the rolling window stays accurate during cooldown
            self.drain_binance_backlog();
            return Ok(());
        }

        // Always update TUI with raw Binance data (price + latest tick direction)
        self.update_binance_display(price, &raw_side).await;

        // 3. Evaluate the cumulative rolling 2-second move
        let oldest_price = self
            .binance_history
            .front()
            .map(|&(_, p)| p)
            .unwrap_or(price);

        if oldest_price <= 0.0 {
            return Ok(());
        }

        let move_pct = (price - oldest_price) / oldest_price;
        let absolute_move = (price - oldest_price).abs();

        // 4. Threshold filter: Require both a % move AND a strict $20 minimum absolute move
        // Testing the step-down from $25 to find the minimum viable momentum for PM spread clearance.
        if move_pct.abs() < 0.0001 || absolute_move < 19.7 {
            return Ok(());
        }

        // 5. The true signal direction is determined by the sustained move, not the micro-tick
        let side = if move_pct > 0.0 { Side::Up } else { Side::Down };

        // One position at a time: ignore Binance while Holding.
        if let BotState::Holding(_) = self.state {
            let mid = match side {
                Side::Up => self.last_mid_price_up,
                Side::Down => self.last_mid_price_down,
            }
            .unwrap_or(0.0);
            let spread = match side {
                Side::Up => self.last_spread_up,
                Side::Down => self.last_spread_down,
            }
            .unwrap_or(0.0);
            let ask_liquidity = match side {
                Side::Up => self.last_ask_size_up,
                Side::Down => self.last_ask_size_down,
            }
            .unwrap_or(0.0);
            let bid_liquidity = match side {
                Side::Up => self.last_bid_size_up,
                Side::Down => self.last_bid_size_down,
            }
            .unwrap_or(0.0);
            write_signal_csv(
                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
                &format!("{:?}", side),
                mid,
                spread,
                absolute_move,
                move_pct,
                ask_liquidity,
                bid_liquidity,
                0.0,
                self.last_oracle_price.unwrap_or(0.0),
                mid,
                "holding",
            );
            return Ok(());
        }

        let market = match self.current_market().await {
            Ok(m) => m,
            Err(_) => {
                let mid = match side {
                    Side::Up => self.last_mid_price_up,
                    Side::Down => self.last_mid_price_down,
                }
                .unwrap_or(0.0);
                let spread = match side {
                    Side::Up => self.last_spread_up,
                    Side::Down => self.last_spread_down,
                }
                .unwrap_or(0.0);
                let ask_liquidity = match side {
                    Side::Up => self.last_ask_size_up,
                    Side::Down => self.last_ask_size_down,
                }
                .unwrap_or(0.0);
                let bid_liquidity = match side {
                    Side::Up => self.last_bid_size_up,
                    Side::Down => self.last_bid_size_down,
                }
                .unwrap_or(0.0);
                write_signal_csv(
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
                    &format!("{:?}", side),
                    mid,
                    spread,
                    absolute_move,
                    move_pct,
                    ask_liquidity,
                    bid_liquidity,
                    0.0,
                    self.last_oracle_price.unwrap_or(0.0),
                    mid,
                    "no_mid",
                );
                return Ok(());
            }
        };

        // Do not open new positions if market is too close to expiry.
        if market.is_ending_soon(ENDING_SOON_THRESHOLD_SECS) {
            let mid = match side {
                Side::Up => self.last_mid_price_up,
                Side::Down => self.last_mid_price_down,
            }
            .unwrap_or(0.0);
            let spread = match side {
                Side::Up => self.last_spread_up,
                Side::Down => self.last_spread_down,
            }
            .unwrap_or(0.0);
            let ask_liquidity = match side {
                Side::Up => self.last_ask_size_up,
                Side::Down => self.last_ask_size_down,
            }
            .unwrap_or(0.0);
            let bid_liquidity = match side {
                Side::Up => self.last_bid_size_up,
                Side::Down => self.last_bid_size_down,
            }
            .unwrap_or(0.0);
            let time_left_secs = market
                .end_timestamp()
                .map(|end| (end - chrono::Utc::now().timestamp()) as f64)
                .unwrap_or(0.0);
            write_signal_csv(
                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
                &format!("{:?}", side),
                mid,
                spread,
                absolute_move,
                move_pct,
                ask_liquidity,
                bid_liquidity,
                time_left_secs,
                self.last_oracle_price.unwrap_or(0.0),
                mid,
                "market_expired",
            );
            return Ok(());
        }

        // We need a recent Polymarket mid price for the specific side to size the order.
        let mid_price_opt = match side {
            Side::Up => self.last_mid_price_up,
            Side::Down => self.last_mid_price_down,
        };
        let mid_price = match mid_price_opt {
            Some(p) if p > 0.0 && p < 1.0 => p,
            _ => {
                let time_left_secs = market
                    .end_timestamp()
                    .map(|end| (end - chrono::Utc::now().timestamp()) as f64)
                    .unwrap_or(0.0);
                let spread = match side {
                    Side::Up => self.last_spread_up,
                    Side::Down => self.last_spread_down,
                }
                .unwrap_or(0.0);
                let ask_liquidity = match side {
                    Side::Up => self.last_ask_size_up,
                    Side::Down => self.last_ask_size_down,
                }
                .unwrap_or(0.0);
                let bid_liquidity = match side {
                    Side::Up => self.last_bid_size_up,
                    Side::Down => self.last_bid_size_down,
                }
                .unwrap_or(0.0);
                write_signal_csv(
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
                    &format!("{:?}", side),
                    0.0,
                    spread,
                    absolute_move,
                    move_pct,
                    ask_liquidity,
                    bid_liquidity,
                    time_left_secs,
                    self.last_oracle_price.unwrap_or(0.0),
                    0.0,
                    "no_mid",
                );
                return Ok(());
            }
        };

        // Allow trading across the full market window (minus the final 60s handled by is_ending_soon).
        let time_remaining_ms = market
            .end_timestamp()
            .map(|end| (end - chrono::Utc::now().timestamp()) * 1000)
            .unwrap_or(0);

        // SILENT GUARD CLAUSES (The Log Flood Fix)
        // Check spread and mid-price boundaries FIRST without logging.
        let spread = match side {
            Side::Up => self.last_spread_up,
            Side::Down => self.last_spread_down,
        }
        .unwrap_or(0.0);

        if mid_price < 0.12 || mid_price > 0.88 || spread < 0.008 || spread > 0.015 {
            let time_remaining_secs = time_remaining_ms as f64 / 1000.0;
            let reason = if mid_price < 0.12 || mid_price > 0.88 {
                "mid_boundary"
            } else {
                "spread"
            };
            let ask_liquidity = match side {
                Side::Up => self.last_ask_size_up,
                Side::Down => self.last_ask_size_down,
            }
            .unwrap_or(0.0);
            let bid_liquidity = match side {
                Side::Up => self.last_bid_size_up,
                Side::Down => self.last_bid_size_down,
            }
            .unwrap_or(0.0);
            write_signal_csv(
                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
                &format!("{:?}", side),
                mid_price,
                spread,
                absolute_move,
                move_pct,
                ask_liquidity,
                bid_liquidity,
                time_remaining_secs,
                self.last_oracle_price.unwrap_or(0.0),
                mid_price,
                reason,
            );
            return Ok(()); // Completely silent return. No log writing.
        }

        // NOW write to logs, because the market is actually tradeable
        let time_remaining_secs = time_remaining_ms as f64 / 1000.0;
        self.push_event(format!(
            "Signal check passed: side {:?}, mid {:.3}, spread {:.4}, abs_move ${:.2}, time_left {:.1}s",
            side, mid_price, spread, absolute_move, time_remaining_secs
        ));

        // Early safety check to avoid repeated log spam from oversized positions.
        let (estimated_shares, _) = sizing::usdc_to_shares(self.cfg.size_usdc, mid_price);
        if estimated_shares > 30.0 {
            let ask_liquidity = match side {
                Side::Up => self.last_ask_size_up,
                Side::Down => self.last_ask_size_down,
            }
            .unwrap_or(0.0);
            let bid_liquidity = match side {
                Side::Up => self.last_bid_size_up,
                Side::Down => self.last_bid_size_down,
            }
            .unwrap_or(0.0);
            write_signal_csv(
                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
                &format!("{:?}", side),
                mid_price,
                spread,
                absolute_move,
                move_pct,
                ask_liquidity,
                bid_liquidity,
                time_remaining_secs,
                self.last_oracle_price.unwrap_or(0.0),
                mid_price,
                "share_cap",
            );
            return Ok(());
        }

        self.push_event(format!(
            "Binance tick: {:?} @ ${:.2} → buy at mid {:.4}",
            side, price, mid_price
        ));

        // Require a favorable lag between Binance and Polymarket Oracle at entry.
        if let Some(oracle) = self.last_oracle_price {
            let edge_open = match side {
                Side::Up => oracle < price,
                Side::Down => oracle > price,
            };
            if !edge_open {
                let ask_liquidity = match side {
                    Side::Up => self.last_ask_size_up,
                    Side::Down => self.last_ask_size_down,
                }
                .unwrap_or(0.0);
                let bid_liquidity = match side {
                    Side::Up => self.last_bid_size_up,
                    Side::Down => self.last_bid_size_down,
                }
                .unwrap_or(0.0);
                write_signal_csv(
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
                    &format!("{:?}", side),
                    mid_price,
                    spread,
                    absolute_move,
                    move_pct,
                    ask_liquidity,
                    bid_liquidity,
                    time_remaining_secs,
                    oracle,
                    mid_price,
                    "oracle_lag",
                );
                return Ok(());
            }
        }

        // Capture entry context for CSV logging
        self.last_entry_abs_move = absolute_move;
        self.last_entry_move_pct = move_pct;
        self.last_entry_time_left = time_remaining_secs;
        self.last_entry_ask_liquidity = match side {
            Side::Up => self.last_ask_size_up,
            Side::Down => self.last_ask_size_down,
        }
        .unwrap_or(0.0);
        self.last_entry_bid_liquidity = match side {
            Side::Up => self.last_bid_size_up,
            Side::Down => self.last_bid_size_down,
        }
        .unwrap_or(0.0);

        match self.execute_buy(side, &market, mid_price, price).await {
            Ok(Some(_position)) => {
                // Position/state already updated inside execute_buy.
            }
            Ok(None) => {
                // Trade was skipped (e.g., abnormal size/price); nothing more to do.
            }
            Err(e) => {
                self.push_event(format!("Buy failed: {}", e));
            }
        }

        let execution_time = tick_start.elapsed().as_micros();
        self.push_event(format!(
            "Diagnostic: Signal to Paper execution took {} µs ({:.3} ms)",
            execution_time,
            execution_time as f64 / 1000.0
        ));

        Ok(())
    }

    /// Update shared status with latest Binance price and tick direction for TUI.
    async fn update_binance_display(&mut self, price: f64, side: &Side) {
        let mut guard = self.status.write().await;
        guard.binance_price = Some(price);
        guard.binance_last_tick = Some(match side {
            Side::Up => "Up".to_string(),
            Side::Down => "Down".to_string(),
        });
    }

    /// Update shared status with Oracle price and target exit for TUI.
    async fn update_oracle_display(
        &mut self,
        oracle_price: f64,
        position: Option<&Position>,
    ) {
        let mut guard = self.status.write().await;
        guard.oracle_price = Some(oracle_price);
        guard.target_exit_price = position.map(|p| p.target_exit_price);
    }

    async fn on_oracle_price(&mut self, oracle_price: f64) -> Result<(), StrategyError> {
        self.last_oracle_price = Some(oracle_price);
        let position = self.state.position().cloned();
        self
            .update_oracle_display(oracle_price, position.as_ref())
            .await;
        Ok(())
    }

    async fn on_book(&mut self, snapshot: OrderbookSnapshot) -> Result<(), StrategyError> {
        let mid = snapshot.mid_price();
        if mid <= 0.0 || mid >= 1.0 {
            return Ok(());
        }
        let market = match self.market_manager.current_market().await {
            Some(m) => m,
            None => return Ok(()),
        };

        // Track mid, best bid/ask, and spread per token (UP/DOWN) rather than a single global mid.
        let best_bid = snapshot.bids.first().map(|b| b.price).unwrap_or(0.0);
        let best_ask = snapshot.asks.first().map(|a| a.price).unwrap_or(0.0);
        let spread = if best_bid > 0.0 && best_ask > 0.0 {
            best_ask - best_bid
        } else {
            0.0
        };

        if Some(snapshot.asset_id.as_str()) == market.up_token() {
            self.last_mid_price_up = Some(mid);
            self.last_ask_up = if best_ask > 0.0 { Some(best_ask) } else { None };
            self.last_bid_up = if best_bid > 0.0 { Some(best_bid) } else { None };
            self.last_spread_up = Some(spread);
            self.last_ask_size_up = snapshot.asks.first().map(|a| a.size);
            self.last_bid_size_up = snapshot.bids.first().map(|b| b.size);
        } else if Some(snapshot.asset_id.as_str()) == market.down_token() {
            self.last_mid_price_down = Some(mid);
            self.last_ask_down = if best_ask > 0.0 { Some(best_ask) } else { None };
            self.last_bid_down = if best_bid > 0.0 { Some(best_bid) } else { None };
            self.last_spread_down = Some(spread);
            self.last_ask_size_down = snapshot.asks.first().map(|a| a.size);
            self.last_bid_size_down = snapshot.bids.first().map(|b| b.size);
        } else {
            return Ok(());
        }

        // Update orderbook view for TUI.
        self.update_orderbook_view(&snapshot, mid).await;

        // Take the position out of state immediately so no subsequent on_book
        // call can observe BotState::Holding across an .await boundary.
        let position = match std::mem::replace(&mut self.state, BotState::Idle) {
            BotState::Holding(p) => p,
            BotState::Idle => return Ok(()),
        };

        // Only act on book updates for the token we are actually holding.
        if position.token_id != snapshot.asset_id {
            // Not our asset: restore state and ignore this book.
            self.state = BotState::Holding(position);
            return Ok(());
        }

        // Primary exit: TP/SL based on 3.0% move from mid at entry, clamped to keep exits within [0.12, 0.88].
        let tp_distance = 0.030_f64;
        let sl_distance = 0.030_f64;

        let effective_tp = tp_distance.min(0.88 - position.entry_mid).max(0.015);
        let effective_sl = sl_distance.min(position.entry_mid - 0.12).max(0.015);

        let one_tick_profit = mid >= position.entry_mid + effective_tp;
        let one_tick_loss = mid <= position.entry_mid - effective_sl;
        if one_tick_profit || one_tick_loss {
            let exit_reason = if one_tick_profit { "TP" } else { "SL" };
            // For TP, verify the bid actually gives us a profit before exiting.
            if one_tick_profit {
                let current_bid = match position.side {
                    Side::Up => self.last_bid_up,
                    Side::Down => self.last_bid_down,
                };
                if let Some(bid) = current_bid {
                    if position.realized_pnl(bid) < 0.02 {
                        // bid hasn't moved enough yet — restore and wait for 850ms kill
                        self.state = BotState::Holding(position.clone());
                        self.sync_status(Some(mid), Some(&position)).await;
                        return Ok(());
                    }
                }
            }
            self.execute_sell(
                &position,
                Some(mid),
                /*check_market_slug=*/ true,
                exit_reason,
            )
            .await?;
            return Ok(());
        }

        // NEW FIX: The 850ms Absolute Lifespan (Kill Switch)
        // We measure strictly from entry to prevent holding into MM spread-widening.
        let time_in_trade = position.opened_at.elapsed().as_millis();

        if time_in_trade > 850 {
            self.execute_sell(
                &position,
                Some(mid),
                /*check_market_slug=*/ true,
                "StallTimeout",
            )
            .await?;

            return Ok(());
        }

        // Fallback exit: time stop for flat or losing trades.
        if position.is_time_stopped(self.cfg.time_stop_secs) {
            let sell_hint = if mid != position.entry_price {
                Some(mid)
            } else {
                None
            };
            self.execute_sell(&position, sell_hint, /*check_market_slug=*/ true, "TimeStop")
                .await?;
            return Ok(());
        }

        // No exit triggered: restore holding state and refresh status view.
        self.state = BotState::Holding(position.clone());
        self.sync_status(Some(mid), Some(&position)).await;

        Ok(())
    }

    async fn on_market_change(
        &mut self,
        old_slug: &str,
        new_slug: &str,
    ) -> Result<(), StrategyError> {
        // If holding a position from the expired market, close it locally only.
        let position = match &self.state {
            BotState::Holding(p) if p.market_slug == old_slug => p.clone(),
            _ => return Ok(()),
        };

        let exit_price = match position.side {
            Side::Up => self.last_mid_price_up,
            Side::Down => self.last_mid_price_down,
        }
        .unwrap_or(position.entry_price);
        let pnl = position.realized_pnl(exit_price);
        self.stats.record_close(pnl);
        self.state = BotState::Idle;

        self.push_event(format!(
            "Market changed: {} -> {}; closed expired position locally (PnL = {:.6}).",
            old_slug, new_slug, pnl
        ));
        self.sync_status(Some(exit_price), None).await;

        Ok(())
    }

    async fn execute_buy(
        &mut self,
        side: Side,
        market: &MarketInfo,
        mid_price: f64,
        target_exit_price: f64,
    ) -> Result<Option<Position>, StrategyError> {
        // Guard again against markets that suddenly are near expiry.
        if market.is_ending_soon(ENDING_SOON_THRESHOLD_SECS) {
            return Err(StrategyError::MarketExpired);
        }

        let token_id = match side {
            Side::Up => market.up_token(),
            Side::Down => market.down_token(),
        }
        .ok_or_else(|| StrategyError::ExecutionFailed("missing token id for side".to_string()))?;

        // Fetch order book metadata for tick size / neg_risk.
        let book_meta: OrderBookResponse = self
            .clob
            .get_order_book(token_id)
            .await
            .map_err(clob_err)?;
        let limit_price = round_to_tick(mid_price, &book_meta);

        // Resolve fill price: paper uses best ask for realistic slippage simulation.
        let spread = match side {
            Side::Up => self.last_spread_up,
            Side::Down => self.last_spread_down,
        }
        .unwrap_or(0.0);
        let fill_price = if self.cfg.paper {
            let ask = match side {
                Side::Up => self.last_ask_up,
                Side::Down => self.last_ask_down,
            };
            // Fall back to mid + half spread if ask not available.
            ask.unwrap_or(mid_price + (spread / 2.0))
        } else {
            mid_price
        };

        // Convert configured USDC size into shares at this fill price using the
        // Polymarket fee model.
        let (shares, fee_shares) = sizing::usdc_to_shares(self.cfg.size_usdc, fill_price);
        if shares <= 0.0 {
            return Err(StrategyError::ExecutionFailed(
                "share size computed as zero".to_string(),
            ));
        }

        // Hard safety cap on share size and price to avoid pathological trades.
        if shares > 30.0 || limit_price < 0.05 {
            self.push_event("Skipped: abnormal share size or price".to_string());
            write_signal_csv(
                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
                &format!("{:?}", side),
                mid_price,
                spread,
                self.last_entry_abs_move,
                self.last_entry_move_pct,
                self.last_entry_ask_liquidity,
                self.last_entry_bid_liquidity,
                self.last_entry_time_left,
                self.last_oracle_price.unwrap_or(0.0),
                mid_price,
                "share_cap",
            );
            // Reject the trade without changing state or hitting the CLOB.
            return Ok(None);
        }

        // Liquidity check: skip if best ask doesn't have enough size.
        // A size of 0.0 means we have a stale synthetic snapshot — skip.
        let ask_size = match side {
            Side::Up => self.last_ask_size_up,
            Side::Down => self.last_ask_size_down,
        }
        .unwrap_or(0.0);

        if ask_size > 0.0 && ask_size < shares {
            self.push_event(format!(
                "Skipped: insufficient ask liquidity — need {:.4} shares, only {:.4} available",
                shares, ask_size
            ));
            write_signal_csv(
                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
                &format!("{:?}", side),
                mid_price,
                spread,
                self.last_entry_abs_move,
                self.last_entry_move_pct,
                self.last_entry_ask_liquidity,
                self.last_entry_bid_liquidity,
                self.last_entry_time_left,
                self.last_oracle_price.unwrap_or(0.0),
                mid_price,
                "liquidity",
            );
            return Ok(None);
        }

        if !self.cfg.paper {
            // Minimal JSON payload; we trust `sizing::usdc_to_shares` as the
            // authoritative post-fee share count instead of any naive fill
            // amount exposed by the API.
            #[derive(serde::Serialize)]
            struct SimpleOrder<'a> {
                #[serde(rename = "tokenId")]
                token_id: &'a str,
                side: &'a str,
                price: String,
                size: String,
            }

            let payload = SimpleOrder {
                token_id,
                side: match side {
                    Side::Up => "BUY",
                    Side::Down => "BUY",
                },
                price: format!("{:.4}", limit_price),
                size: format!("{:.4}", shares),
            };

            // Use a simple increasing nonce based on time; the exchange enforces
            // uniqueness per signer. We ignore any returned "shares" field and
            // keep our computed `shares` as the truth.
            let nonce = current_unix_seconds();

            let _ = self
                .clob
                .place_order(
                    &crate::polymarket::signer::OrderSigner::new(&self.config.private_key).map_err(
                        |e| StrategyError::ExecutionFailed(e.to_string()),
                    )?,
                    nonce as u64,
                    &payload,
                )
                .await
                .map_err(clob_err)?;
        }

        // Position records fill_price as entry and actual USDC as cost basis.
        let position = Position {
            side: side.clone(),
            token_id: token_id.to_string(),
            market_slug: market.slug.clone(),
            entry_price: fill_price,
            entry_mid: mid_price,
            shares,
            cost_basis_usdc: self.cfg.size_usdc,
            opened_at: Instant::now(),
            target_exit_price,
        };

        self.stats.record_open();
        self.state = BotState::Holding(position.clone());
        write_signal_csv(
            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
            &format!("{:?}", side),
            mid_price,
            spread,
            self.last_entry_abs_move,
            self.last_entry_move_pct,
            self.last_entry_ask_liquidity,
            self.last_entry_bid_liquidity,
            self.last_entry_time_left,
            self.last_oracle_price.unwrap_or(0.0),
            position.entry_price,
            "traded",
        );
        self.push_event(format!(
            "Bought {:?} @ {:.4} [ask={:.4}, mid={:.4}] ({:.4} net shares, fee: {:.4} shares, cost {:.4} USDC) on {} | target exit ${:.2} | spread {:.4} | ask_liquidity {:.4} bid_liquidity {:.4}",
            position.side,
            fill_price,
            fill_price,
            mid_price,
            position.shares,
            fee_shares,
            position.cost_basis_usdc,
            position.market_slug,
            position.target_exit_price,
            spread,
            match side {
                Side::Up => self.last_ask_size_up,
                Side::Down => self.last_ask_size_down,
            }
            .unwrap_or(0.0),
            match side {
                Side::Up => self.last_bid_size_up,
                Side::Down => self.last_bid_size_down,
            }
            .unwrap_or(0.0),
        ));
        self.sync_status(Some(mid_price), Some(&position)).await;
        self.last_trade_at = Instant::now();
        self.drain_binance_backlog();
        Ok(Some(position))
    }

    async fn execute_sell(
        &mut self,
        position: &Position,
        price_hint: Option<f64>,
        check_market_slug: bool,
        exit_reason: &str,
    ) -> Result<(), StrategyError> {
        let base_price = price_hint.unwrap_or(position.entry_price);

        // If requested, only send a CLOB order when the position belongs to the
        // current active market. Otherwise close locally.
        if check_market_slug {
            if let Ok(market) = self.current_market().await {
                if market.slug != position.market_slug {
                    let fill_price = if self.cfg.paper {
                        let bid = match position.side {
                            Side::Up => self.last_bid_up,
                            Side::Down => self.last_bid_down,
                        };
                        bid.unwrap_or(base_price)
                    } else {
                        base_price
                    };
                    let pnl = position.realized_pnl(fill_price);
                    self.stats.record_close(pnl);
                    self.state = BotState::Idle;
                    self.push_event(format!(
                        "Position market_slug != current market ({} != {}), closed locally (PnL = {:.6}).",
                        position.market_slug, market.slug, pnl
                    ));
                    self.sync_status(Some(fill_price), None).await;
                    self.last_trade_at = Instant::now();
                    return Ok(());
                }
            }
        }

        // Resolve fill price: paper uses best bid for realistic slippage & fee simulation.
        let fill_price = if self.cfg.paper {
            let bid = match position.side {
                Side::Up => self.last_bid_up,
                Side::Down => self.last_bid_down,
            };
            bid.unwrap_or(base_price)
        } else {
            base_price
        };

        if !self.cfg.paper {
            #[derive(serde::Serialize)]
            struct SimpleOrder<'a> {
                #[serde(rename = "tokenId")]
                token_id: &'a str,
                side: &'a str,
                price: String,
                size: String,
            }

            let payload = SimpleOrder {
                token_id: &position.token_id,
                side: match position.side {
                    Side::Up => "SELL",
                    Side::Down => "SELL",
                },
                price: format!("{:.4}", fill_price),
                size: format!("{:.4}", position.shares),
            };

            let nonce = current_unix_seconds();

            let _ = self
                .clob
                .place_order(
                    &crate::polymarket::signer::OrderSigner::new(&self.config.private_key).map_err(
                        |e| StrategyError::ExecutionFailed(e.to_string()),
                    )?,
                    nonce as u64,
                    &payload,
                )
                .await
                .map_err(clob_err)?;
        }

        let exit_price_used = fill_price;
        let pnl = position.realized_pnl(exit_price_used); // uses sell_net_proceeds internally

        // Write CSV trade journal row
        let oracle_lag = match self.last_oracle_price {
            Some(oracle) => {
                let binance_price = position.target_exit_price;
                (binance_price - oracle).abs()
            }
            None => 0.0,
        };

        let spread = match position.side {
            Side::Up => self.last_spread_up,
            Side::Down => self.last_spread_down,
        }
        .unwrap_or(0.0);

        let mid = match position.side {
            Side::Up => self.last_mid_price_up,
            Side::Down => self.last_mid_price_down,
        }
        .unwrap_or(position.entry_mid);

        TradeCsvRow {
            timestamp: chrono::Utc::now()
                .format("%Y-%m-%dT%H:%M:%S%.3fZ")
                .to_string(),
            side: format!("{:?}", position.side),
            mid,
            spread,
            abs_move: self.last_entry_abs_move,
            move_pct: self.last_entry_move_pct,
            ask_liquidity: self.last_entry_ask_liquidity,
            bid_liquidity: self.last_entry_bid_liquidity,
            time_left_secs: self.last_entry_time_left,
            oracle_lag,
            entry_price: position.entry_price,
            exit_price: exit_price_used,
            exit_reason: exit_reason.to_string(),
            pnl,
            duration_ms: position.opened_at.elapsed().as_millis() as u64,
        }
        .write();

        self.stats.record_close(pnl);
        self.state = BotState::Idle;
        let (net_proceeds, fee_usdc) = sizing::sell_net_proceeds(position.shares, fill_price);
        self.push_event(format!(
            "Sold {:?} @ {:.4} [{}] (entry {:.4}, bid, {:.4} shares) net={:.4} USDC (fee: {:.4} USDC), PnL = {:.6}.",
            position.side,
            fill_price,
            exit_reason,
            position.entry_price,
            position.shares,
            net_proceeds,
            fee_usdc,
            pnl
        ));
        self.sync_status(Some(fill_price), None).await;

        self.last_trade_at = Instant::now();

        self.drain_binance_backlog();

        Ok(())
    }

    /// Update shared status snapshot for the TUI.
    async fn sync_status(&mut self, current_price: Option<f64>, position: Option<&Position>) {
        use crate::tui::StatusSnapshot;

        let mut guard = self.status.write().await;
        let snap: &mut StatusSnapshot = &mut *guard;

        snap.coin = self.cfg.coin.clone();
        snap.paper = self.cfg.paper;
        snap.trades_closed = self.stats.trades_closed;
        snap.total_pnl_usdc = self.stats.total_pnl_usdc;

        snap.state = match &self.state {
            BotState::Idle => "Idle".to_string(),
            BotState::Holding(_) => "Holding".to_string(),
        };

        // Position view (if holding).
        let pos_opt = match (&self.state, position) {
            (BotState::Holding(p), _) => Some(p),
            (_, Some(p)) => Some(p),
            _ => None,
        };

        let pos_view = pos_opt.map(|p| {
            let fallback_mid = match p.side {
                Side::Up => self.last_mid_price_up.unwrap_or(p.entry_price),
                Side::Down => self.last_mid_price_down.unwrap_or(p.entry_price),
            };
            let curr = current_price.unwrap_or(fallback_mid);
            let pnl = p.realized_pnl(curr);
            PositionView {
                side: match p.side {
                    Side::Up => "up".to_string(),
                    Side::Down => "down".to_string(),
                },
                entry_price: p.entry_price,
                current_price: curr,
                size_shares: p.shares,
                pnl,
                hold_secs: p.opened_at.elapsed().as_secs(),
            }
        });
        snap.position = pos_view;

        // Record last-book timestamp for WS status.
        if self.last_mid_price_up.is_some() || self.last_mid_price_down.is_some() {
            snap.last_book_ts = Some(Instant::now());
        }

        // Mirror recent log buffer.
        snap.recent_events = self.log_buffer.snapshot();
    }

    /// Update orderbook portion of the snapshot from a new snapshot.
    async fn update_orderbook_view(&mut self, snapshot: &OrderbookSnapshot, mid: f64) {
        use crate::polymarket::OrderbookLevel;
        let market = match self.market_manager.current_market().await {
            Some(m) => m,
            None => return,
        };

        let mut guard = self.status.write().await;

        // Determine whether this asset_id is UP or DOWN.
        let side = if Some(snapshot.asset_id.as_str()) == market.up_token() {
            Some("up")
        } else if Some(snapshot.asset_id.as_str()) == market.down_token() {
            Some("down")
        } else {
            None
        };

        let target = match side {
            Some("up") => &mut guard.up,
            Some("down") => &mut guard.down,
            _ => return,
        };

        fn to_levels(levels: &[OrderbookLevel], depth: usize) -> Vec<(f64, f64)> {
            levels
                .iter()
                .take(depth)
                .map(|lvl| (lvl.price, lvl.size))
                .collect()
        }

        target.bids = to_levels(&snapshot.bids, 5);
        target.asks = to_levels(&snapshot.asks, 5);

        target.mid = mid;
        let best_bid = snapshot.bids.first().map(|b| b.price).unwrap_or(0.0);
        let best_ask = snapshot.asks.first().map(|a| a.price).unwrap_or(0.0);
        target.spread = if best_bid > 0.0 && best_ask > 0.0 {
            best_ask - best_bid
        } else {
            0.0
        };
    }

    fn push_event(&mut self, msg: String) {
        let now = chrono::Local::now().format("%H:%M:%S.%3f").to_string();
        let log_line = format!("[{}] {}", now, msg);

        self.log_buffer.push(log_line.clone());

        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open("trades.log")
        {
            use std::io::Write;
            let _ = writeln!(file, "{}", log_line);
        }
    }

    fn drain_binance_backlog(&mut self) {
        loop {
            match self.binance_rx.try_recv() {
                Ok(tick) => {
                    let price = match tick {
                        BinanceTick::Up(p) => p,
                        BinanceTick::Down(p) => p,
                    };
                    self.binance_history.push_back((Instant::now(), price));
                }
                Err(_) => break,
            }
        }
        while let Some(&(ts, _)) = self.binance_history.front() {
            if ts.elapsed().as_secs_f64() > 2.0 {
                self.binance_history.pop_front();
            } else {
                break;
            }
        }
    }
}

fn clob_err(err: ClobError) -> StrategyError {
    StrategyError::ExecutionFailed(err.to_string())
}

fn current_unix_seconds() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Round a price to the nearest tick size from the order book metadata.
///
/// If `tick_size` cannot be parsed as `f64`, returns the original `price`.
fn round_to_tick(price: f64, book_meta: &OrderBookResponse) -> f64 {
    let tick_str = book_meta.tick_size_or_default();
    let tick: f64 = match tick_str.parse::<f64>() {
        Ok(t) if t > 0.0 => t,
        _ => return price,
    };
    (price / tick).round() * tick
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_position(side: Side, entry_price: f64, shares: f64, target_exit_price: f64) -> Position {
        Position {
            side,
            token_id: "token".to_string(),
            market_slug: "market".to_string(),
            entry_price,
            entry_mid: entry_price,
            shares,
            cost_basis_usdc: entry_price * shares,
            opened_at: Instant::now(),
            target_exit_price,
        }
    }

    #[test]
    fn is_time_stopped_zero_elapsed_false() {
        let pos = make_position(Side::Up, 0.86, 1.0, 3452.0);
        assert!(!pos.is_time_stopped(60));
    }

    #[test]
    fn realized_pnl_up_side() {
        let pos = make_position(Side::Up, 0.86, 10.0, 3452.0);
        let pnl = pos.realized_pnl(0.87);
        assert!(pnl > 0.0, "expected profit, got {}", pnl);
    }

    #[test]
    fn realized_pnl_down_side() {
        let pos = make_position(Side::Down, 0.695, 7.065, 0.0);
        let pnl = pos.realized_pnl(0.710);
        assert!(pnl > 0.0, "expected profit when price rises, got {}", pnl);
    }
}



