//! Shared status/state types used by both the bot and the TUI renderer.
//!
//! These types were originally defined in `tui.rs` but are not inherently UI-specific.

use std::collections::VecDeque;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

/// Compact representation of one side of the orderbook for display.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SideBookView {
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
    pub mid: f64,
    pub spread: f64,
    /// Sum of sizes across all bid levels in the last snapshot.
    pub total_bid_depth: f64,
    /// Sum of sizes across all ask levels in the last snapshot.
    pub total_ask_depth: f64,
    pub bid_levels: usize,
    pub ask_levels: usize,
}

/// Snapshot of strategy + market state to render.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusSnapshot {
    pub coin: String,
    pub paper: bool,

    pub state: String,

    // Strategy-visible market context (copied into snapshot once per tick).
    pub market_slug: Option<String>,
    pub time_left_s: Option<i64>,

    // Strategy inputs / freshness (ms).
    pub drift_bps_raw: Option<f64>,
    pub spot_age_ms: Option<u64>,
    pub ask_age_ms: Option<u64>,

    // Best asks (top-of-book, per side).
    pub up_ask: Option<f64>,
    pub down_ask: Option<f64>,

    // Signal outputs.
    pub ofi_norm: Option<f64>,
    pub vpin: Option<f64>,
    pub vpin_pctile: Option<f64>,
    pub hawkes_n: Option<f64>,       // Hawkes branching ratio n = α/β
    pub kappa: Option<f64>,          // AS price-sensitivity κ (higher = range-bound)
    pub kappa_delta: Option<f64>,    // κ trend: negative = falling κ = breakout signal
    pub markov_p_up: Option<f64>,    // Markov prior: P(next candle UP) from current state
    pub markov_p_down: Option<f64>,  // Markov prior: P(next candle DOWN) from current state
    pub var_p_up: Option<f64>,
    pub var_p_down: Option<f64>,
    pub var_raw_score: Option<f64>,
    pub si_active_count: Option<usize>,
    pub fair_price: Option<f64>,
    pub fair_edge: Option<f64>,
    /// Approximate expected profit per \$1 of premium at the favored ask: `(fair - ask) / ask`.
    pub ev_per_usd_staked: Option<f64>,
    /// Session realized economics on settled premium: sum(net PnL from resolutions) / sum(basis resolved).
    pub realized_ev_per_usd_session: Option<f64>,
    pub edge_floor: f64,

    // Gates (hard lock).
    pub drift_ok: bool,
    pub time_ok: bool,
    pub price_ok: bool,
    pub data_ok: bool,
    pub gate_fail_reason: Option<String>,

    // Execution state (total buys / cap).
    pub buy_count: u32,
    pub max_buys_for_market: u32,

    /// Lots opened this market by outcome side (derived from held lots).
    pub buys_up_market: u32,
    pub buys_down_market: u32,

    pub total_lots_held: usize,

    /// Session baseline for bankroll % display (`available_for_kill_check` at startup).
    pub session_started_bankroll_pusd: f64,
    pub pnl_session_pusd: Option<f64>,
    pub trades_opened_session: u32,
    pub trades_closed_session: u32,
    /// Resolved lots that won (paid $1/share) this session.
    pub lots_won_session: u32,
    /// Resolved lots that lost (worth $0) this session.
    pub lots_lost_session: u32,
    /// Mean model edge `(fair - ask)` at each **filled** buy this session.
    pub avg_edge_at_fills: Option<f64>,
    /// Fills included in `avg_edge_at_fills`.
    pub edge_capture_fill_count: u32,

    // Inventory / kill-switch state.
    pub free_balance_pusd: f64,
    pub locked_balance_pusd: f64,
    pub pending_redemption_pusd: f64,
    pub available_for_kill_check_pusd: f64,

    /// Live Binance spot last price (USD).
    pub binance_price: Option<f64>,
    pub binance_candle_open: Option<f64>,
    pub binance_kline_start_ms: Option<u64>,
    pub last_trade_wall_ms: Option<u64>,
    pub last_kline_wall_ms: Option<u64>,

    pub up: SideBookView,
    pub down: SideBookView,

    pub recent_events: Vec<String>,
}

impl Default for StatusSnapshot {
    fn default() -> Self {
        Self {
            coin: String::new(),
            paper: true,
            state: String::new(),
            market_slug: None,
            time_left_s: None,
            drift_bps_raw: None,
            spot_age_ms: None,
            ask_age_ms: None,
            up_ask: None,
            down_ask: None,
            ofi_norm: None,
            vpin: None,
            vpin_pctile: None,
            hawkes_n: None,
            kappa: None,
            kappa_delta: None,
            markov_p_up: None,
            markov_p_down: None,
            var_p_up: None,
            var_p_down: None,
            var_raw_score: None,
            si_active_count: None,
            fair_price: None,
            fair_edge: None,
            ev_per_usd_staked: None,
            realized_ev_per_usd_session: None,
            edge_floor: 0.0,
            drift_ok: false,
            time_ok: false,
            price_ok: false,
            data_ok: false,
            gate_fail_reason: None,
            buy_count: 0,
            max_buys_for_market: 0,
            buys_up_market: 0,
            buys_down_market: 0,
            total_lots_held: 0,
            session_started_bankroll_pusd: 0.0,
            pnl_session_pusd: None,
            trades_opened_session: 0,
            trades_closed_session: 0,
            lots_won_session: 0,
            lots_lost_session: 0,
            avg_edge_at_fills: None,
            edge_capture_fill_count: 0,
            free_balance_pusd: 0.0,
            locked_balance_pusd: 0.0,
            pending_redemption_pusd: 0.0,
            available_for_kill_check_pusd: 0.0,
            binance_price: None,
            binance_candle_open: None,
            binance_kline_start_ms: None,
            last_trade_wall_ms: None,
            last_kline_wall_ms: None,
            up: SideBookView::default(),
            down: SideBookView::default(),
            recent_events: Vec::new(),
        }
    }
}

/// Shared state between strategy and TUI.
pub type SharedStatus = Arc<RwLock<StatusSnapshot>>;

/// Small ring buffer for recent log lines.
#[derive(Debug, Serialize, Deserialize)]
pub struct RecentLogBuffer {
    max_size: usize,
    lines: VecDeque<String>,
}

impl RecentLogBuffer {
    pub fn new(max_size: usize) -> Self {
        Self {
            max_size,
            lines: VecDeque::with_capacity(max_size),
        }
    }

    pub fn push(&mut self, line: String) {
        if self.lines.len() == self.max_size {
            self.lines.pop_front();
        }
        self.lines.push_back(line);
    }

    pub fn snapshot(&self) -> Vec<String> {
        self.lines.iter().cloned().collect()
    }
}

