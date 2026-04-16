//! Lightweight terminal UI for the lag‑arb bot.
//!
//! Renders a simple status table similar to the Python flash‑crash / orderbook
//! TUIs, but runs in its own task so it stays off the hot trading path.

use std::collections::VecDeque;
use std::fmt::Write as FmtWrite;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::RwLock;

use crate::polymarket::MarketManager;

/// Minimal ANSI color helpers (mirrors `lib/console.py::Colors`).
mod colors {
    pub const RESET: &str = "\x1b[0m";
    pub const BOLD: &str = "\x1b[1m";
    pub const DIM: &str = "\x1b[2m";

    pub const RED: &str = "\x1b[91m";
    pub const GREEN: &str = "\x1b[92m";
    pub const YELLOW: &str = "\x1b[93m";
    pub const BLUE: &str = "\x1b[94m";
    pub const MAGENTA: &str = "\x1b[95m";
    pub const CYAN: &str = "\x1b[96m";
    pub const WHITE: &str = "\x1b[97m";
}

/// Compact representation of one side of the orderbook for display.
#[derive(Debug, Clone, Default)]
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
#[derive(Debug, Clone, Default)]
pub struct StatusSnapshot {
    pub coin: String,
    pub paper: bool,

    /// Last time the **strategy** saw a relevant Polymarket order book update (used only for the
    /// coarse `[WS]` / `[REST]` TUI hint). This is **not** the raw WebSocket session state.
    pub last_book_ts: Option<Instant>,

    pub state: String, // "Idle" or "Holding"

    pub trades_closed: u32,
    pub total_pnl_usdc: f64,

    /// Live Binance spot price (USD).
    pub binance_price: Option<f64>,
    /// Last Binance tick direction: "Up" or "Down".
    pub binance_last_tick: Option<String>,

    /// Current Polymarket Oracle/Asset price (USD) from RTDS.
    pub oracle_price: Option<f64>,
    /// Target exit price (Binance price at entry); None when Idle.
    pub target_exit_price: Option<f64>,

    pub up: SideBookView,
    pub down: SideBookView,

    pub position: Option<PositionView>,

    pub recent_events: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct PositionView {
    pub side: String,
    pub entry_price: f64,
    pub current_price: f64,
    pub size_shares: f64,
    pub pnl: f64,
    pub hold_secs: u64,
}

/// Shared state between strategy and TUI.
pub type SharedStatus = Arc<RwLock<StatusSnapshot>>;

/// Small ring buffer for recent log lines.
#[derive(Debug)]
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

/// Format countdown with simple coloring based on remaining time.
fn format_countdown(minutes: i64, seconds: i64) -> String {
    use colors::*;

    if minutes < 0 {
        return "--:--".to_string();
    }
    let total_secs = minutes * 60 + seconds;
    if total_secs <= 0 {
        return format!("{RED}ENDED{RESET}");
    }

    let color = if total_secs <= 60 {
        RED
    } else if total_secs <= 180 {
        YELLOW
    } else {
        GREEN
    };

    format!("{color}{minutes:02}:{seconds:02}{RESET}")
}

/// Coarse feed freshness for the header (not literal REST vs WebSocket transport).
///
/// Green `[WS]` = recent book updates in the snapshot; yellow `[REST]` = stale timestamp;
/// red `[REST]` = no timestamp (never updated or cleared).
fn ws_status(last_book_ts: Option<Instant>) -> (&'static str, &'static str) {
    use colors::*;

    match last_book_ts {
        None => ("REST", RED),
        Some(t) => {
            let age = t.elapsed();
            if age <= Duration::from_secs(3) {
                ("WS", GREEN)
            } else {
                ("REST", YELLOW)
            }
        }
    }
}

/// Start the TUI renderer task.
///
/// This loop wakes every ~150ms, reads the latest `StatusSnapshot`, and prints
/// a full‑screen table to stdout.
pub async fn run_tui(status: SharedStatus, market_manager: Arc<MarketManager>) {
    use colors::*;

    let mut ticker = tokio::time::interval(Duration::from_millis(150));

    loop {
        ticker.tick().await;

        let snapshot = { status.read().await.clone() };
        let market = market_manager.current_market().await;

        let (mins, secs) = market
            .as_ref()
            .map(|m| m.get_countdown())
            .unwrap_or((-1, -1));
        let countdown = format_countdown(mins, secs);
        let (ws, ws_color) = ws_status(snapshot.last_book_ts);

        let mut lines: Vec<String> = Vec::new();

        // Header
        lines.push(format!("{BOLD}{}{RESET}", "=".repeat(80)));
        let paper_prefix = if snapshot.paper {
            format!("{YELLOW}[PAPER]{RESET} ")
        } else {
            String::new()
        };

        let mut header = String::new();
        let _ = write!(
            &mut header,
            "{paper_prefix}{CYAN}[{coin}]{RESET} [{ws_color}{ws}{RESET}] Ends: {countdown} | State: {state} | Trades: {trades} | PnL: ",
            coin = snapshot.coin,
            state = snapshot.state,
            trades = snapshot.trades_closed,
        );

        let pnl_color = if snapshot.total_pnl_usdc >= 0.0 {
            GREEN
        } else {
            RED
        };
        let _ = write!(
            &mut header,
            "{pnl_color}${pnl:+.2}{RESET}",
            pnl = snapshot.total_pnl_usdc
        );

        lines.push(header);
        lines.push(format!("{BOLD}{}{RESET}", "=".repeat(80)));

        // Market info / question.
        if let Some(m) = &market {
            lines.push(format!("Market: {}", m.question));
            lines.push(format!("Slug:   {}", m.slug));
            lines.push(String::new());
        }

        // Binance data (above orderbook).
        let binance_price_str = snapshot
            .binance_price
            .map(|p| format!("${:.2}", p))
            .unwrap_or_else(|| "—".to_string());
        let binance_tick_str = snapshot
            .binance_last_tick
            .as_deref()
            .unwrap_or("—");
        let binance_tick_color = match binance_tick_str {
            "Up" => GREEN,
            "Down" => RED,
            _ => DIM,
        };
        lines.push(format!(
            "{BOLD}Binance:{RESET} Price: {CYAN}{price}{RESET}  |  Last tick: {tick_color}{tick}{RESET}",
            price = binance_price_str,
            tick = binance_tick_str,
            tick_color = binance_tick_color,
        ));
        let oracle_str = snapshot
            .oracle_price
            .map(|p| format!("${:.2}", p))
            .unwrap_or_else(|| "—".to_string());
        let target_str = snapshot
            .target_exit_price
            .map(|p| format!("${:.2}", p))
            .unwrap_or_else(|| "—".to_string());
        lines.push(format!(
            "{BOLD}Oracle:{RESET} Current: {CYAN}{oracle}{RESET}  |  Target exit: {target}",
            oracle = oracle_str,
            target = target_str,
        ));
        lines.push(String::new());

        // Orderbook header.
        lines.push(format!(
            "{GREEN}{:^39}{RESET}|{RED}{:^39}{RESET}",
            "UP", "DOWN"
        ));
        lines.push(format!(
            "{:>9} {:>9} | {:>9} {:>9}|{:>9} {:>9} | {:>9} {:>9}",
            "Bid", "Size", "Ask", "Size", "Bid", "Size", "Ask", "Size"
        ));
        lines.push("-".to_string().repeat(80));

        // Show up to 5 levels each side.
        let depth = 5usize;
        for i in 0..depth {
            let up_bid = snapshot
                .up
                .bids
                .get(i)
                .map(|(p, s)| format!("{:>9.4} {:>9.1}", p, s))
                .unwrap_or_else(|| format!("{:>9} {:>9}", "--", "--"));
            let up_ask = snapshot
                .up
                .asks
                .get(i)
                .map(|(p, s)| format!("{:>9.4} {:>9.1}", p, s))
                .unwrap_or_else(|| format!("{:>9} {:>9}", "--", "--"));
            let down_bid = snapshot
                .down
                .bids
                .get(i)
                .map(|(p, s)| format!("{:>9.4} {:>9.1}", p, s))
                .unwrap_or_else(|| format!("{:>9} {:>9}", "--", "--"));
            let down_ask = snapshot
                .down
                .asks
                .get(i)
                .map(|(p, s)| format!("{:>9.4} {:>9.1}", p, s))
                .unwrap_or_else(|| format!("{:>9} {:>9}", "--", "--"));

            lines.push(format!(
                "{up_bid} | {up_ask}|{down_bid} | {down_ask}",
            ));
        }

        lines.push("-".to_string().repeat(80));

        // Summary row with mids/spreads.
        lines.push(format!(
            "Mid: {GREEN}{:.4}{RESET}  Spread: {:.4}           |Mid: {RED}{:.4}{RESET}  Spread: {:.4}",
            snapshot.up.mid, snapshot.up.spread, snapshot.down.mid, snapshot.down.spread
        ));

        // Position section.
        lines.push(String::new());
        lines.push(format!("{BOLD}Position:{RESET}"));
        if let Some(p) = &snapshot.position {
            let side_color = if p.side.eq_ignore_ascii_case("up") {
                GREEN
            } else {
                RED
            };
            lines.push(format!(
                "  {BOLD}{side_color}{side:4}{RESET} Entry: {entry:.4} | Current: {curr:.4} | Size: {size:.4} shares | PnL: {pnl_color}${pnl:+.2}{RESET} | Hold: {hold:.0}s",
                side = p.side.to_uppercase(),
                entry = p.entry_price,
                curr = p.current_price,
                size = p.size_shares,
                pnl_color = if p.pnl >= 0.0 { GREEN } else { RED },
                pnl = p.pnl,
                hold = p.hold_secs,
            ));
        } else {
            lines.push(format!("  {CYAN}(no open position){RESET}"));
        }

        // Recent events.
        if !snapshot.recent_events.is_empty() {
            lines.push("-".to_string().repeat(80));
            lines.push(format!("{BOLD}Recent Events:{RESET}"));
            for line in &snapshot.recent_events {
                lines.push(format!("  {line}"));
            }
        }

        lines.push(format!("{DIM}Press Ctrl+C to exit{RESET}"));

        let output = format!("\x1b[H\x1b[J{}", lines.join("\n"));
        println!("{output}");
    }
}

