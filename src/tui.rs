//! Lightweight terminal UI for the lag‑arb bot.
//!
//! Renders a boxed dashboard layout (wireframe): header, account/market panels,
//! signals, dual order book, recent events. Runs in its own task off the hot path.

use std::collections::VecDeque;
use std::fmt::Write as FmtWrite;
use std::sync::Arc;
use std::time::Duration;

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
#[derive(Debug, Clone)]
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
    pub fair_price: Option<f64>,
    pub fair_edge: Option<f64>,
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
            fair_price: None,
            fair_edge: None,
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

fn wall_now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Time until current 15m candle closes (Binance bucket end).
fn format_bucket_countdown(kline_start_ms: u64) -> Option<String> {
    let close_ms = kline_start_ms.saturating_add(15 * 60 * 1000);
    let now_ms = wall_now_ms();
    let rem_s = ((close_ms as i128) - (now_ms as i128)).max(0) as i64;
    Some(format_bucket_close_secs(rem_s))
}

fn format_bucket_close_secs(total_secs: i64) -> String {
    if total_secs <= 0 {
        return "0s".to_string();
    }
    let m = total_secs / 60;
    let s = total_secs % 60;
    if m > 0 {
        format!("{m}m{s:02}s")
    } else {
        format!("{s}s")
    }
}

/// Wireframe-style feed segment: `[^ 1.6s]` when fresh, `[X 1326s]` when stale/missing.
fn format_feed_segment(label: &str, age_secs: Option<f64>) -> String {
    use colors::*;
    match age_secs {
        None => format!("{label} [{RED}X —{RESET}]"),
        Some(a) if a < 2.0 => format!("{label} [{GREEN}^{a:.1}s{RESET}]"),
        Some(a) => format!("{label} [{RED}X {a:.1}s{RESET}]"),
    }
}

fn format_pnl_session_colored(pnl: f64, started_bankroll: f64) -> String {
    use colors::*;
    if pnl > 1e-9 {
        format!("{GREEN}+${:.2}{RESET}", pnl)
    } else if pnl.abs() <= 1e-9 {
        format!("${:.2}", 0.0_f64)
    } else {
        let loss = -pnl;
        let thresh = started_bankroll.max(1e-9) * 0.10;
        if loss < thresh {
            format!("{YELLOW}-${:.2}{RESET}", loss)
        } else {
            format!("{RED}-${:.2}{RESET}", loss)
        }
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

// --- Layout (wireframe): outer width, box drawing, truncation ---

fn outer_width() -> usize {
    std::env::var("COLUMNS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&w| w >= 60)
        .unwrap_or(96)
}

fn rule(w: usize) -> String {
    use colors::*;
    format!("{BOLD}{}{RESET}", "=".repeat(w))
}

/// Strip ANSI escapes for measuring/truncating visible width.
fn strip_ansi(s: &str) -> String {
    let mut out = String::new();
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        if c == '\x1b' && it.peek() == Some(&'[') {
            it.next();
            for x in it.by_ref() {
                if x == 'm' {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn truncate_visible(s: &str, max_chars: usize) -> String {
    let plain = strip_ansi(s);
    let n = plain.chars().count();
    if n <= max_chars {
        return s.to_string();
    }
    plain.chars().take(max_chars.saturating_sub(1)).chain(std::iter::once('…')).collect()
}

/// `┌─ title ───────┐` total width `total` (including corners).
fn box_top_title(total: usize, title: &str) -> String {
    let inner = total.saturating_sub(2);
    let mid = format!("─ {title} ─");
    let mid_len = mid.chars().count();
    let dashes = inner.saturating_sub(mid_len);
    format!("┌{mid}{}┐", "─".repeat(dashes.max(1)))
}

fn box_bottom(total: usize) -> String {
    format!("└{}┘", "─".repeat(total.saturating_sub(2)))
}

/// Content width between `│ ` and ` │` for a box row of total width `box_total`.
fn box_content_w(box_total: usize) -> usize {
    box_total.saturating_sub(4)
}

fn box_line_inner(box_total: usize, text: &str) -> String {
    let inner_w = box_content_w(box_total);
    let t = truncate_visible(text, inner_w);
    let plain = strip_ansi(&t);
    let pad = inner_w.saturating_sub(plain.chars().count());
    format!("│ {}{} │", t, " ".repeat(pad))
}

/// Two side-by-side boxes: `left_total` + `gap` + `right_total` + leading space = `outer`.
fn render_account_market_row(
    outer: usize,
    left_total: usize,
    right_total: usize,
    left_lines: &[String],
    right_lines: &[String],
) -> Vec<String> {
    let gap = outer.saturating_sub(1 + left_total + right_total);
    let gap_ch = if gap > 0 { " ".repeat(gap) } else { " ".to_string() };

    let n = left_lines.len().max(right_lines.len());
    let mut out = Vec::new();

    let top_l = box_top_title(left_total, "ACCOUNT & RISK");
    let top_r = box_top_title(right_total, "MARKET & EXCHANGE OVERVIEW");
    out.push(format!(" {}{}{}", top_l, gap_ch, top_r));

    for i in 0..n {
        let l = left_lines.get(i).map(|s| s.as_str()).unwrap_or("");
        let r = right_lines.get(i).map(|s| s.as_str()).unwrap_or("");
        out.push(format!(
            " {}{}{}",
            box_line_inner(left_total, l),
            gap_ch,
            box_line_inner(right_total, r)
        ));
    }

    let bot_l = box_bottom(left_total);
    let bot_r = box_bottom(right_total);
    out.push(format!(" {}{}{}", bot_l, gap_ch, bot_r));
    out
}

fn full_width_box_lines(outer: usize, title: &str, body: &[String]) -> Vec<String> {
    let total = outer.saturating_sub(1);
    let mut v = Vec::new();
    v.push(format!(" {}", box_top_title(total, title)));
    for line in body {
        v.push(format!(" {}", box_line_inner(total, line)));
    }
    v.push(format!(" {}", box_bottom(total)));
    v
}

fn display_state_upper(state: &str) -> String {
    state.to_uppercase()
}

/// Start the TUI renderer task.
///
/// This loop wakes every ~150ms, reads the latest `StatusSnapshot`, and prints
/// a full‑screen layout to stdout.
pub async fn run_tui(status: SharedStatus, market_manager: Arc<MarketManager>) {
    use colors::*;

    let mut ticker = tokio::time::interval(Duration::from_millis(150));
    let mut gate_reason_state: Option<(String, std::time::Instant)> = None;

    loop {
        ticker.tick().await;

        let snapshot = { status.read().await.clone() };
        let market = market_manager.current_market().await;

        let (mins, secs) = market
            .as_ref()
            .map(|m| m.get_countdown())
            .unwrap_or((-1, -1));
        let countdown = format_countdown(mins, secs);

        let w = outer_width();

        let spot_age = snapshot.spot_age_ms;
        let ask_age = snapshot.ask_age_ms;
        let conn_color = {
            let s = spot_age.unwrap_or(u64::MAX);
            let a = ask_age.unwrap_or(u64::MAX);
            if s >= 2_000 || a >= 2_000 {
                RED
            } else if s >= 1_000 || a >= 1_000 {
                YELLOW
            } else {
                GREEN
            }
        };

        let kill_avail = snapshot.available_for_kill_check_pusd;
        let (kill_badge, kill_color, kill_bold) = if kill_avail <= 0.0 {
            ("ARMED — TRADING HALTED", RED, true)
        } else if kill_avail <= 5.0 {
            ("WARN", YELLOW, false)
        } else if kill_avail <= 10.0 {
            ("OK", WHITE, false)
        } else {
            ("SAFE", GREEN, false)
        };

        let now_ms = wall_now_ms();
        let trade_age_s = snapshot
            .last_trade_wall_ms
            .map(|t| (now_ms.saturating_sub(t)) as f64 / 1000.0);
        let kline_age_s = snapshot
            .last_kline_wall_ms
            .map(|t| (now_ms.saturating_sub(t)) as f64 / 1000.0);

        let mut lines: Vec<String> = Vec::new();

        lines.push(rule(w));

        if !snapshot.paper {
            lines.push(format!(
                "{YELLOW}[LIVE MODE]{RESET} Headline bankroll is InventoryTracker until on-chain wallet reconciliation lands."
            ));
            lines.push(
                "            Provisional kline resolution + Gamma confirmation (~30s); verify vs Polymarket UI."
                    .to_string(),
            );
        }

        let paper_prefix = if snapshot.paper {
            format!("{YELLOW}[PAPER]{RESET} ")
        } else {
            String::new()
        };

        let pnl_s = snapshot.pnl_session_pusd.unwrap_or(f64::NAN);
        let started_br = snapshot.session_started_bankroll_pusd;
        let pnl_fmt = if pnl_s.is_finite() {
            format_pnl_session_colored(pnl_s, started_br)
        } else {
            "—".to_string()
        };

        let state_u = display_state_upper(&snapshot.state);
        let mut header = String::new();
        let _ = write!(
            &mut header,
            " {paper_prefix}{CYAN}[{}]{RESET} [[{conn_color}CONN{RESET}]] | State: {BOLD}{state_u}{RESET} | Ends: {countdown} | \
             {BOLD}PnL:{RESET} {pnl_fmt} | Pos: {}/{} | Open: {} Close: {}",
            snapshot.coin,
            snapshot.buy_count,
            snapshot.max_buys_for_market,
            snapshot.trades_opened_session,
            snapshot.trades_closed_session,
        );
        lines.push(header);
        lines.push(rule(w));

        // --- Row 2: account (left) + market (right) ---
        let br = snapshot.available_for_kill_check_pusd;
        let started = snapshot.session_started_bankroll_pusd.max(1e-9);
        let pct = (br / started - 1.0) * 100.0;

        let kill_kill = if kill_bold {
            format!("{BOLD}{kill_color}[{kill_badge}]{RESET}")
        } else {
            format!("{kill_color}[{kill_badge}]{RESET}")
        };
        let left_body = vec![
            format!("Bankroll : ${:.2} ({:+.1}%)", br, pct),
            format!(
                "Balances : Free ${:.2} | Lock ${:.2}",
                snapshot.free_balance_pusd, snapshot.locked_balance_pusd
            ),
            format!(
                "Kill Sw  : {kill_kill} (avail ${:.2})",
                snapshot.available_for_kill_check_pusd
            ),
        ];

        let open_str = snapshot
            .binance_candle_open
            .map(|p| format!("${:.2}", p))
            .unwrap_or_else(|| "—".to_string());
        let last_str = snapshot
            .binance_price
            .map(|p| format!("${:.2}", p))
            .unwrap_or_else(|| "—".to_string());

        let bucket_line = if let Some(ks) = snapshot.binance_kline_start_ms {
            let cd = format_bucket_countdown(ks).unwrap_or_else(|| "?".to_string());
            format!("Bucket : Closes in {cd}")
        } else {
            "Bucket : —".to_string()
        };

        let trade_seg = format_feed_segment("trade_ws", trade_age_s);
        let kline_seg = format_feed_segment("kline_15m", kline_age_s);
        let feeds_line = format!("Feeds  : {trade_seg} | {kline_seg}");

        let mut right_body: Vec<String> = Vec::new();
        if let Some(m) = &market {
            right_body.push(format!(
                "Market : {}",
                truncate_visible(&m.question, 52)
            ));
            right_body.push(format!("Slug   : {}", truncate_visible(&m.slug, 52)));
        } else {
            right_body.push("Market : —".to_string());
            right_body.push("Slug   : —".to_string());
        }
        right_body.push(format!(
            "Binance: Open {}  | Last {}",
            open_str, last_str
        ));
        right_body.push(bucket_line);
        right_body.push(feeds_line);

        // left_total + right_total + gap(1) + leading_space(1) = w  → left + right = w - 2
        let pair_w = w.saturating_sub(2);
        let left_total = 38usize.min(pair_w / 2);
        let right_total = pair_w.saturating_sub(left_total);
        lines.extend(render_account_market_row(
            w,
            left_total,
            right_total,
            &left_body,
            &right_body,
        ));

        // --- ALGORITHM ---
        let fmt_age = |age: Option<u64>| -> String {
            let Some(ms) = age else {
                return format!("{RED}—{RESET}");
            };
            let c = if ms < 1_000 {
                GREEN
            } else if ms < 2_000 {
                YELLOW
            } else {
                RED
            };
            format!("{c}{ms}ms{RESET}")
        };

        let drift_str = snapshot
            .drift_bps_raw
            .map(|d| format!("{:+.2}bps", d))
            .unwrap_or_else(|| "--".to_string());
        let time_left_str = snapshot
            .time_left_s
            .map(|t| format!("{}s", t))
            .unwrap_or_else(|| "--".to_string());

        let up_ask_str = snapshot
            .up_ask
            .map(|p| format!("{:.4}", p))
            .unwrap_or_else(|| "—".to_string());
        let down_ask_str = snapshot
            .down_ask
            .map(|p| format!("{:.4}", p))
            .unwrap_or_else(|| "—".to_string());

        let fair_str = snapshot
            .fair_price
            .map(|p| format!("{:.4}", p))
            .unwrap_or_else(|| "--".to_string());
        let edge_str = snapshot
            .fair_edge
            .map(|e| format!("{:+.4}", e))
            .unwrap_or_else(|| "--".to_string());

        let gate_drift = if snapshot.drift_ok {
            format!("{GREEN}OK{RESET}")
        } else {
            format!("{RED}NO{RESET}")
        };
        let gate_time = if snapshot.time_ok {
            format!("{GREEN}OK{RESET}")
        } else {
            format!("{RED}NO{RESET}")
        };
        let gate_price = if snapshot.price_ok {
            format!("{GREEN}OK{RESET}")
        } else {
            format!("{RED}NO{RESET}")
        };
        let gate_data = if snapshot.data_ok {
            format!("{GREEN}OK{RESET}")
        } else {
            format!("{RED}NO{RESET}")
        };

        let reason = snapshot.gate_fail_reason.clone().unwrap_or_else(|| "—".to_string());
        let now = std::time::Instant::now();
        let dim_reason = match &mut gate_reason_state {
            Some((prev, since)) if *prev == reason => {
                now.duration_since(*since) > Duration::from_secs(10)
            }
            Some((prev, since)) => {
                *prev = reason.clone();
                *since = now;
                false
            }
            None => {
                gate_reason_state = Some((reason.clone(), now));
                false
            }
        };

        let fail_suffix = if reason != "—" {
            let r = if dim_reason {
                format!("{DIM}{reason}{RESET}")
            } else {
                reason.clone()
            };
            format!("  >> FAIL REASON: {r}")
        } else {
            String::new()
        };

        let sig_line = format!(
            "Signal: Drift {drift} | Tau {tau} | Fair {fair} | Edge {edge} (ref_floor {floor:.2})",
            drift = drift_str,
            tau = time_left_str,
            fair = fair_str,
            edge = edge_str,
            floor = snapshot.edge_floor,
        );
        let gates_line = format!(
            "Gates : Drift[{gate_drift}] | Time[{gate_time}] | Price[{gate_price}] | Data[{gate_data}]{fail_suffix}",
        );
        let fresh_line = format!(
            "Fresh : spot_age {} | ask_age {} | best_ask(up/down) {GREEN}{up}{RESET}/{RED}{down}{RESET}",
            fmt_age(snapshot.spot_age_ms),
            fmt_age(snapshot.ask_age_ms),
            up = up_ask_str,
            down = down_ask_str,
        );

        lines.extend(full_width_box_lines(
            w,
            "ALGORITHM SIGNALS & GATES",
            &[sig_line, gates_line, fresh_line],
        ));

        // --- ORDER BOOK ---
        lines.extend(render_order_book_panel(w, &snapshot));

        // --- RECENT EVENTS ---
        let ev_body: Vec<String> = if snapshot.recent_events.is_empty() {
            vec!["(no events)".to_string()]
        } else {
            snapshot
                .recent_events
                .iter()
                .rev()
                .take(20)
                .rev()
                .map(|line| truncate_visible(line, w.saturating_sub(6)))
                .collect()
        };
        lines.extend(full_width_box_lines(w, "RECENT EVENTS", &ev_body));

        lines.push(format!("{DIM}Press Ctrl+C to exit{RESET}"));

        let output = format!("\x1b[H\x1b[J{}", lines.join("\n"));
        println!("{output}");
    }
}

fn render_order_book_panel(w: usize, snapshot: &StatusSnapshot) -> Vec<String> {
    use colors::*;

    let total = w.saturating_sub(1);
    let inner_content = box_content_w(total);
    let sep_col = " │ ";
    let sep_w = strip_ansi(sep_col).chars().count();

    let mut out = Vec::new();
    out.push(format!(" {}", box_top_title(total, "ORDER BOOK (MARKET DEPTH)")));

    let up_title = format!("{GREEN}[ UP CONTRACT ]{RESET}");
    let down_title = format!("{RED}[ DOWN CONTRACT ]{RESET}");
    let row1 = format_two_halves(inner_content, sep_col, &up_title, &down_title);
    out.push(format!(" {}", box_line_inner(total, &row1)));

    let hdr_l = "    Bid     Size  |   Ask     Size";
    let hdr_r = "    Bid     Size  |   Ask     Size";
    let row2 = format_two_halves_plain(inner_content, sep_col, hdr_l, hdr_r);
    out.push(format!(" {}", box_line_inner(total, &row2)));

    let col_budget = (inner_content.saturating_sub(sep_w)) / 2;
    let rule_half = format!("{:-^1$}", "", col_budget.saturating_sub(2).max(3));
    let row3 = format_two_halves_plain(inner_content, sep_col, &rule_half, &rule_half);
    out.push(format!(" {}", box_line_inner(total, &row3)));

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

        let cell_l = format!("{up_bid} | {up_ask}");
        let cell_r = format!("{down_bid} | {down_ask}");
        let row = format_two_halves_plain(inner_content, sep_col, &cell_l, &cell_r);
        out.push(format!(" {}", box_line_inner(total, &row)));
    }

    let rule2 = format_two_halves_plain(inner_content, sep_col, &rule_half, &rule_half);
    out.push(format!(" {}", box_line_inner(total, &rule2)));

    let mid_l = format!(
        "Mid: {GREEN}{:.4}{RESET} | Spread: {:.4}",
        snapshot.up.mid, snapshot.up.spread
    );
    let mid_r = format!(
        "Mid: {RED}{:.4}{RESET} | Spread: {:.4}",
        snapshot.down.mid, snapshot.down.spread
    );
    let row_mid = format_two_halves(inner_content, sep_col, &mid_l, &mid_r);
    out.push(format!(" {}", box_line_inner(total, &row_mid)));

    out.push(format!(" {}", box_bottom(total)));
    out
}

/// Pad/truncate each half; join with separator; total ≈ `inner` visible width.
fn format_two_halves(inner: usize, sep: &str, left: &str, right: &str) -> String {
    format_two_halves_impl(inner, sep, left, right, true)
}

fn format_two_halves_plain(inner: usize, sep: &str, left: &str, right: &str) -> String {
    format_two_halves_impl(inner, sep, left, right, false)
}

fn format_two_halves_impl(
    inner: usize,
    sep: &str,
    left: &str,
    right: &str,
    _ansi_pad: bool,
) -> String {
    let sep_w = strip_ansi(sep).chars().count();
    let budget_each = inner.saturating_sub(sep_w) / 2;
    let left_vis = truncate_visible(left, budget_each);
    let right_vis = truncate_visible(right, budget_each);
    let pl = strip_ansi(&left_vis).chars().count();
    let pr = strip_ansi(&right_vis).chars().count();
    let pad_l = budget_each.saturating_sub(pl);
    let pad_r = budget_each.saturating_sub(pr);
    format!(
        "{}{}{}{}{}",
        left_vis,
        " ".repeat(pad_l),
        sep,
        right_vis,
        " ".repeat(pad_r)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn box_top_title_width() {
        let s = box_top_title(38, "ACCOUNT & RISK");
        assert_eq!(s.chars().count(), 38);
    }

    #[test]
    fn rule_respects_width() {
        let r = rule(96);
        assert!(r.contains(&"=".repeat(96)));
    }
}
