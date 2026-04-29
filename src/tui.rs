//! Ratatui-based dashboard for watching the bot over UDP.

use std::collections::VecDeque;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::status::StatusSnapshot;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::prelude::{Alignment, Color, Frame, Line, Span, Style};
use ratatui::widgets::{Block, Borders, Cell, List, ListItem, Paragraph, Row, Sparkline, Table, Wrap};

#[derive(Debug, Clone)]
pub struct HistorySeries {
    pub values: Vec<u64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
}

impl HistorySeries {
    pub fn from_f64(series: &VecDeque<f64>) -> Self {
        if series.is_empty() {
            return Self {
                values: Vec::new(),
                min: None,
                max: None,
            };
        }
        let mut min = f64::INFINITY;
        let mut max = f64::NEG_INFINITY;
        for &v in series.iter() {
            if v.is_finite() {
                min = min.min(v);
                max = max.max(v);
            }
        }
        if !min.is_finite() || !max.is_finite() {
            return Self {
                values: Vec::new(),
                min: None,
                max: None,
            };
        }

        // Sparkline needs u64. Shift + scale into a positive range.
        let scale = 100.0; // 0.01 resolution for both PnL and drift
        let pad = 1.0; // keep a little headroom
        let lo = (min - pad) * scale;
        let mut out: Vec<u64> = Vec::with_capacity(series.len());
        for &v in series.iter() {
            let vv = if v.is_finite() { v } else { min };
            let shifted = (vv * scale) - lo;
            out.push(shifted.max(0.0).round() as u64);
        }

        Self {
            values: out,
            min: Some(min),
            max: Some(max),
        }
    }
}

#[derive(Debug, Clone)]
pub struct UiHistory {
    pub pnl: HistorySeries,
    pub drift_bps: HistorySeries,
}

fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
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

fn format_bucket_countdown(kline_start_ms: u64) -> Option<String> {
    let close_ms = kline_start_ms.saturating_add(15 * 60 * 1000);
    let now_ms = wall_now_ms();
    let rem_s = ((close_ms as i128) - (now_ms as i128)).max(0) as i64;
    Some(format_bucket_close_secs(rem_s))
}

fn conn_color(spot_age_ms: Option<u64>, ask_age_ms: Option<u64>) -> Color {
    let s = spot_age_ms.unwrap_or(u64::MAX);
    let a = ask_age_ms.unwrap_or(u64::MAX);
    if s >= 2_000 || a >= 2_000 {
        Color::Red
    } else if s >= 1_000 || a >= 1_000 {
        Color::Yellow
    } else {
        Color::Green
    }
}

fn countdown_label(time_left_s: Option<i64>) -> (String, Color) {
    let Some(t) = time_left_s else {
        return ("--:--".to_string(), Color::Gray);
    };
    if t <= 0 {
        return ("ENDED".to_string(), Color::Red);
    }
    let mins = t / 60;
    let secs = t % 60;
    let color = if t <= 60 {
        Color::Red
    } else if t <= 180 {
        Color::Yellow
    } else {
        Color::Green
    };
    (format!("{mins:02}:{secs:02}"), color)
}

fn kill_badge(avail: f64) -> (&'static str, Color) {
    if avail <= 0.0 {
        ("ARMED — TRADING HALTED", Color::Red)
    } else if avail <= 5.0 {
        ("WARN", Color::Yellow)
    } else if avail <= 10.0 {
        ("OK", Color::White)
    } else {
        ("SAFE", Color::Green)
    }
}

fn pct_change(now: f64, started: f64) -> Option<f64> {
    if !(now.is_finite() && started.is_finite() && started.abs() > 1e-9) {
        return None;
    }
    Some((now / started - 1.0) * 100.0)
}

fn fmt_opt_f64_money(v: Option<f64>) -> String {
    v.filter(|x| x.is_finite())
        .map(|x| format!("${x:.2}"))
        .unwrap_or_else(|| "—".to_string())
}

fn fmt_opt_f64_4dp(v: Option<f64>) -> String {
    v.filter(|x| x.is_finite())
        .map(|x| format!("{x:.4}"))
        .unwrap_or_else(|| "—".to_string())
}

fn fmt_opt_u64_ms(v: Option<u64>) -> String {
    v.map(|ms| format!("{ms}ms")).unwrap_or_else(|| "—".to_string())
}

fn render_header(area: Rect, f: &mut Frame<'_>, s: &StatusSnapshot) {
    let (ends, ends_color) = countdown_label(s.time_left_s);
    let conn = conn_color(s.spot_age_ms, s.ask_age_ms);
    let paper = if s.paper { "[PAPER] " } else { "" };
    let pnl = s
        .pnl_session_pusd
        .filter(|v| v.is_finite())
        .map(|p| {
            if p >= 0.0 {
                (format!("+${p:.2}"), Color::Green)
            } else {
                (format!("-${:.2}", -p), Color::Red)
            }
        })
        .unwrap_or(("—".to_string(), Color::Gray));

    let line = Line::from(vec![
        Span::raw(paper),
        Span::styled(format!("[{}] ", s.coin), Style::default().fg(Color::Cyan)),
        Span::raw("["),
        Span::styled("CONN", Style::default().fg(conn)),
        Span::raw("] | "),
        Span::raw(format!("State: {} | ", s.state.to_uppercase())),
        Span::raw("Ends: "),
        Span::styled(ends, Style::default().fg(ends_color)),
        Span::raw(" | PnL: "),
        Span::styled(pnl.0, Style::default().fg(pnl.1)),
        Span::raw(format!(
            " | Pos: {}/{} | Open: {} Close: {}",
            s.buy_count, s.max_buys_for_market, s.trades_opened_session, s.trades_closed_session
        )),
    ]);

    f.render_widget(
        Paragraph::new(vec![line])
            .alignment(Alignment::Left)
            .wrap(Wrap { trim: true }),
        area,
    );
}

fn block(title: &str) -> Block<'static> {
    Block::default()
        .borders(Borders::ALL)
        .title(title.to_string())
}

fn render_account_risk(area: Rect, f: &mut Frame<'_>, s: &StatusSnapshot) {
    let br = s.available_for_kill_check_pusd;
    let pct = pct_change(br, s.session_started_bankroll_pusd)
        .map(|p| format!("{p:+.1}%"))
        .unwrap_or_else(|| "—".to_string());
    let (badge, badge_color) = kill_badge(br);

    let lines = vec![
        Line::from(format!("Bankroll : ${br:.2} ({pct})")),
        Line::from(format!(
            "Balances : Free ${:.2} | Lock ${:.2}",
            s.free_balance_pusd, s.locked_balance_pusd
        )),
        Line::from(vec![
            Span::raw("Kill Sw  : ["),
            Span::styled(badge, Style::default().fg(badge_color)),
            Span::raw(format!("] (avail ${br:.2})")),
        ]),
    ];

    f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }).block(block("ACCOUNT & RISK")), area);
}

fn render_market_overview(area: Rect, f: &mut Frame<'_>, s: &StatusSnapshot) {
    let slug = s.market_slug.clone().unwrap_or_else(|| "—".to_string());
    let open = fmt_opt_f64_money(s.binance_candle_open);
    let last = fmt_opt_f64_money(s.binance_price);
    let bucket = s
        .binance_kline_start_ms
        .and_then(format_bucket_countdown)
        .unwrap_or_else(|| "—".to_string());

    let now_ms = wall_now_ms();
    let trade_age_s = s
        .last_trade_wall_ms
        .map(|t| (now_ms.saturating_sub(t)) as f64 / 1000.0);
    let kline_age_s = s
        .last_kline_wall_ms
        .map(|t| (now_ms.saturating_sub(t)) as f64 / 1000.0);

    let feed_seg = |label: &str, age_s: Option<f64>| -> Line<'static> {
        match age_s {
            None => Line::from(vec![
                Span::raw(label.to_string()),
                Span::raw(" ["),
                Span::styled("X", Style::default().fg(Color::Red)),
                Span::raw(" —]"),
            ]),
            Some(a) if a < 2.0 => Line::from(vec![
                Span::raw(label.to_string()),
                Span::raw(" ["),
                Span::styled(format!("^ {:.1}s", a), Style::default().fg(Color::Green)),
                Span::raw("]"),
            ]),
            Some(a) => Line::from(vec![
                Span::raw(label.to_string()),
                Span::raw(" ["),
                Span::styled(format!("X {:.1}s", a), Style::default().fg(Color::Red)),
                Span::raw("]"),
            ]),
        }
    };

    let lines = vec![
        Line::from("Market : —"),
        Line::from(format!("Slug   : {slug}")),
        Line::from(format!("Binance: Open {open} | Last {last}")),
        Line::from(format!("Bucket : Closes in {bucket}")),
        Line::from(vec![
            Span::raw("Feeds  : "),
            Span::raw(feed_seg("trade_ws", trade_age_s).to_string()),
            Span::raw(" | "),
            Span::raw(feed_seg("kline_15m", kline_age_s).to_string()),
        ]),
    ];

    f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }).block(block("MARKET & EXCHANGE OVERVIEW")), area);
}

fn render_algo_gates(area: Rect, f: &mut Frame<'_>, s: &StatusSnapshot) {
    let drift = s.drift_bps_raw.map(|d| format!("{d:+.2}bps")).unwrap_or_else(|| "—".to_string());
    let tau = s.time_left_s.map(|t| format!("{t}s")).unwrap_or_else(|| "—".to_string());
    let fair = fmt_opt_f64_4dp(s.fair_price);
    let edge = s.fair_edge.map(|e| format!("{e:+.4}")).unwrap_or_else(|| "—".to_string());

    let gate = |ok: bool| -> Span<'static> {
        if ok {
            Span::styled("OK", Style::default().fg(Color::Green))
        } else {
            Span::styled("NO", Style::default().fg(Color::Red))
        }
    };

    let reason = s.gate_fail_reason.clone().unwrap_or_else(|| "—".to_string());

    let lines = vec![
        Line::from(format!(
            "Signal: Drift {drift} | Tau {tau} | Fair {fair} | Edge {edge} (ref_floor {:.2})",
            s.edge_floor
        )),
        Line::from(vec![
            Span::raw("Gates : Drift["),
            gate(s.drift_ok),
            Span::raw("] | Time["),
            gate(s.time_ok),
            Span::raw("] | Price["),
            gate(s.price_ok),
            Span::raw("] | Data["),
            gate(s.data_ok),
            Span::raw("]  >> FAIL REASON: "),
            Span::raw(reason),
        ]),
        Line::from(format!(
            "Fresh : spot_age {} | ask_age {} | best_ask(up/down) {}/{}",
            fmt_opt_u64_ms(s.spot_age_ms),
            fmt_opt_u64_ms(s.ask_age_ms),
            fmt_opt_f64_4dp(s.up_ask),
            fmt_opt_f64_4dp(s.down_ask),
        )),
    ];

    f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }).block(block("ALGORITHM SIGNALS & GATES")), area);
}

fn render_order_book(area: Rect, f: &mut Frame<'_>, s: &StatusSnapshot) {
    let mut rows: Vec<Row> = Vec::new();

    // Header row.
    rows.push(Row::new(vec![
        Cell::from(Span::styled("UP", Style::default().fg(Color::Green))),
        Cell::from("Bid"),
        Cell::from("Size"),
        Cell::from("Ask"),
        Cell::from("Size"),
        Cell::from(Span::styled("│", Style::default().fg(Color::DarkGray))),
        Cell::from(Span::styled("DOWN", Style::default().fg(Color::Red))),
        Cell::from("Bid"),
        Cell::from("Size"),
        Cell::from("Ask"),
        Cell::from("Size"),
    ]).style(Style::default().fg(Color::Gray)));

    for i in 0..5 {
        let (ubp, ubs) = s
            .up
            .bids
            .get(i)
            .map(|(p, sz)| (format!("{p:.4}"), format!("{sz:.1}")))
            .unwrap_or_else(|| ("--".to_string(), "--".to_string()));
        let (uap, uas) = s
            .up
            .asks
            .get(i)
            .map(|(p, sz)| (format!("{p:.4}"), format!("{sz:.1}")))
            .unwrap_or_else(|| ("--".to_string(), "--".to_string()));
        let (dbp, dbs) = s
            .down
            .bids
            .get(i)
            .map(|(p, sz)| (format!("{p:.4}"), format!("{sz:.1}")))
            .unwrap_or_else(|| ("--".to_string(), "--".to_string()));
        let (dap, das) = s
            .down
            .asks
            .get(i)
            .map(|(p, sz)| (format!("{p:.4}"), format!("{sz:.1}")))
            .unwrap_or_else(|| ("--".to_string(), "--".to_string()));

        rows.push(Row::new(vec![
            Cell::from(""),
            Cell::from(ubp),
            Cell::from(ubs),
            Cell::from(uap),
            Cell::from(uas),
            Cell::from(Span::styled("│", Style::default().fg(Color::DarkGray))),
            Cell::from(""),
            Cell::from(dbp),
            Cell::from(dbs),
            Cell::from(dap),
            Cell::from(das),
        ]));
    }

    rows.push(Row::new(vec![
        Cell::from(""),
        Cell::from(Span::styled(
            format!("Mid {:.4}", s.up.mid),
            Style::default().fg(Color::Green),
        )),
        Cell::from(""),
        Cell::from(format!("Spr {:.4}", s.up.spread)),
        Cell::from(""),
        Cell::from(Span::styled("│", Style::default().fg(Color::DarkGray))),
        Cell::from(""),
        Cell::from(Span::styled(
            format!("Mid {:.4}", s.down.mid),
            Style::default().fg(Color::Red),
        )),
        Cell::from(""),
        Cell::from(format!("Spr {:.4}", s.down.spread)),
        Cell::from(""),
    ]).style(Style::default().fg(Color::Gray)));

    let widths = [
        Constraint::Length(2),
        Constraint::Length(8),
        Constraint::Length(8),
        Constraint::Length(8),
        Constraint::Length(8),
        Constraint::Length(1),
        Constraint::Length(2),
        Constraint::Length(8),
        Constraint::Length(8),
        Constraint::Length(8),
        Constraint::Length(8),
    ];

    let t = Table::new(rows, widths)
        .block(block("ORDER BOOK (MARKET DEPTH)"))
        .column_spacing(1);
    f.render_widget(t, area);
}

fn render_recent_events(area: Rect, f: &mut Frame<'_>, s: &StatusSnapshot) {
    let items: Vec<ListItem> = if s.recent_events.is_empty() {
        vec![ListItem::new(Line::from("(no events)"))]
    } else {
        s.recent_events
            .iter()
            .rev()
            .take(12)
            .rev()
            .map(|x| ListItem::new(Line::from(x.clone())))
            .collect()
    };
    f.render_widget(List::new(items).block(block("RECENT EVENTS")), area);
}

fn render_metrics_and_graphs(area: Rect, f: &mut Frame<'_>, s: &StatusSnapshot, h: &UiHistory) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(7), Constraint::Min(0)])
        .split(area);

    // Metrics.
    let ev = s.fair_edge;
    let ev_line = match ev {
        Some(v) if v.is_finite() => Line::from(vec![
            Span::styled("CURRENT EV / $: ", Style::default().fg(Color::White)),
            Span::styled(format!("{v:+.4}"), Style::default().fg(if v >= 0.0 { Color::Green } else { Color::Red })),
        ]),
        _ => Line::from("CURRENT EV / $: —"),
    };
    let metrics = Paragraph::new(vec![
        Line::from(""),
        ev_line,
        Line::from("WIN RATE (Sess)  : —"),
        Line::from("AVG EDGE CAPTURE : —"),
        Line::from(""),
    ])
    .block(block("STRATEGY METRICS & LIVE GRAPHS"))
    .wrap(Wrap { trim: true });
    f.render_widget(metrics, chunks[0]);

    // Graphs: split into two panels.
    let graphs = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(chunks[1]);

    let pnl_title = match (h.pnl.min, h.pnl.max) {
        (Some(mi), Some(ma)) => format!("PnL CURVE (Session)  [{mi:.2}..{ma:.2}]"),
        _ => "PnL CURVE (Session)".to_string(),
    };
    let drift_title = match (h.drift_bps.min, h.drift_bps.max) {
        (Some(mi), Some(ma)) => format!("DRIFT VELOCITY (bps)  [{mi:+.2}..{ma:+.2}]"),
        _ => "DRIFT VELOCITY (bps)".to_string(),
    };

    let pnl = Sparkline::default()
        .block(block(&pnl_title))
        .data(&h.pnl.values)
        .style(Style::default().fg(Color::Green))
        .max(h.pnl.values.iter().copied().max().unwrap_or(1));
    f.render_widget(pnl, graphs[0]);

    let drift = Sparkline::default()
        .block(block(&drift_title))
        .data(&h.drift_bps.values)
        .style(Style::default().fg(Color::Cyan))
        .max(h.drift_bps.values.iter().copied().max().unwrap_or(1));
    f.render_widget(drift, graphs[1]);
}

pub fn ui(f: &mut Frame<'_>, s: &StatusSnapshot, h: &UiHistory) {
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(2),
            Constraint::Length(7),
            Constraint::Length(5),
            Constraint::Min(0),
        ])
        .split(f.area());

    render_header(root[0], f, s);

    // Top row: 30/70.
    let top = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(30), Constraint::Percentage(70)])
        .split(root[1]);
    render_account_risk(top[0], f, s);
    render_market_overview(top[1], f, s);

    render_algo_gates(root[2], f, s);

    // Bottom: 60/40 split.
    let bottom = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
        .split(root[3]);

    let left = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
        .split(bottom[0]);
    render_order_book(left[0], f, s);
    render_recent_events(left[1], f, s);

    render_metrics_and_graphs(bottom[1], f, s, h);
}
