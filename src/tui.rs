//! Ratatui-based dashboard for watching the bot over UDP.

use std::collections::VecDeque;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::status::StatusSnapshot;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::prelude::{Alignment, Color, Frame, Line, Span, Style};
use ratatui::symbols;
use ratatui::widgets::{
    Axis, Block, Borders, Cell, Chart, Dataset, GraphType, List, ListItem, Paragraph, Row, Table,
    Wrap,
};

#[derive(Debug, Clone)]
pub struct HistorySeries {
    pub min: Option<f64>,
    pub max: Option<f64>,
}

impl HistorySeries {
    pub fn from_f64(series: &VecDeque<f64>) -> Self {
        if series.is_empty() {
            return Self { min: None, max: None };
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
            return Self { min: None, max: None };
        }
        Self {
            min: Some(min),
            max: Some(max),
        }
    }
}

#[derive(Debug, Clone)]
pub struct UiHistory {
    pub pnl: HistorySeries,
    pub drift_bps: HistorySeries,
    /// Points `(sample_index, pnl_session_pusd)` for the line chart.
    pub pnl_line: Vec<(f64, f64)>,
    /// Points `(sample_index, drift_bps_raw)` for the line chart.
    pub drift_line: Vec<(f64, f64)>,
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

fn chart_y_bounds(points: &[(f64, f64)]) -> [f64; 2] {
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    for (_, y) in points {
        if y.is_finite() {
            min = min.min(*y);
            max = max.max(*y);
        }
    }
    if !min.is_finite() {
        return [0.0, 1.0];
    }
    if (max - min).abs() < 1e-12 {
        let m = min;
        return [m - 1.0, m + 1.0];
    }
    let pad = (max - min) * 0.06;
    [min - pad, max + pad]
}

fn line_chart_title(base: &str, lo: Option<f64>, hi: Option<f64>) -> String {
    match (lo, hi) {
        (Some(a), Some(b)) if a.is_finite() && b.is_finite() => format!("{base} [{a:.2}..{b:.2}]"),
        _ => base.to_string(),
    }
}

fn line_chart_title_drift(base: &str, lo: Option<f64>, hi: Option<f64>) -> String {
    match (lo, hi) {
        (Some(a), Some(b)) if a.is_finite() && b.is_finite() => {
            format!("{base} [{a:+.1}..{b:+.1}]")
        }
        _ => base.to_string(),
    }
}

/// Cartesian line chart (`GraphType::Line`). Uses dot markers + line segments (readable without braille fonts).
fn render_line_chart(
    area: Rect,
    f: &mut Frame<'_>,
    title: String,
    points: &[(f64, f64)],
    line_color: Color,
    y_labels_signed: bool,
) {
    if area.height < 4 || area.width < 8 {
        f.render_widget(
            Paragraph::new("(enlarge terminal for charts)").block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(title),
            ),
            area,
        );
        return;
    }

    if points.is_empty() {
        f.render_widget(
            Paragraph::new("(no samples yet)").block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(title),
            ),
            area,
        );
        return;
    }

    let y_bounds = chart_y_bounds(points);
    let y0 = y_bounds[0];
    let y1 = y_bounds[1];
    let ymid = (y0 + y1) / 2.0;
    let xmax = (points.len().saturating_sub(1).max(1)) as f64;
    let xmid = xmax / 2.0;

    let y_axis = if y_labels_signed {
        Axis::default()
            .style(Style::default().fg(Color::DarkGray))
            .bounds(y_bounds)
            .labels([
                Line::from(format!("{y0:+.1}")),
                Line::from(format!("{ymid:+.1}")),
                Line::from(format!("{y1:+.1}")),
            ])
    } else {
        Axis::default()
            .style(Style::default().fg(Color::DarkGray))
            .bounds(y_bounds)
            .labels([
                Line::from(format!("{y0:.2}")),
                Line::from(format!("{ymid:.2}")),
                Line::from(format!("{y1:.2}")),
            ])
    };

    let dataset = Dataset::default()
        .marker(symbols::Marker::Dot)
        .style(Style::default().fg(line_color))
        .graph_type(GraphType::Line)
        .data(points);

    let chart = Chart::new(vec![dataset])
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(Line::from(title)),
        )
        .x_axis(
            Axis::default()
                .style(Style::default().fg(Color::DarkGray))
                .bounds([0.0, xmax])
                .labels([
                    Line::from("0"),
                    Line::from(format!("{xmid:.0}")),
                    Line::from(format!("{xmax:.0}")),
                ]),
        )
        .y_axis(y_axis);

    f.render_widget(chart, area);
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
        Paragraph::new(vec![line]).alignment(Alignment::Left),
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

    f.render_widget(Paragraph::new(lines).block(block("ACCOUNT & RISK")), area);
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

    let mut feed_spans: Vec<Span> = vec![Span::raw("Feeds  : ")];
    feed_spans.push(Span::raw("trade_ws"));
    match trade_age_s {
        None => {
            feed_spans.extend([
                Span::raw(" ["),
                Span::styled("X", Style::default().fg(Color::Red)),
                Span::raw(" —]"),
            ]);
        }
        Some(a) if a < 2.0 => {
            feed_spans.push(Span::raw(" ["));
            feed_spans.push(Span::styled(
                format!("^ {a:.1}s"),
                Style::default().fg(Color::Green),
            ));
            feed_spans.push(Span::raw("]"));
        }
        Some(a) => {
            feed_spans.push(Span::raw(" ["));
            feed_spans.push(Span::styled(
                format!("X {a:.1}s"),
                Style::default().fg(Color::Red),
            ));
            feed_spans.push(Span::raw("]"));
        }
    }
    feed_spans.push(Span::raw(" | kline_5m"));
    match kline_age_s {
        None => {
            feed_spans.extend([
                Span::raw(" ["),
                Span::styled("X", Style::default().fg(Color::Red)),
                Span::raw(" —]"),
            ]);
        }
        Some(a) if a < 2.0 => {
            feed_spans.push(Span::raw(" ["));
            feed_spans.push(Span::styled(
                format!("^ {a:.1}s"),
                Style::default().fg(Color::Green),
            ));
            feed_spans.push(Span::raw("]"));
        }
        Some(a) => {
            feed_spans.push(Span::raw(" ["));
            feed_spans.push(Span::styled(
                format!("X {a:.1}s"),
                Style::default().fg(Color::Red),
            ));
            feed_spans.push(Span::raw("]"));
        }
    }

    let lines = vec![
        Line::from("Market : —"),
        Line::from(format!("Slug   : {slug}")),
        Line::from(format!("Binance: Open {open} | Last {last}")),
        Line::from(format!("Bucket : Closes in {bucket}")),
        Line::from(feed_spans),
    ];

    f.render_widget(
        Paragraph::new(lines).block(block("MARKET & EXCHANGE OVERVIEW")),
        area,
    );
}

fn render_algo_gates(area: Rect, f: &mut Frame<'_>, s: &StatusSnapshot) {
    let ofi = s
        .ofi_norm
        .map(|v| format!("{v:+.2}"))
        .unwrap_or_else(|| "—".to_string());
    let vpin = s.vpin.unwrap_or(f64::NAN);
    let vpin_pctile = s.vpin_pctile.unwrap_or(f64::NAN);
    let vpin_str = if vpin.is_nan() && vpin_pctile.is_nan() {
        "—".to_string()
    } else {
        format!("{vpin:.3} ({vpin_pctile:.0}p)")
    };
    let hawkes_n_str = s
        .hawkes_n
        .map(|v| format!("{v:.3}"))
        .unwrap_or_else(|| "—".to_string());
    let kappa_str = match (s.kappa, s.kappa_delta) {
        (Some(k), Some(dk)) => format!("{k:.1} ({dk:+.1})"),
        (Some(k), None) => format!("{k:.1}"),
        _ => "—".to_string(),
    };
    let tau = s.time_left_s.map(|t| format!("{t}s")).unwrap_or_else(|| "—".to_string());
    let markov_str = match (s.markov_p_up, s.markov_p_down) {
        (Some(u), Some(d)) => format!("{u:.2}/{d:.2}"),
        _ => "—/—".to_string(),
    };
    let var_str = match (s.var_p_up, s.var_p_down) {
        (Some(u), Some(d)) => format!("{u:.2}/{d:.2}"),
        _ => "—/—".to_string(),
    };
    let si_str = s
        .si_active_count
        .map(|n| n.to_string())
        .unwrap_or_else(|| "—".to_string());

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
            "Signal: OFI {ofi} | VPIN {vpin_str} | Hawkes n={hawkes_n_str} | κ={kappa_str} | Tau {tau} | Markov {markov_str} | VAR {var_str} SI:{si_str}"
        )),
        Line::from(vec![
            Span::raw("Gates : OFI["),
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
        let max_chars = (area.width as usize).saturating_sub(4); // 2 borders + 2 padding
        s.recent_events
            .iter()
            .rev()
            .take(12)
            .rev()
            .map(|x| {
                let display = if x.len() > max_chars {
                    format!("{}…", &x[..max_chars.saturating_sub(1)])
                } else {
                    x.clone()
                };
                ListItem::new(Line::from(display))
            })
            .collect()
    };
    f.render_widget(List::new(items).block(block("RECENT EVENTS")), area);
}

fn render_metrics_and_graphs(area: Rect, f: &mut Frame<'_>, s: &StatusSnapshot, h: &UiHistory) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(8), Constraint::Min(6)])
        .split(area);

    let edge_line = match s.fair_edge {
        Some(v) if v.is_finite() => Line::from(vec![
            Span::styled("Edge (fair-ask): ", Style::default().fg(Color::White)),
            Span::styled(
                format!("{v:+.4}"),
                Style::default().fg(if v >= 0.0 { Color::Green } else { Color::Red }),
            ),
        ]),
        _ => Line::from("Edge (fair-ask): —"),
    };

    let ev_premium_line = match (s.ev_per_usd_staked, s.realized_ev_per_usd_session) {
        (Some(v), _) if v.is_finite() => Line::from(vec![
            Span::styled("EV / $ premium: ", Style::default().fg(Color::White)),
            Span::styled(
                format!("{:+.1}%", v * 100.0),
                Style::default().fg(if v >= 0.0 { Color::Green } else { Color::Red }),
            ),
            Span::styled("  (=edge/ask)", Style::default().fg(Color::DarkGray)),
        ]),
        (None, Some(v)) if v.is_finite() => Line::from(vec![
            Span::styled("EV / $ premium: ", Style::default().fg(Color::White)),
            Span::styled(
                format!("{:+.1}%", v * 100.0),
                Style::default().fg(if v >= 0.0 { Color::Green } else { Color::Red }),
            ),
            Span::styled(
                "  (realized / settled stake)",
                Style::default().fg(Color::DarkGray),
            ),
        ]),
        _ => Line::from("EV / $ premium: —"),
    };

    let won = s.lots_won_session;
    let lost = s.lots_lost_session;
    let wr_line = if won + lost > 0 {
        let pct = 100.0 * f64::from(won) / f64::from(won + lost);
        Line::from(format!(
            "Win rate (lots) : {pct:.1}%  ({won}W / {lost}L resolved)"
        ))
    } else {
        Line::from("Win rate (lots) : —  (no resolutions yet)")
    };

    let avg_fill_line = match s.avg_edge_at_fills {
        Some(v) if v.is_finite() => Line::from(vec![
            Span::styled("Avg edge (fills): ", Style::default().fg(Color::White)),
            Span::styled(
                format!("{v:+.4}"),
                Style::default().fg(if v >= 0.0 { Color::Green } else { Color::Red }),
            ),
            Span::styled(
                format!("  (n={})", s.edge_capture_fill_count),
                Style::default().fg(Color::DarkGray),
            ),
        ]),
        _ => Line::from("Avg edge (fills): —  (no fills yet)"),
    };

    let metrics = Paragraph::new(vec![
        Line::from(""),
        edge_line,
        ev_premium_line,
        wr_line,
        avg_fill_line,
    ])
    .block(block("STRATEGY METRICS"))
    .wrap(Wrap { trim: true });
    f.render_widget(metrics, chunks[0]);

    let pnl_title = line_chart_title("PnL (session)", h.pnl.min, h.pnl.max);
    let drift_title = line_chart_title_drift("Drift (bps)", h.drift_bps.min, h.drift_bps.max);

    let graphs = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(chunks[1]);

    render_line_chart(
        graphs[0],
        f,
        pnl_title,
        &h.pnl_line,
        Color::Green,
        false,
    );
    render_line_chart(
        graphs[1],
        f,
        drift_title,
        &h.drift_line,
        Color::Cyan,
        true,
    );
}

pub fn ui(f: &mut Frame<'_>, s: &StatusSnapshot, h: &UiHistory) {
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(7),
            Constraint::Length(6),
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
