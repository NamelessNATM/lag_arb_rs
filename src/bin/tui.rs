use std::collections::VecDeque;
use std::io::{self, IsTerminal, Stdout};
use std::time::Duration;

use anyhow::Result;

use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use lag_arb_rs::StatusSnapshot;
use ratatui::backend::CrosstermBackend;
use ratatui::Terminal;
use tokio::sync::{mpsc, watch};

use lag_arb_rs::tui::{HistorySeries, UiHistory};

const UDP_BIND_ADDR: &str = "127.0.0.1:42069";
const FPS: u64 = 15;
const HISTORY_CAP: usize = 600;

struct TuiTerminal {
    terminal: Terminal<CrosstermBackend<Stdout>>,
}

impl TuiTerminal {
    fn init() -> Result<Self> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        execute!(stdout, EnterAlternateScreen)?;
        let backend = CrosstermBackend::new(stdout);
        let terminal = Terminal::new(backend)?;
        Ok(Self { terminal })
    }
}

impl Drop for TuiTerminal {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(self.terminal.backend_mut(), LeaveAlternateScreen);
        let _ = self.terminal.show_cursor();
    }
}

fn spawn_udp_receiver_task(tx: watch::Sender<StatusSnapshot>) {
    tokio::spawn(async move {
        let sock = match tokio::net::UdpSocket::bind(UDP_BIND_ADDR).await {
            Ok(s) => s,
            Err(_) => return,
        };
        let mut buf = [0u8; 65536];
        loop {
            let Ok((n, _peer)) = sock.recv_from(&mut buf).await else {
                continue;
            };
            let Ok(snapshot) = bincode::deserialize::<StatusSnapshot>(&buf[..n]) else {
                continue;
            };
            let _ = tx.send(snapshot);
        }
    });
}

fn spawn_input_task(tx: mpsc::UnboundedSender<UserInput>) {
    tokio::task::spawn_blocking(move || loop {
        if event::poll(Duration::from_millis(50)).unwrap_or(false) {
            if let Ok(ev) = event::read() {
                let _ = tx.send(UserInput::CrosstermEvent(ev));
            }
        }
    });
}

enum UserInput {
    CrosstermEvent(Event),
}

fn should_exit_from_event(ev: &Event) -> bool {
    match ev {
        Event::Key(k) if k.kind == KeyEventKind::Press => match k.code {
            KeyCode::Char('q') | KeyCode::Esc => true,
            KeyCode::Char('c') if k.modifiers.contains(KeyModifiers::CONTROL) => true,
            _ => false,
        },
        _ => false,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    if !(io::stdin().is_terminal() && io::stdout().is_terminal()) {
        anyhow::bail!(
            "TUI requires an interactive TTY (stdin/stdout).\n\
If you started this from a detached `tmux` session (e.g. `tmux new-session -d ...`), the TUI cannot render.\n\
Run it in an attached terminal/pane, e.g. `tmux attach -t <name>` then run `./target/release/tui`."
        );
    }

    let (snap_tx, snap_rx) = watch::channel(StatusSnapshot::default());
    spawn_udp_receiver_task(snap_tx);

    let (input_tx, mut input_rx) = mpsc::unbounded_channel::<UserInput>();
    spawn_input_task(input_tx);

    let mut tui = TuiTerminal::init()?;

    let mut pnl_hist: VecDeque<f64> = VecDeque::with_capacity(HISTORY_CAP);
    let mut drift_hist: VecDeque<f64> = VecDeque::with_capacity(HISTORY_CAP);

    let mut tick = tokio::time::interval(Duration::from_millis(1000 / FPS));
    loop {
        tokio::select! {
            _ = tick.tick() => {
                let snapshot = snap_rx.borrow().clone();

                // Update local history at render cadence.
                if let Some(p) = snapshot.pnl_session_pusd.filter(|v| v.is_finite()) {
                    if pnl_hist.len() == HISTORY_CAP { pnl_hist.pop_front(); }
                    pnl_hist.push_back(p);
                }
                if let Some(d) = snapshot.drift_bps_raw.filter(|v| v.is_finite()) {
                    if drift_hist.len() == HISTORY_CAP { drift_hist.pop_front(); }
                    drift_hist.push_back(d);
                }

                let pnl_line: Vec<(f64, f64)> = pnl_hist
                    .iter()
                    .enumerate()
                    .map(|(i, &v)| (i as f64, v))
                    .collect();
                let drift_line: Vec<(f64, f64)> = drift_hist
                    .iter()
                    .enumerate()
                    .map(|(i, &v)| (i as f64, v))
                    .collect();

                let history = UiHistory {
                    pnl: HistorySeries::from_f64(&pnl_hist),
                    drift_bps: HistorySeries::from_f64(&drift_hist),
                    pnl_line,
                    drift_line,
                };

                tui.terminal.draw(|f| {
                    lag_arb_rs::tui::ui(f, &snapshot, &history);
                })?;
            }
            Some(msg) = input_rx.recv() => {
                match msg {
                    UserInput::CrosstermEvent(ev) => {
                        if should_exit_from_event(&ev) {
                            break;
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

