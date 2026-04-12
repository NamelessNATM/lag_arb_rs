//! Paper crash-arb: late-window Binance drop vs Polymarket YES (up token) panic pricing on 5m markets.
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
use crate::polymarket::{
    round_to_tick, ClobClient, MarketInfo, MarketManager, OrderbookSnapshot,
};
use crate::sizing;
use crate::tui::{RecentLogBuffer, SharedStatus, PositionView, SideBookView, StatusSnapshot};

const CSV_PATH: &str = "crash_trades.csv";
const SIGNAL_CSV_PATH: &str = "crash_signals.csv";
/// Same cap as lag-arb `execute_buy` for pathological sizes.
const MAX_SHARES_PER_TRADE: f64 = 30.0;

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
    reason: &str,
    yes_ask: f64,
    yes_liq: f64,
    shares_needed: f64,
    tr_ms: i64,
    drop: f64,
    ref_10s: f64,
    binance: f64,
) {
    let path = SIGNAL_CSV_PATH;
    let write_header = !std::path::Path::new(path).exists();
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        if write_header {
            let _ = writeln!(
                file,
                "timestamp,reason,yes_ask,yes_liq,shares_needed,time_remaining_ms,drop,ref_10s,binance"
            );
        }
        let _ = writeln!(
            file,
            "{},{},{:.8},{:.8},{:.8},{},{:.8},{:.8},{:.8}",
            timestamp, reason, yes_ask, yes_liq, shares_needed, tr_ms, drop, ref_10s, binance
        );
    }
}

#[derive(Debug, Clone)]
struct PendingTrade {
    market_slug: String,
    timestamp_ms: u128,
    time_remaining_ms: i64,
    binance_price_at_10s: f64,
    binance_price_at_entry: f64,
    binance_drop: f64,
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
    clob: ClobClient,
    status: SharedStatus,

    binance_rx: broadcast::Receiver<BinanceTick>,
    oracle_rx: broadcast::Receiver<f64>,
    book_rx: broadcast::Receiver<OrderbookSnapshot>,
    market_change_rx: broadcast::Receiver<(String, String)>,

    paper: bool,
    size_usdc: f64,

    last_binance_price: f64,
    last_oracle_price: f64,
    last_binance_tick: Option<String>,
    strike_price: Option<f64>,
    binance_price_at_10s: Option<f64>,
    prev_time_remaining_ms: Option<i64>,
    traded_this_market: bool,
    last_signal_eval_true: bool,

    last_yes_ask: f64,
    last_yes_ask_liquidity: f64,
    yes_book_ready: bool,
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
            last_binance_price: 0.0,
            last_oracle_price: 0.0,
            last_binance_tick: None,
            strike_price: None,
            binance_price_at_10s: None,
            prev_time_remaining_ms: None,
            traded_this_market: false,
            last_signal_eval_true: false,
            last_yes_ask: 1.0,
            last_yes_ask_liquidity: 0.0,
            yes_book_ready: false,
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
                "timestamp_ms,market_slug,time_remaining_ms,binance_price_at_10s,binance_price_at_entry,binance_drop,yes_ask,yes_ask_liquidity,shares_bought,cost_usdc,resolved,pnl_usdc"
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
        if self.yes_book_ready {
            snap.last_book_ts = Some(Instant::now());
        }

        let mut g = self.status.write().await;
        *g = snap;
    }

    /// Run until Ctrl+C; flushes any pending trade before return.
    pub async fn run(&mut self) -> Result<()> {
        self.sync_status().await;
        loop {
            tokio::select! {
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

    async fn on_pulse(&mut self) -> Result<()> {
        let Some(market) = self.market_manager.current_market().await else {
            return Ok(());
        };
        self.try_capture_strike_for_market(&market);
        let tr_ms = time_remaining_ms(&market);

        if let Some(prev) = self.prev_time_remaining_ms {
            if prev > 10_000 && tr_ms <= 10_000 && tr_ms > 0 && self.last_binance_price > 0.0 {
                if self.binance_price_at_10s.is_none() {
                    self.binance_price_at_10s = Some(self.last_binance_price);
                }
            }
        }
        self.prev_time_remaining_ms = Some(tr_ms);

        if self.traded_this_market || self.binance_price_at_10s.is_none() {
            self.sync_status().await;
            return Ok(());
        }
        let Some(ref_10s) = self.binance_price_at_10s else {
            self.sync_status().await;
            return Ok(());
        };
        if self.last_binance_price <= 0.0 {
            self.sync_status().await;
            return Ok(());
        }
        if !(2_000..=10_000).contains(&tr_ms) {
            self.sync_status().await;
            return Ok(());
        }
        if !self.yes_book_ready {
            self.sync_status().await;
            return Ok(());
        }

        let drop = ref_10s - self.last_binance_price;
        let book_ok = self.last_yes_ask < 0.50 && self.last_yes_ask_liquidity > 0.0;
        let drop_ok = drop >= 15.0;
        let signal = drop_ok && book_ok;

        if signal && !self.last_signal_eval_true {
            self.opportunities_seen += 1;
        }
        self.last_signal_eval_true = signal;

        if signal {
            self.execute_buy_yes(&market, tr_ms, ref_10s).await?;
        }
        self.sync_status().await;
        Ok(())
    }

    async fn execute_buy_yes(
        &mut self,
        market: &MarketInfo,
        tr_ms: i64,
        ref_10s: f64,
    ) -> Result<()> {
        let ts = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
        let entry = self.last_binance_price;
        let drop = ref_10s - entry;
        let yes_ask_raw = self.last_yes_ask;
        let yes_liq = self.last_yes_ask_liquidity;

        if !self.paper {
            write_crash_signal_csv(
                &ts,
                "live_not_impl",
                yes_ask_raw,
                yes_liq,
                0.0,
                tr_ms,
                drop,
                ref_10s,
                entry,
            );
            self.push_event(
                "live mode: CLOB place_order not implemented in Rust stub; skipped.".to_string(),
            );
            return Ok(());
        }

        let token_id = match market.up_token() {
            Some(t) => t,
            None => {
                write_crash_signal_csv(
                    &ts,
                    "missing_token",
                    yes_ask_raw,
                    yes_liq,
                    0.0,
                    tr_ms,
                    drop,
                    ref_10s,
                    entry,
                );
                self.push_event("Skipped: missing YES token id.".to_string());
                return Ok(());
            }
        };

        let book_meta = self.clob.get_order_book(token_id).await.map_err(|e| {
            anyhow::anyhow!("CLOB get_order_book: {}", e)
        })?;
        let fill_price = round_to_tick(yes_ask_raw, &book_meta);
        if fill_price <= 0.0 || fill_price >= 1.0 {
            write_crash_signal_csv(
                &ts,
                "bad_fill_price",
                yes_ask_raw,
                yes_liq,
                0.0,
                tr_ms,
                drop,
                ref_10s,
                entry,
            );
            self.push_event(format!(
                "Skipped: tick-rounded fill price {:.4} out of range.",
                fill_price
            ));
            return Ok(());
        }

        let (shares, _fee_shares) = sizing::usdc_to_shares(self.size_usdc, fill_price);
        if shares <= 0.0 {
            write_crash_signal_csv(
                &ts,
                "zero_shares",
                fill_price,
                yes_liq,
                0.0,
                tr_ms,
                drop,
                ref_10s,
                entry,
            );
            return Ok(());
        }

        if shares > MAX_SHARES_PER_TRADE || fill_price < 0.05 {
            write_crash_signal_csv(
                &ts,
                "share_cap",
                fill_price,
                yes_liq,
                shares,
                tr_ms,
                drop,
                ref_10s,
                entry,
            );
            self.push_event(format!(
                "Skipped: share cap / abnormal price (shares={:.4}, price={:.4}).",
                shares, fill_price
            ));
            return Ok(());
        }

        if yes_liq > 0.0 && yes_liq < shares {
            write_crash_signal_csv(
                &ts,
                "liquidity",
                fill_price,
                yes_liq,
                shares,
                tr_ms,
                drop,
                ref_10s,
                entry,
            );
            self.push_event(format!(
                "Skipped: insufficient ask liquidity — need {:.4} shares, {:.4} available.",
                shares, yes_liq
            ));
            return Ok(());
        }

        write_crash_signal_csv(
            &ts,
            "traded",
            fill_price,
            yes_liq,
            shares,
            tr_ms,
            drop,
            ref_10s,
            entry,
        );

        let cost_usdc = self.size_usdc;
        self.pending = Some(PendingTrade {
            market_slug: market.slug.clone(),
            timestamp_ms: now_ms_u128(),
            time_remaining_ms: tr_ms,
            binance_price_at_10s: ref_10s,
            binance_price_at_entry: entry,
            binance_drop: drop,
            yes_ask: fill_price,
            yes_ask_liquidity: yes_liq,
            shares_bought: shares,
            cost_usdc,
            strike: self.strike_price,
        });
        self.traded_this_market = true;
        self.trades_taken += 1;
        self.push_event(format!(
            "Paper BUY YES @ {:.4} ({:.4} net shares, {:.4} USDC) | drop {:.2}",
            fill_price, shares, cost_usdc, drop
        ));
        Ok(())
    }

    fn reset_for_new_market(&mut self) {
        self.binance_price_at_10s = None;
        self.prev_time_remaining_ms = None;
        self.strike_price = None;
        self.traded_this_market = false;
        self.last_signal_eval_true = false;
        self.last_yes_ask = 1.0;
        self.last_yes_ask_liquidity = 0.0;
        self.yes_book_ready = false;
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
        let pending = match self.pending.take() {
            Some(p) if p.market_slug == slug => p,
            Some(p) => {
                self.pending = Some(p);
                return Ok(());
            }
            None => return Ok(()),
        };

        let Some(file) = self.csv_file.as_mut() else {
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
            writeln!(
                file,
                "{},{},{},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{:.8},{},{}",
                pending.timestamp_ms,
                pending.market_slug,
                pending.time_remaining_ms,
                pending.binance_price_at_10s,
                pending.binance_price_at_entry,
                pending.binance_drop,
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
                "crash_arb: dropped pending row for {} (final_binance={}, strike={:?})",
                pending.market_slug, final_binance, pending.strike
            );
        }
        Ok(())
    }
}
