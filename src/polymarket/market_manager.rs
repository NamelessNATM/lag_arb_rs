use std::collections::{HashMap, HashSet};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use tokio::sync::broadcast;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;

use super::{GammaClient, GammaMarket, MarketWebSocket, OrderbookSnapshot};

/// Polymarket intraday market cadence (Gamma slug family).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketDuration {
    FiveMin,
    FifteenMin,
}

impl MarketDuration {
    fn log_label(self) -> &'static str {
        match self {
            Self::FiveMin => "5-minute",
            Self::FifteenMin => "15-minute",
        }
    }

    async fn fetch_current_gamma_market(
        self,
        gamma: &GammaClient,
        coin: &str,
    ) -> Result<Option<GammaMarket>> {
        match self {
            Self::FiveMin => gamma.get_current_5m_market(coin).await,
            Self::FifteenMin => gamma.get_current_15m_market(coin).await,
        }
    }
}

/// Unified market metadata used by the lag‑arb strategy.
///
/// Mirrors the Python `MarketInfo` dataclass in `lib/market_manager.py`.
#[derive(Debug, Clone)]
pub struct MarketInfo {
    pub slug: String,
    pub question: String,
    /// ISO 8601 end timestamp as returned by Gamma (e.g. `"2025-01-01T00:15:00.000Z"`).
    pub end_date: String,
    /// Gamma `conditionId` for CLOB user-channel subscriptions (hex string), if present.
    pub condition_id: Option<String>,
    /// Outcome label → token ID mapping (e.g. `"up"` / `"down"`).
    pub token_ids: HashMap<String, String>,
    /// Outcome label → price (0–1) if provided by Gamma.
    pub prices: HashMap<String, f64>,
    pub accepting_orders: bool,
}

impl MarketInfo {
    /// Build `MarketInfo` from a raw Gamma market JSON object.
    pub fn from_gamma(market: &GammaMarket, token_ids: HashMap<String, String>) -> Result<Self> {
        let slug = market
            .get("slug")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if slug.is_empty() {
            return Err(anyhow!("Gamma market missing slug"));
        }

        let question = market
            .get("question")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();

        // Gamma uses `endDate` in camelCase.
        let end_date = market
            .get("endDate")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();

        let accepting_orders = market
            .get("acceptingOrders")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let condition_id = market
            .get("conditionId")
            .and_then(|v| v.as_str().map(|s| s.to_string()));

        let prices = Self::parse_prices(market);

        Ok(Self {
            slug,
            question,
            end_date,
            condition_id,
            token_ids,
            prices,
            accepting_orders,
        })
    }

    fn parse_prices(market: &GammaMarket) -> HashMap<String, f64> {
        let mut out = HashMap::new();
        if let Some(obj) = market.get("prices").and_then(Value::as_object) {
            for (k, v) in obj {
                let price_opt = v
                    .as_f64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()));
                if let Some(price) = price_opt {
                    out.insert(k.to_lowercase(), price);
                }
            }
        }
        out
    }

    /// CLOB token for the UP / YES outcome (`clobTokenIds` aligned with Gamma `outcomes`).
    pub fn up_token(&self) -> Option<&str> {
        self.token_ids
            .get("up")
            .or_else(|| self.token_ids.get("yes"))
            .map(String::as_str)
    }

    /// CLOB token for the DOWN / NO outcome.
    pub fn down_token(&self) -> Option<&str> {
        self.token_ids
            .get("down")
            .or_else(|| self.token_ids.get("no"))
            .map(String::as_str)
    }

    /// Stable subscription list: UP then DOWN (or Yes/No), then any remaining token IDs.
    pub fn all_clob_token_ids(&self) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(t) = self.up_token() {
            out.push(t.to_string());
        }
        if let Some(t) = self.down_token() {
            let s = t.to_string();
            if !out.iter().any(|x| x == &s) {
                out.push(s);
            }
        }
        for v in self.token_ids.values() {
            if !out.contains(v) {
                out.push(v.clone());
            }
        }
        out
    }

    /// Extract timestamp suffix from slug if present.
    ///
    /// E.g. `eth-updown-15m-1766671200` → `Some(1766671200)`.
    pub fn slug_timestamp(&self) -> Option<i64> {
        let ts_part = self.slug.split('-').last()?;
        ts_part.parse::<i64>().ok()
    }

    /// Parse `end_date` into epoch seconds if available.
    pub fn end_timestamp(&self) -> Option<i64> {
        if self.end_date.is_empty() {
            return None;
        }
        let normalized = self.end_date.replace('Z', "+00:00");
        DateTime::parse_from_rfc3339(&normalized)
            .map(|dt| dt.timestamp())
            .ok()
    }

    /// Get countdown until market ends as `(minutes, seconds)`.
    ///
    /// Returns `(-1, -1)` if `end_date` is missing or cannot be parsed.
    pub fn get_countdown(&self) -> (i64, i64) {
        let end_ts = match self.end_timestamp() {
            Some(ts) => ts,
            None => return (-1, -1),
        };

        let now = Utc::now().timestamp();
        let remaining = end_ts - now;
        if remaining <= 0 {
            return (0, 0);
        }

        let mins = remaining / 60;
        let secs = remaining % 60;
        (mins, secs)
    }

    /// True if the market is ending within `threshold_seconds`.
    pub fn is_ending_soon(&self, threshold_seconds: i64) -> bool {
        let (mins, secs) = self.get_countdown();
        if mins < 0 {
            return false;
        }
        let total = mins * 60 + secs;
        total <= threshold_seconds
    }

    /// True if the market has ended (non‑positive remaining time).
    pub fn has_ended(&self) -> bool {
        let (mins, secs) = self.get_countdown();
        mins == 0 && secs == 0
    }
}

fn market_sort_key(market: &MarketInfo) -> Option<i64> {
    market.slug_timestamp().or_else(|| market.end_timestamp())
}

fn should_switch_market(old_market: Option<&MarketInfo>, new_market: &MarketInfo) -> bool {
    let old_market = match old_market {
        Some(m) => m,
        None => return true,
    };

    let old_tokens: HashSet<String> = old_market.token_ids.values().cloned().collect();
    let new_tokens: HashSet<String> = new_market.token_ids.values().cloned().collect();

    if new_tokens == old_tokens {
        return false;
    }

    let old_key = market_sort_key(old_market);
    let new_key = market_sort_key(new_market);

    if let (Some(o), Some(n)) = (old_key, new_key) {
        if n <= o {
            return false;
        }
    }

    true
}

/// High‑level manager for market discovery and WebSocket lifecycle.
///
/// Responsibilities:
/// - Poll Gamma every `market_check_interval` for the active market matching `market_duration`
/// - Maintain `current_market` (shared via `Arc`)
/// - Own a `MarketWebSocket` that streams order books for the current market
/// - On market change, fully reconnect WS and broadcast `(old_slug, new_slug)`
pub struct MarketManager {
    coin: String,
    gamma: GammaClient,
    market_duration: MarketDuration,
    market_check_interval: Duration,
    auto_switch_market: bool,
    /// When true and cadence is [`MarketDuration::FiveMin`], prefer the next 5m window (`GammaClient::get_upcoming_5m_market`).
    prefer_upcoming_5m: bool,

    running: Arc<AtomicBool>,
    current_market: Arc<tokio::sync::RwLock<Option<MarketInfo>>>,

    /// Broadcast channel for orderbook snapshots (proxied from the WS client).
    pub book_tx: broadcast::Sender<Arc<OrderbookSnapshot>>,
    /// Broadcast channel for market changes `(old_slug, new_slug)`.
    pub market_change_tx: broadcast::Sender<(String, String)>,

    /// Latest books keyed by asset id (shared with [`MarketWebSocket`]); read via [`Self::current_orderbook`] using [`RwLock::try_read`] only.
    orderbooks: Arc<RwLock<HashMap<String, Arc<OrderbookSnapshot>>>>,

    poller_handle: Option<JoinHandle<()>>,
}

impl MarketManager {
    /// Create a new `MarketManager`.
    ///
    /// `market_check_interval_secs` controls how often Gamma is polled for the
    /// current market (default in Python is 30s).
    pub fn new(
        coin: String,
        gamma: GammaClient,
        market_duration: MarketDuration,
        market_check_interval_secs: u64,
        auto_switch_market: bool,
        prefer_upcoming_5m: bool,
    ) -> Self {
        let (book_tx, _book_rx) = broadcast::channel(256);
        let (market_change_tx, _mc_rx) = broadcast::channel(16);
        let orderbooks = Arc::new(RwLock::new(HashMap::new()));

        Self {
            coin: coin.to_uppercase(),
            gamma,
            market_duration,
            market_check_interval: Duration::from_secs(market_check_interval_secs),
            auto_switch_market,
            prefer_upcoming_5m,
            running: Arc::new(AtomicBool::new(false)),
            current_market: Arc::new(tokio::sync::RwLock::new(None)),
            book_tx,
            market_change_tx,
            orderbooks,
            poller_handle: None,
        }
    }

    /// Latest merged order book for `asset_id`, if available.
    ///
    /// Uses [`RwLock::try_read`] only: **never** waits on the WS writer task. If the lock is
    /// contended (reconnect / burst traffic), returns `None` and callers must fall back to
    /// top-of-book execution ([`crate::feeds::polymarket_book::BestAskSnapshot`]).
    pub fn current_orderbook(&self, asset_id: &str) -> Option<Arc<OrderbookSnapshot>> {
        let guard = self.orderbooks.try_read().ok()?;
        guard.get(asset_id).cloned()
    }

    /// Same as [`Self::new`] with [`MarketDuration::FiveMin`].
    pub fn new_5m(
        coin: String,
        gamma: GammaClient,
        market_check_interval_secs: u64,
        auto_switch_market: bool,
        prefer_upcoming_5m: bool,
    ) -> Self {
        Self::new(
            coin,
            gamma,
            MarketDuration::FiveMin,
            market_check_interval_secs,
            auto_switch_market,
            prefer_upcoming_5m,
        )
    }

    /// Clone of the Gamma HTTP client used for discovery (Gamma confirmation polls).
    pub fn gamma_client(&self) -> GammaClient {
        self.gamma.clone()
    }

    /// Subscribe to orderbook snapshots.
    pub fn subscribe_books(&self) -> broadcast::Receiver<Arc<OrderbookSnapshot>> {
        self.book_tx.subscribe()
    }

    /// Subscribe to market change events `(old_slug, new_slug)`.
    pub fn subscribe_market_changes(&self) -> broadcast::Receiver<(String, String)> {
        self.market_change_tx.subscribe()
    }

    /// Get a clone of the current market, if any.
    pub async fn current_market(&self) -> Option<MarketInfo> {
        self.current_market.read().await.clone()
    }

    /// Start the manager: discover the initial market, start the WebSocket, and
    /// spawn the Gamma poller that handles automatic market switching.
    pub async fn start(&mut self) -> Result<()> {
        if self.running.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.running.store(true, Ordering::SeqCst);

        let running = self.running.clone();
        let gamma = self.gamma.clone();
        let coin = self.coin.clone();
        let market_duration = self.market_duration;
        let interval = self.market_check_interval;
        let current_market = self.current_market.clone();
        let book_tx = self.book_tx.clone();
        let market_change_tx = self.market_change_tx.clone();
        let auto_switch = self.auto_switch_market;
        let prefer_upcoming_5m = self.prefer_upcoming_5m;
        let orderbooks = self.orderbooks.clone();

        let handle = tokio::spawn(async move {
            let manager = PollerContext {
                running,
                gamma,
                coin,
                market_duration,
                interval,
                current_market,
                book_tx,
                market_change_tx,
                auto_switch,
                prefer_upcoming_5m,
                orderbooks,
            };
            manager.run().await;
        });

        self.poller_handle = Some(handle);
        Ok(())
    }

    /// Signal the background tasks to stop and wait for completion.
    pub async fn stop(&mut self) {
        self.running.store(false, Ordering::SeqCst);
        if let Some(handle) = self.poller_handle.take() {
            handle.abort();
        }
    }
}

struct PollerContext {
    running: Arc<AtomicBool>,
    gamma: GammaClient,
    coin: String,
    market_duration: MarketDuration,
    interval: Duration,
    current_market: Arc<tokio::sync::RwLock<Option<MarketInfo>>>,
    book_tx: broadcast::Sender<Arc<OrderbookSnapshot>>,
    market_change_tx: broadcast::Sender<(String, String)>,
    auto_switch: bool,
    prefer_upcoming_5m: bool,
    orderbooks: Arc<RwLock<HashMap<String, Arc<OrderbookSnapshot>>>>,
}

async fn discover_gamma_as_market_info(
    gamma: &GammaClient,
    coin: &str,
    market_duration: MarketDuration,
    prefer_upcoming_5m: bool,
) -> Result<Option<MarketInfo>> {
    let gamma_market_opt = match (market_duration, prefer_upcoming_5m) {
        (MarketDuration::FiveMin, true) => gamma.get_upcoming_5m_market(coin).await?,
        _ => market_duration.fetch_current_gamma_market(gamma, coin).await?,
    };

    let gamma_market = match gamma_market_opt {
        Some(m) => m,
        None => return Ok(None),
    };

    let token_ids = GammaClient::parse_token_ids(&gamma_market)?;
    if token_ids.is_empty() {
        return Err(anyhow!("Gamma market missing token IDs"));
    }

    let mi = MarketInfo::from_gamma(&gamma_market, token_ids)?;
    if !mi.accepting_orders {
        return Ok(None);
    }

    Ok(Some(mi))
}

impl PollerContext {
    async fn discover_market(&self) -> Result<Option<MarketInfo>> {
        discover_gamma_as_market_info(
            &self.gamma,
            &self.coin,
            self.market_duration,
            self.prefer_upcoming_5m,
        )
        .await
    }

    async fn run(&self) {
        // Initial discovery and WebSocket start.
        let mut current_market_opt = match self.discover_market().await {
            Ok(Some(m)) => {
                {
                    let mut guard = self.current_market.write().await;
                    *guard = Some(m.clone());
                }
                eprintln!(
                    "MarketManager[{}]: initial active {} market: slug={}, token_ids={:?}",
                    self.coin,
                    self.market_duration.log_label(),
                    m.slug,
                    m.token_ids
                );
                Some(m)
            }
            Ok(None) => {
                eprintln!(
                    "MarketManager[{}]: no active {} market found; will keep polling Gamma",
                    self.coin,
                    self.market_duration.log_label(),
                );
                None
            }
            Err(e) => {
                eprintln!(
                    "MarketManager[{}]: initial market discovery failed: {e}",
                    self.coin
                );
                None
            }
        };

        let mut ws_task: Option<JoinHandle<()>> = None;
        if let Some(ref m) = current_market_opt {
            let tokens = m.all_clob_token_ids();
            if !tokens.is_empty() {
                let ws = MarketWebSocket::new_with_books(None, self.book_tx.clone(), self.orderbooks.clone());
                eprintln!(
                    "MarketManager[{}]: starting WebSocket for initial market {} with tokens {:?} (up={:?} down={:?})",
                    self.coin,
                    m.slug,
                    tokens,
                    m.up_token(),
                    m.down_token()
                );
                ws_task = Some(tokio::spawn(async move {
                    ws.run(&tokens).await;
                }));
            }
        }

        while self.running.load(Ordering::SeqCst) {
            tokio::time::sleep(self.interval).await;
            if !self.running.load(Ordering::SeqCst) {
                break;
            }

            let old_market = current_market_opt.clone();
            let old_tokens: HashSet<String> = old_market
                .as_ref()
                .map(|m| m.token_ids.values().cloned().collect())
                .unwrap_or_default();
            let old_slug = old_market.as_ref().map(|m| m.slug.clone());

            let discovered = match self.discover_market().await {
                Ok(m) => m,
                Err(e) => {
                    eprintln!(
                        "MarketManager[{}]: market discovery error during poll loop: {e}",
                        self.coin
                    );
                    continue;
                }
            };

            let new_market = match discovered {
                Some(m) => m,
                None => continue,
            };

            let new_tokens: HashSet<String> = new_market.token_ids.values().cloned().collect();

            if new_tokens == old_tokens {
                // Same token set; just refresh metadata.
                {
                    let mut guard = self.current_market.write().await;
                    *guard = Some(new_market.clone());
                }
                current_market_opt = Some(new_market);
                continue;
            }

            if !self.auto_switch {
                // Auto switching disabled; only update metadata.
                {
                    let mut guard = self.current_market.write().await;
                    *guard = Some(new_market.clone());
                }
                current_market_opt = Some(new_market);
                continue;
            }

            if !should_switch_market(old_market.as_ref(), &new_market) {
                continue;
            }

            // Full reconnect: cancel old WS task and start a new one with the new token IDs.
            if let Some(handle) = ws_task.take() {
                handle.abort();
            }

            let tokens = new_market.all_clob_token_ids();
            if !tokens.is_empty() {
                let ws = MarketWebSocket::new_with_books(None, self.book_tx.clone(), self.orderbooks.clone());
                eprintln!(
                    "MarketManager[{}]: switching to new market {} with tokens {:?} (up={:?} down={:?})",
                    self.coin,
                    new_market.slug,
                    tokens,
                    new_market.up_token(),
                    new_market.down_token()
                );
                ws_task = Some(tokio::spawn(async move {
                    ws.run(&tokens).await;
                }));
            }

            // Update current market state.
            {
                let mut guard = self.current_market.write().await;
                *guard = Some(new_market.clone());
            }
            current_market_opt = Some(new_market.clone());

            // Broadcast market change event.
            if let Some(old_slug) = old_slug {
                if old_slug != new_market.slug {
                    let _ = self
                        .market_change_tx
                        .send((old_slug.clone(), new_market.slug.clone()));
                }
            }
        }

        // Clean up WS on exit.
        if let Some(handle) = ws_task.take() {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration as ChronoDuration, Utc};

    fn make_market_info_with_end_offset(seconds_offset: i64) -> MarketInfo {
        let now = Utc::now();
        let end = now + ChronoDuration::seconds(seconds_offset);
        // Format as RFC3339 with explicit Z to match Gamma style.
        let end_str = end.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);

        MarketInfo {
            slug: "eth-updown-15m-1700000000".to_string(),
            question: "Test market".to_string(),
            end_date: end_str,
            condition_id: None,
            token_ids: HashMap::new(),
            prices: HashMap::new(),
            accepting_orders: true,
        }
    }

    #[test]
    fn market_info_has_ended_for_past_end_date() {
        // Ended 60 seconds ago.
        let mi = make_market_info_with_end_offset(-60);
        assert!(mi.has_ended(), "market with past end_date should be ended");
    }

    #[test]
    fn market_info_is_ending_soon_thresholds() {
        // Ends in 30 seconds.
        let mi = make_market_info_with_end_offset(30);
        assert!(
            mi.is_ending_soon(60),
            "market ending in 30s should be ending soon with 60s threshold"
        );
        assert!(
            !mi.is_ending_soon(10),
            "market ending in 30s should NOT be ending soon with 10s threshold"
        );
    }

    #[test]
    fn slug_timestamp_parses_from_known_slug() {
        let mi = MarketInfo {
            slug: "eth-updown-15m-1766671200".to_string(),
            question: String::new(),
            end_date: String::new(),
            condition_id: None,
            token_ids: HashMap::new(),
            prices: HashMap::new(),
            accepting_orders: true,
        };

        let ts = mi.slug_timestamp().expect("timestamp should parse");
        assert_eq!(ts, 1766671200);
    }

    #[test]
    fn should_switch_market_for_newer_slug_and_different_tokens() {
        let mut old_tokens = HashMap::new();
        old_tokens.insert("up".to_string(), "token_up_old".to_string());
        old_tokens.insert("down".to_string(), "token_down_old".to_string());

        let mut new_tokens = HashMap::new();
        new_tokens.insert("up".to_string(), "token_up_new".to_string());
        new_tokens.insert("down".to_string(), "token_down_new".to_string());

        let old_market = MarketInfo {
            slug: "eth-updown-15m-1766671200".to_string(),
            question: String::new(),
            end_date: String::new(),
            condition_id: None,
            token_ids: old_tokens,
            prices: HashMap::new(),
            accepting_orders: true,
        };

        let new_market = MarketInfo {
            slug: "eth-updown-15m-1766672100".to_string(), // later timestamp
            question: String::new(),
            end_date: String::new(),
            condition_id: None,
            token_ids: new_tokens,
            prices: HashMap::new(),
            accepting_orders: true,
        };

        assert!(
            should_switch_market(Some(&old_market), &new_market),
            "newer market with different tokens should trigger switch"
        );
    }
}


