use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::{broadcast, RwLock, Mutex};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::logging::orderbook_capture::{spawn_orderbook_capture, OrderbookCaptureConfig, OrderbookCaptureTx};

/// Default WebSocket endpoint for Polymarket CLOB market data.
pub const WSS_MARKET_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

/// Single level in the order book.
#[derive(Debug, Clone)]
pub struct OrderbookLevel {
    pub price: f64,
    pub size: f64,
}

/// Complete order book snapshot for a single asset.
#[derive(Debug, Clone)]
pub struct OrderbookSnapshot {
    pub asset_id: String,
    pub market: String,
    pub timestamp: u64,
    pub bids: Vec<OrderbookLevel>,
    pub asks: Vec<OrderbookLevel>,
    pub hash: Option<String>,
}

impl OrderbookSnapshot {
    /// Best bid price (highest), or 0.0 if no bids.
    pub fn best_bid(&self) -> f64 {
        self.bids.first().map(|b| b.price).unwrap_or(0.0)
    }

    /// Best ask price (lowest), or 1.0 if no asks.
    pub fn best_ask(&self) -> f64 {
        self.asks.first().map(|a| a.price).unwrap_or(1.0)
    }

    /// Mid price following the Python client's conventions.
    ///
    /// - If both sides are present: (bid + ask) / 2
    /// - If only bid: use bid
    /// - If only ask: use ask
    /// - If neither: 0.5
    pub fn mid_price(&self) -> f64 {
        let bid = self.best_bid();
        let ask = self.best_ask();
        if bid > 0.0 && ask < 1.0 {
            (bid + ask) / 2.0
        } else if bid > 0.0 {
            bid
        } else if ask < 1.0 {
            ask
        } else {
            0.5
        }
    }

    /// Apply a single level update: add/update or remove the level at `price` on the given side.
    /// `side` is "BUY" (bid) or "SELL" (ask). If `size` is 0.0, the level is removed.
    pub fn apply_level_delta(&mut self, price: f64, size: f64, side: &str) {
        let is_bid = side.eq_ignore_ascii_case("BUY") || side.eq_ignore_ascii_case("BID");
        if is_bid {
            if size <= 0.0 {
                self.bids.retain(|b| (b.price - price).abs() > 1e-15);
            } else {
                if let Some(level) = self.bids.iter_mut().find(|b| (b.price - price).abs() < 1e-15) {
                    level.size = size;
                } else {
                    self.bids.push(OrderbookLevel { price, size });
                    self.bids.sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap());
                }
            }
        } else {
            if size <= 0.0 {
                self.asks.retain(|a| (a.price - price).abs() > 1e-15);
            } else {
                if let Some(level) = self.asks.iter_mut().find(|a| (a.price - price).abs() < 1e-15) {
                    level.size = size;
                } else {
                    self.asks.push(OrderbookLevel { price, size });
                    self.asks.sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap());
                }
            }
        }
    }
}

/// Internal representation of a single book level as sent by Polymarket.
///
/// Polymarket typically encodes `price` and `size` as strings; we parse them
/// into `f64` when building `OrderbookSnapshot`.
#[derive(Debug, Clone, Deserialize)]
struct RawLevel {
    price: String,
    size: String,
}

/// Internal representation of a "book" event from the WebSocket.
#[derive(Debug, Clone, Deserialize)]
struct RawBookMessage {
    #[serde(default)]
    event_type: String,
    #[serde(default)]
    asset_id: String,
    #[serde(default)]
    market: String,
    #[serde(default)]
    timestamp: String,
    #[serde(default)]
    bids: Vec<RawLevel>,
    #[serde(default)]
    asks: Vec<RawLevel>,
    #[serde(default)]
    hash: Option<String>,
}

impl RawBookMessage {
    fn into_snapshot(self) -> Option<OrderbookSnapshot> {
        if self.event_type != "book" {
            return None;
        }

        let timestamp = self.timestamp.parse::<u64>().unwrap_or(0);

        let mut bids: Vec<OrderbookLevel> = self
            .bids
            .into_iter()
            .filter_map(|b| {
                let price = b.price.parse::<f64>().ok()?;
                let size = b.size.parse::<f64>().ok()?;
                Some(OrderbookLevel { price, size })
            })
            .collect();

        let mut asks: Vec<OrderbookLevel> = self
            .asks
            .into_iter()
            .filter_map(|a| {
                let price = a.price.parse::<f64>().ok()?;
                let size = a.size.parse::<f64>().ok()?;
                Some(OrderbookLevel { price, size })
            })
            .collect();

        // Sort bids descending, asks ascending to match Python behavior.
        bids.sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap());
        asks.sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap());

        Some(OrderbookSnapshot {
            asset_id: self.asset_id,
            market: self.market,
            timestamp,
            bids,
            asks,
            hash: self.hash,
        })
    }
}

/// Single entry in a `price_change` event (one level update).
///
/// Polymarket sends numeric fields as strings. We apply each (price, size, side)
/// as a delta to the existing book: update or remove the level at `price` on
/// the given `side` ("BUY" = bid, "SELL" = ask).
#[derive(Debug, Clone, Deserialize)]
struct RawPriceChangeEntry {
    #[serde(default)]
    asset_id: String,
    #[serde(default)]
    best_bid: String,
    #[serde(default)]
    best_ask: String,
    #[serde(default)]
    price: String,
    #[serde(default)]
    size: String,
    #[serde(default)]
    side: String, // "BUY" or "SELL"
}

/// `price_change` event from the WebSocket.
#[derive(Debug, Clone, Deserialize)]
struct RawPriceChangeMessage {
    #[serde(default)]
    event_type: String,
    #[serde(default)]
    market: String,
    #[serde(default)]
    price_changes: Vec<RawPriceChangeEntry>,
}

/// Parsed representation of events, independent of internal state/locks.
#[derive(Debug, Clone)]
pub enum ParsedEvent {
    Book(OrderbookSnapshot),
    PriceChange {
        market: String,
        changes: Vec<ParsedPriceChange>,
    },
}

#[derive(Debug, Clone)]
pub struct ParsedPriceChange {
    pub asset_id: String,
    pub price: f64,
    pub size: f64,
    pub side: String,
    pub best_bid: Option<f64>,
    pub best_ask: Option<f64>,
}

/// Pure parser: converts a raw JSON value into a parsed event without
/// touching internal state or acquiring any locks.
fn parse_event(value: Value, subscribed: &HashSet<String>) -> Option<ParsedEvent> {
    let event_type = value
        .get("event_type")
        .and_then(Value::as_str)
        .unwrap_or("");

    // Book events may not have event_type field — detect by presence of bids/asks.
    let has_book_shape = value.get("bids").is_some() && value.get("asks").is_some();

    // Treat anything with bids/asks as a book, unless it's explicitly a price_change.
    if event_type == "book" || (has_book_shape && event_type != "price_change") {
        let mut raw: RawBookMessage = serde_json::from_value(value).ok()?;
        // Normalize for into_snapshot().
        raw.event_type = "book".to_string();
        let snapshot = raw.into_snapshot()?;
        if !subscribed.is_empty() && !subscribed.contains(&snapshot.asset_id) {
            return None;
        }
        return Some(ParsedEvent::Book(snapshot));
    }

    if event_type == "price_change" {
        let raw: RawPriceChangeMessage = serde_json::from_value(value).ok()?;
        let changes = raw
            .price_changes
            .into_iter()
            .filter(|e| subscribed.is_empty() || subscribed.contains(&e.asset_id))
            .filter_map(|e| {
                let price = e.price.parse::<f64>().ok()?;
                let size = e.size.parse::<f64>().ok()?;
                Some(ParsedPriceChange {
                    asset_id: e.asset_id,
                    price,
                    size,
                    side: e.side.to_uppercase(),
                    best_bid: e.best_bid.parse().ok(),
                    best_ask: e.best_ask.parse().ok(),
                })
            })
            .collect();
        return Some(ParsedEvent::PriceChange {
            market: raw.market,
            changes,
        });
    }

    None
}

/// WebSocket client for Polymarket market data.
///
pub struct MarketWebSocket {
    url: String,
    /// Latest order books per asset_id, shared for synchronous reads.
    pub orderbooks: Arc<RwLock<HashMap<String, Arc<OrderbookSnapshot>>>>,
    /// Broadcast channel for streaming snapshots to strategies.
    pub book_tx: broadcast::Sender<Arc<OrderbookSnapshot>>,
    /// Optional lossy raw event capture stream (Phase 5).
    capture_tx: Option<OrderbookCaptureTx>,
}

impl MarketWebSocket {
    /// Create a new `MarketWebSocket` using the default market URL.
    ///
    /// The caller supplies a `broadcast::Sender<Arc<OrderbookSnapshot>>`; typical
    /// usage is:
    ///
    /// ```ignore
    /// let (book_tx, book_rx) = broadcast::channel(128);
    /// let ws = MarketWebSocket::new(None, book_tx);
    /// tokio::spawn(async move {
    ///     ws.run(&token_ids).await;
    /// });
    /// ```
    pub fn new(url: Option<String>, book_tx: broadcast::Sender<Arc<OrderbookSnapshot>>) -> Self {
        Self::new_with_books(url, book_tx, Arc::new(RwLock::new(HashMap::new())))
    }

    /// Same as [`Self::new`], but shares `orderbooks` with [`crate::polymarket::MarketManager`]
    /// so strategies can read the latest ladder without awaiting WS internals.
    pub fn new_with_books(
        url: Option<String>,
        book_tx: broadcast::Sender<Arc<OrderbookSnapshot>>,
        orderbooks: Arc<RwLock<HashMap<String, Arc<OrderbookSnapshot>>>>,
    ) -> Self {
        let capture_tx = match std::env::var("ORDERBOOK_CAPTURE").ok().as_deref() {
            Some("1") | Some("true") | Some("TRUE") => {
                let mut cfg = OrderbookCaptureConfig::default();
                cfg.base_dir = std::env::var("ORDERBOOK_CAPTURE_DIR")
                    .ok()
                    .map(std::path::PathBuf::from)
                    .unwrap_or_else(|| std::path::PathBuf::from("state"));
                Some(spawn_orderbook_capture(cfg))
            }
            _ => None,
        };

        Self {
            url: url.unwrap_or_else(|| WSS_MARKET_URL.to_string()),
            orderbooks,
            book_tx,
            capture_tx,
        }
    }

    /// Convenience to create a new receiver subscribed to `book_tx`.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<OrderbookSnapshot>> {
        self.book_tx.subscribe()
    }

    /// Main run loop: connect, subscribe to the given asset IDs, and stream
    /// order book updates. Automatically reconnects with exponential backoff
    /// on connection loss.
    pub async fn run(&self, asset_ids: &[String]) {
        if asset_ids.is_empty() {
            // Nothing to subscribe to; return immediately.
            return;
        }

        let subscribed: HashSet<String> = asset_ids.iter().cloned().collect();

        let mut backoff_secs: u64 = 1;

        loop {
            match connect_async(&self.url).await {
                Ok((ws_stream, _resp)) => {
                    backoff_secs = 1;

                    let (write_half, mut read) = ws_stream.split();
                    let write = Arc::new(Mutex::new(write_half));

                    // Send initial subscription message immediately after connecting.
                    let subscribe_msg = serde_json::json!({
                        "assets_ids": asset_ids,
                        "type": "market",
                        "custom_feature_enabled": true,
                    });
                    let msg_text = subscribe_msg.to_string();
                    if let Err(e) = write.lock().await.send(Message::Text(msg_text)).await {
                        eprintln!("Polymarket WS: failed to send subscribe message: {e}");
                        // Connection is likely broken; let outer loop reconnect.
                        continue;
                    }

                    // Spawn periodic PING task.
                    let write_for_ping = Arc::clone(&write);
                    let ping_handle = tokio::spawn(async move {
                        loop {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                            if let Err(e) = write_for_ping
                                .lock()
                                .await
                                .send(Message::Text("PING".to_string()))
                                .await
                            {
                                eprintln!("Polymarket WS: failed to send PING: {e}");
                                break;
                            }
                        }
                    });

                    // Read loop: log raw messages and then handle text/binary frames
                    // until the connection closes.
                    while let Some(msg_result) = read.next().await {
                        match msg_result {
                            Ok(Message::Text(text)) => {
                                self.handle_message_text(&text, &subscribed).await;
                            }
                            Ok(Message::Binary(bin)) => {
                                if let Ok(text) = String::from_utf8(bin) {
                                    self.handle_message_text(&text, &subscribed).await;
                                }
                            }
                            Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {
                                // Pings/pongs are handled by tungstenite; ignore.
                            }
                            Ok(Message::Close(frame)) => {
                                if let Some(ref f) = frame {
                                    let reason = f.reason.to_string();
                                    eprintln!(
                                        "Polymarket WS closed: code={:?}, reason={}",
                                        f.code, reason
                                    );
                                } else {
                                    eprintln!("Polymarket WS closed with no frame");
                                }
                                break;
                            }
                            Ok(Message::Frame(_)) => {
                                // Internal frame type; ignore.
                            }
                            Err(err) => {
                                eprintln!("Polymarket WS error: {err}");
                                break;
                            }
                        }
                    }

                    // Stop PING heartbeat when read loop exits.
                    ping_handle.abort();
                }
                Err(err) => {
                    eprintln!(
                        "Polymarket WS: failed to connect to {}: {}",
                        self.url, err
                    );
                }
            }

            eprintln!(
                "Polymarket WS: reconnecting in {}s...",
                backoff_secs
            );
            tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
            backoff_secs = (backoff_secs * 2).min(60);
        }
    }

    async fn handle_message_text(&self, text: &str, subscribed: &HashSet<String>) {
        // The server may send either a single JSON object or an array.
        let parsed: Value = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(_) => return,
        };

        let received_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_else(|_| Duration::from_secs(0))
            .as_millis() as u64;

        match parsed {
            Value::Array(items) => {
                for item in items {
                    if let Some(ref cap) = self.capture_tx {
                        cap.try_capture_value(&item, received_at_ms);
                    }
                    self.handle_single_message(item, subscribed).await;
                }
            }
            obj @ Value::Object(_) => {
                if let Some(ref cap) = self.capture_tx {
                    cap.try_capture_value(&obj, received_at_ms);
                }
                self.handle_single_message(obj, subscribed).await;
            }
            _ => {}
        }
    }

    async fn handle_single_message(&self, value: Value, subscribed: &HashSet<String>) {
        let Some(event) = parse_event(value, subscribed) else {
            return;
        };

        match event {
            ParsedEvent::Book(snapshot) => {
                self.store_and_broadcast(snapshot).await;
            }
            ParsedEvent::PriceChange { market, changes } => {
                let mut guard = self.orderbooks.write().await;
                for change in changes {
                    if let Some(existing_arc) = guard.get_mut(&change.asset_id) {
                        let existing = Arc::make_mut(existing_arc);

                        let levels = if change.side == "BUY" || change.side == "BID" {
                            &mut existing.bids
                        } else {
                            &mut existing.asks
                        };

                        if change.size <= 0.0 {
                            levels.retain(|l| (l.price - change.price).abs() > 1e-9);
                        } else if let Some(l) =
                            levels.iter_mut().find(|l| (l.price - change.price).abs() < 1e-9)
                        {
                            l.size = change.size;
                        } else {
                            levels.push(OrderbookLevel {
                                price: change.price,
                                size: change.size,
                            });
                        }

                        if change.side == "BUY" || change.side == "BID" {
                            existing
                                .bids
                                .sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap());
                        } else {
                            existing
                                .asks
                                .sort_by(|a, b| a.price.partial_cmp(&b.price).unwrap());
                        }

                        let _ = self.book_tx.send(Arc::clone(existing_arc));
                    } else {
                        // No full `book` snapshot yet for this asset: seed from this delta so
                        // downstream strategies still receive a usable book (otherwise one side
                        // could stay empty until a full book arrives).
                        let ts_u64 = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_else(|_| Duration::from_secs(0))
                            .as_secs();
                        let mut snap = OrderbookSnapshot {
                            asset_id: change.asset_id.clone(),
                            market: market.clone(),
                            timestamp: ts_u64,
                            bids: Vec::new(),
                            asks: Vec::new(),
                            hash: None,
                        };
                        snap.apply_level_delta(change.price, change.size, &change.side);
                        if snap.bids.is_empty() && snap.asks.is_empty() {
                            continue;
                        }
                        let aid = change.asset_id.clone();
                        let arc_snap = Arc::new(snap);
                        guard.insert(aid, Arc::clone(&arc_snap));
                        let _ = self.book_tx.send(arc_snap);
                    }
                }
            }
        }
    }

    async fn store_and_broadcast(&self, snapshot: OrderbookSnapshot) {
        let asset_id = snapshot.asset_id.clone();
        let market = snapshot.market.clone();

        let is_price_change_synthetic = snapshot.bids.iter().all(|b| b.size == 0.0)
            && snapshot.asks.iter().all(|a| a.size == 0.0);

        let final_arc = {
            let mut guard = self.orderbooks.write().await;
            let is_first = !guard.contains_key(&asset_id);

            let merged_arc = if is_price_change_synthetic {
                // Preserve depth/size from last real book snapshot.
                // Only update best bid/ask price on the top level.
                if let Some(existing_arc) = guard.get_mut(&asset_id) {
                    let merged = Arc::make_mut(existing_arc);
                    merged.timestamp = snapshot.timestamp;

                    // Update best bid price if we have one
                    if let Some(new_bid) = snapshot.bids.first() {
                        if let Some(existing_bid) = merged.bids.first_mut() {
                            existing_bid.price = new_bid.price;
                        } else {
                            merged.bids = snapshot.bids.clone();
                        }
                    }
                    // Update best ask price if we have one
                    if let Some(new_ask) = snapshot.asks.first() {
                        if let Some(existing_ask) = merged.asks.first_mut() {
                            existing_ask.price = new_ask.price;
                        } else {
                            merged.asks = snapshot.asks.clone();
                        }
                    }
                    Arc::clone(existing_arc)
                } else {
                    // No existing snapshot yet, use as-is
                    Arc::new(snapshot)
                }
            } else {
                // Real book event — use directly
                Arc::new(snapshot)
            };

            guard.insert(asset_id.clone(), Arc::clone(&merged_arc));
            if is_first {
                eprintln!(
                    "Polymarket WS: first snapshot received for asset {} in market {}",
                    asset_id, market
                );
            }
            merged_arc
        };

        let _ = self.book_tx.send(final_arc);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_book_message_converts_to_sorted_snapshot_and_mid_price() {
        let json = serde_json::json!({
            "event_type": "book",
            "asset_id": "token123",
            "market": "ETH-5m",
            "timestamp": "1700000000",
            "bids": [
                { "price": "0.40", "size": "10" },
                { "price": "0.42", "size": "5" }
            ],
            "asks": [
                { "price": "0.60", "size": "7" },
                { "price": "0.58", "size": "3" }
            ],
            "hash": "abc123"
        });

        let raw: RawBookMessage =
            serde_json::from_value(json).expect("failed to parse RawBookMessage");
        let snapshot = raw.into_snapshot().expect("expected book snapshot");

        // Bids should be sorted descending by price: 0.42, 0.40
        assert!((snapshot.bids[0].price - 0.42).abs() < 1e-9);
        assert!((snapshot.bids[1].price - 0.40).abs() < 1e-9);

        // Asks should be sorted ascending by price: 0.58, 0.60
        assert!((snapshot.asks[0].price - 0.58).abs() < 1e-9);
        assert!((snapshot.asks[1].price - 0.60).abs() < 1e-9);

        // Mid price should be (best_bid + best_ask) / 2.
        let mid = snapshot.mid_price();
        assert!((mid - ((0.42 + 0.58) / 2.0)).abs() < 1e-9);
    }

}

