//! Strategy-facing best-ask feed for Polymarket Up/Down markets.
//!
//! Phase 2.2 deliverable: turn the raw [`Arc<OrderbookSnapshot>`] stream from
//! `polymarket::ws` into a normalized "best ask per side" snapshot the
//! strategy can consume directly.
//!
//! This feed is a pure consumer of an existing book broadcast (typically
//! `MarketManager::subscribe_books()`); it does not open its own WebSocket
//! connection. It dedupes on `(price, size)` of the top-of-book ask so
//! downstream gates only see *changes*.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::polymarket::{best_ask, OrderbookSnapshot, UpDownSide};

/// Normalized "top-of-book ask" snapshot for the favored / unfavored side.
///
/// Emitted whenever the best ask price or size for either side changes.
#[derive(Debug, Clone)]
pub struct BestAskSnapshot {
    pub token_id: String,
    pub side: UpDownSide,
    pub price: f64,
    pub size: f64,
    pub observed_at_ms: u64,
}

/// Builder for a deduped best-ask broadcaster.
///
/// Construct with [`BestAskFeed::new`], then [`BestAskFeed::start`] with an
/// existing book receiver to spawn the background fan-in task.
pub struct BestAskFeed {
    yes_token_id: String,
    no_token_id: String,
    snapshot_tx: broadcast::Sender<BestAskSnapshot>,
}

impl BestAskFeed {
    /// Build a feed for the given Up/Down token pair. Returns the feed plus a
    /// fresh `broadcast::Receiver`; additional receivers can be obtained via
    /// `BestAskFeed::subscribe()` before [`BestAskFeed::start`] is called.
    pub fn new(
        yes_token_id: String,
        no_token_id: String,
    ) -> (Self, broadcast::Receiver<BestAskSnapshot>) {
        let (snapshot_tx, rx) = broadcast::channel(256);
        (
            Self {
                yes_token_id,
                no_token_id,
                snapshot_tx,
            },
            rx,
        )
    }

    /// Subscribe an additional receiver to the same broadcaster (before `start`).
    pub fn subscribe(&self) -> broadcast::Receiver<BestAskSnapshot> {
        self.snapshot_tx.subscribe()
    }

    /// Spawn a background task that consumes `book_rx` and emits
    /// `BestAskSnapshot` whenever the best ask for either side changes.
    ///
    /// The task exits when the upstream broadcast is closed.
    pub fn start(self, mut book_rx: broadcast::Receiver<Arc<OrderbookSnapshot>>) -> JoinHandle<()> {
        let Self {
            yes_token_id,
            no_token_id,
            snapshot_tx,
        } = self;

        tokio::spawn(async move {
            // (price, size) of the last snapshot we emitted for each side.
            let mut last_up: Option<(f64, f64)> = None;
            let mut last_down: Option<(f64, f64)> = None;

            loop {
                match book_rx.recv().await {
                    Ok(snap) => {
                        let side = if snap.asset_id == yes_token_id {
                            UpDownSide::Up
                        } else if snap.asset_id == no_token_id {
                            UpDownSide::Down
                        } else {
                            continue;
                        };

                        let Some(price) = best_ask(&snap) else {
                            continue;
                        };
                        let size = snap.asks.first().map(|a| a.size).unwrap_or(0.0);

                        let last = match side {
                            UpDownSide::Up => &mut last_up,
                            UpDownSide::Down => &mut last_down,
                        };

                        let changed = match *last {
                            Some((p, s)) => {
                                (p - price).abs() > 1e-12 || (s - size).abs() > 1e-12
                            }
                            None => true,
                        };
                        if !changed {
                            continue;
                        }
                        *last = Some((price, size));

                        let observed_at_ms = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map(|d| d.as_millis() as u64)
                            .unwrap_or(0);

                        let _ = snapshot_tx.send(BestAskSnapshot {
                            token_id: snap.asset_id.clone(),
                            side,
                            price,
                            size,
                            observed_at_ms,
                        });
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // Best-effort: skip lagged messages; the next snapshot will re-establish state.
                        continue;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::polymarket::OrderbookLevel;

    fn snap(asset_id: &str, asks: Vec<(f64, f64)>) -> OrderbookSnapshot {
        OrderbookSnapshot {
            asset_id: asset_id.to_string(),
            market: "m".to_string(),
            timestamp: 0,
            bids: vec![],
            asks: asks
                .into_iter()
                .map(|(price, size)| OrderbookLevel { price, size })
                .collect(),
            hash: None,
        }
    }

    #[tokio::test]
    async fn emits_per_side_and_dedupes_unchanged_top_of_book() {
        let (book_tx, book_rx) = broadcast::channel(16);
        let (feed, mut snap_rx) = BestAskFeed::new("YES".to_string(), "NO".to_string());
        let _h = feed.start(book_rx);

        // Up token: first snapshot -> emit.
        book_tx
            .send(Arc::new(snap("YES", vec![(0.55, 100.0)])))
            .unwrap();
        let s = snap_rx.recv().await.unwrap();
        assert_eq!(s.side, UpDownSide::Up);
        assert!((s.price - 0.55).abs() < 1e-12);
        assert!((s.size - 100.0).abs() < 1e-12);

        // Down token: first snapshot -> emit.
        book_tx
            .send(Arc::new(snap("NO", vec![(0.45, 50.0)])))
            .unwrap();
        let s = snap_rx.recv().await.unwrap();
        assert_eq!(s.side, UpDownSide::Down);
        assert!((s.price - 0.45).abs() < 1e-12);

        // Unrelated asset -> ignored.
        book_tx
            .send(Arc::new(snap("OTHER", vec![(0.5, 10.0)])))
            .unwrap();

        // Up token, same top-of-book -> deduped (no emit).
        book_tx
            .send(Arc::new(snap("YES", vec![(0.55, 100.0)])))
            .unwrap();

        // Up token, new price -> emit.
        book_tx
            .send(Arc::new(snap("YES", vec![(0.56, 80.0)])))
            .unwrap();
        let s = snap_rx.recv().await.unwrap();
        assert_eq!(s.side, UpDownSide::Up);
        assert!((s.price - 0.56).abs() < 1e-12);

        // Up token, same price but different size -> emit (size matters too).
        book_tx
            .send(Arc::new(snap("YES", vec![(0.56, 90.0)])))
            .unwrap();
        let s = snap_rx.recv().await.unwrap();
        assert!((s.size - 90.0).abs() < 1e-12);
    }

    #[tokio::test]
    async fn skips_snapshots_with_no_asks() {
        let (book_tx, book_rx) = broadcast::channel(16);
        let (feed, mut snap_rx) = BestAskFeed::new("YES".to_string(), "NO".to_string());
        let _h = feed.start(book_rx);

        // Empty asks -> best_ask returns None -> skipped.
        book_tx
            .send(Arc::new(snap("YES", vec![])))
            .unwrap();

        // Real ask -> emitted.
        book_tx
            .send(Arc::new(snap("YES", vec![(0.55, 100.0)])))
            .unwrap();
        let s = snap_rx.recv().await.unwrap();
        assert!((s.price - 0.55).abs() < 1e-12);
    }
}
