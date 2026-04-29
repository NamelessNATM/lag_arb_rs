use lag_arb_rs::polymarket::{GammaClient, MarketWebSocket};
use tokio::sync::broadcast;

/// Live integration test:
/// - discovers the current ETH 15m Up/Down market via Gamma
/// - extracts a token ID (prefer "up", fall back to first)
/// - subscribes the Polymarket WS client to that token
/// - asserts that a snapshot with a sensible mid price arrives within 10s
#[tokio::test]
#[ignore]
async fn polymarket_ws_receives_live_orderbook_snapshot() {
    // Discover current ETH 15m market and token IDs
    let gamma = GammaClient::new_default().expect("failed to construct GammaClient");
    let market = gamma
        .get_current_15m_market("ETH")
        .await
        .expect("Gamma request failed")
        .expect("no active ETH 15m market returned by Gamma");

    let token_map = GammaClient::parse_token_ids(&market).expect("failed to parse token IDs");
    assert!(
        !token_map.is_empty(),
        "Gamma returned market without any clobTokenIds"
    );

    // Prefer "up" token; otherwise take the first available.
    let asset_id = token_map
        .get("up")
        .cloned()
        .unwrap_or_else(|| token_map.values().next().unwrap().clone());

    // Set up WS client and subscription
    let (book_tx, mut book_rx) = broadcast::channel(128);
    let ws = MarketWebSocket::new(None, book_tx);
    let asset_ids = vec![asset_id.clone()];

    // Run WS client in the background
    tokio::spawn(async move {
        ws.run(&asset_ids).await;
    });

    // Wait up to 10 seconds for the first snapshot
    let snapshot = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        book_rx.recv(),
    )
    .await
    .expect("timed out waiting for Polymarket orderbook snapshot")
    .expect("book channel closed unexpectedly");

    // Basic sanity checks: correct asset ID and mid price in [0, 1]
    assert_eq!(
        snapshot.asset_id, asset_id,
        "snapshot asset_id did not match subscribed token_id"
    );
    let mid = snapshot.mid_price();
    assert!(
        (0.0..=1.0).contains(&mid),
        "expected mid price in [0,1], got {mid}"
    );
}

