use lag_arb_rs::polymarket::{GammaClient, MarketDuration, MarketManager};

/// Integration test: start a real MarketManager for ETH, subscribe to the
/// orderbook broadcast channel, and assert that we receive at least one
/// snapshot with a mid price in (0, 1] within 30 seconds.
///
/// This test hits live Polymarket infrastructure (Gamma + CLOB WebSocket),
/// so it is best run manually (e.g. `cargo test --test market_manager_integration`)
/// rather than on every CI run.
#[tokio::test]
#[ignore]
async fn market_manager_emits_orderbook_snapshot_for_eth() {
    dotenvy::dotenv().ok();

    let gamma = GammaClient::new_default().expect("failed to create GammaClient");

    let mut manager = MarketManager::new(
        "ETH".to_string(),
        gamma,
        MarketDuration::FifteenMin,
        30,
        true,
        false,
    );

    manager.start().await.expect("failed to start MarketManager");

    let mut book_rx = manager.subscribe_books();

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(30);

    let mut received_valid_snapshot = false;

    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        tokio::select! {
            maybe_snapshot = book_rx.recv() => {
                if let Ok(snapshot) = maybe_snapshot {
                    let mid = snapshot.mid_price();
                    if mid > 0.0 && mid <= 1.0 {
                        received_valid_snapshot = true;
                        break;
                    }
                }
            }
            _ = tokio::time::sleep(remaining) => {
                break;
            }
        }
    }

    // Best-effort shutdown; ignore errors.
    manager.stop().await;

    assert!(
        received_valid_snapshot,
        "expected at least one OrderbookSnapshot with mid_price in (0,1] within 30 seconds"
    );
}

