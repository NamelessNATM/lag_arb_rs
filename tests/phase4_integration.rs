use lag_arb_rs::feeds::binance_spot::SpotPriceSnapshot;
use lag_arb_rs::feeds::polymarket_book::BestAskSnapshot;
use lag_arb_rs::polymarket::OrderbookLevel;
use lag_arb_rs::risk::inventory::{Clock, ManualClock};
use lag_arb_rs::strategy::{Phase4PaperEngine, Side};
use lag_arb_rs::polymarket::UpDownSide;
use lag_arb_rs::execution::OrderIntent;
use lag_arb_rs::risk::inventory_persist;

use std::path::PathBuf;

fn spot(drift_bps: f64, open: f64, last: f64, kline_start_ms: u64, observed_at_ms: u64) -> SpotPriceSnapshot {
    SpotPriceSnapshot {
        candle_open_price: open,
        last_price: last,
        drift_bps,
        kline_start_ms,
        observed_at_ms,
        last_trade_wall_ms: observed_at_ms,
        last_kline_wall_ms: observed_at_ms,
    }
}

fn ask(side: UpDownSide, price: f64, token_id: &str, observed_at_ms: u64) -> BestAskSnapshot {
    BestAskSnapshot {
        token_id: token_id.to_string(),
        side,
        price,
        size: 10.0,
        observed_at_ms,
    }
}

fn lvl(price: f64, size: f64) -> OrderbookLevel {
    OrderbookLevel { price, size }
}

fn tmp_path(name: &str) -> PathBuf {
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let pid = std::process::id();
    std::env::temp_dir().join(format!("lag_arb_rs_{name}_{pid}_{ts}.json"))
}

#[test]
fn phase4_multibuy_stacking_executes_three_buys_minimum() {
    let mut clock = ManualClock::new(1_000_000);
    let mut eng = Phase4PaperEngine::new(100.0, 4.0);

    let slug = "btc-updown-5m-1700000000";
    let slug_ts = Some(1_700_000_000);
    let kline_start_ms = (1_700_000_000_u64) * 1000;

    let ask_lvls_up = [lvl(0.49, 100.0)];
    let ask_lvls_dn = [lvl(0.49, 100.0)];

    // Drift holds +3 bps; asks fall 0.49 -> 0.48 -> 0.47 across ticks.
    let s = spot(3.0, 100.0, 100.03, kline_start_ms, clock.now_ms());
    let a_up_1 = ask(UpDownSide::Up, 0.49, "up", clock.now_ms());
    let a_dn = ask(UpDownSide::Down, 0.49, "dn", clock.now_ms());
    assert!(eng
        .on_tick(
            slug,
            slug_ts,
            &s,
            Some(&a_up_1),
            Some(&a_dn),
            &ask_lvls_up,
            &ask_lvls_dn,
            240,
            clock.now_ms(),
            &clock,
        )
        .unwrap());

    clock.advance_ms(1_000);
    let s2 = spot(3.0, 100.0, 100.03, kline_start_ms, clock.now_ms());
    let a_up_2 = ask(UpDownSide::Up, 0.48, "up", clock.now_ms());
    let ask_lvls_up2 = [lvl(0.48, 100.0)];
    assert!(eng
        .on_tick(
            slug,
            slug_ts,
            &s2,
            Some(&a_up_2),
            Some(&a_dn),
            &ask_lvls_up2,
            &ask_lvls_dn,
            230,
            clock.now_ms(),
            &clock,
        )
        .unwrap());

    clock.advance_ms(1_000);
    let s3 = spot(3.0, 100.0, 100.03, kline_start_ms, clock.now_ms());
    let a_up_3 = ask(UpDownSide::Up, 0.47, "up", clock.now_ms());
    let ask_lvls_up3 = [lvl(0.47, 100.0)];
    assert!(eng
        .on_tick(
            slug,
            slug_ts,
            &s3,
            Some(&a_up_3),
            Some(&a_dn),
            &ask_lvls_up3,
            &ask_lvls_dn,
            220,
            clock.now_ms(),
            &clock,
        )
        .unwrap());

    assert!(eng.inventory().count_buys_for_market(slug) >= 3);
    let lots = eng.inventory().lots_for_market(slug);
    assert!(lots.iter().all(|l| l.side == Side::Up));
    match eng.last_intent() {
        Some(OrderIntent::TakerBuy { .. }) => {}
        other => panic!("expected last intent to be TakerBuy, got: {other:?}"),
    }
}

#[test]
fn phase4_negative_drift_buys_down_side() {
    let mut clock = ManualClock::new(2_000_000);
    let mut eng = Phase4PaperEngine::new(100.0, 4.0);

    let slug = "btc-updown-5m-1700000000";
    let slug_ts = Some(1_700_000_000);
    let kline_start_ms = (1_700_000_000_u64) * 1000;

    let ask_lvls = [lvl(0.48, 100.0)];

    // Phase 1: +3 bps for ~2 minutes => Up buys.
    for i in 0..2 {
        clock.advance_ms(1_000);
        let s = spot(3.0, 100.0, 100.03, kline_start_ms, clock.now_ms());
        let a_up = ask(UpDownSide::Up, 0.48, "up", clock.now_ms());
        let a_dn = ask(UpDownSide::Down, 0.48, "dn", clock.now_ms());
        let did = eng
            .on_tick(
                slug,
                slug_ts,
                &s,
                Some(&a_up),
                Some(&a_dn),
                &ask_lvls,
                &ask_lvls,
                240 - (i * 30) as i64,
                clock.now_ms(),
                &clock,
            )
            .unwrap();
        assert!(did, "expected Up buy during +drift phase");
    }
    let buys_after_up = eng.inventory().count_buys_for_market(slug);
    assert!(buys_after_up >= 2);

    // Phase 2: flip to -3 bps for ~2 minutes; bot now favors Down and should BUY Down.
    for i in 0..2 {
        clock.advance_ms(1_000);
        let s = spot(-3.0, 100.0, 99.97, kline_start_ms, clock.now_ms());
        let a_up = ask(UpDownSide::Up, 0.48, "up", clock.now_ms());
        let a_dn = ask(UpDownSide::Down, 0.48, "dn", clock.now_ms());
        let did = eng
            .on_tick(
                slug,
                slug_ts,
                &s,
                Some(&a_up),
                Some(&a_dn),
                &ask_lvls,
                &ask_lvls,
                210 - (i * 30) as i64,
                clock.now_ms(),
                &clock,
            )
            .unwrap();
        assert!(did, "expected Down buy during -drift phase");
    }

    let lots = eng.inventory().lots_for_market(slug);
    let up_lots = lots.iter().filter(|l| l.side == Side::Up).count();
    let dn_lots = lots.iter().filter(|l| l.side == Side::Down).count();
    assert!(up_lots > 0, "Up lots should remain held (no exits)");
    assert!(
        dn_lots > 0,
        "Down lots must be opened when drift sign is negative",
    );

    let buys_total = eng.inventory().count_buys_for_market(slug);
    assert_eq!(buys_total as usize, lots.len(), "buy_count must be shared and derived from inventory");
}

#[test]
fn kill_switch_redemption_grace_bug_regression_free_near_zero_with_pending_winner_stays_alive() {
    let mut clock = ManualClock::new(3_000_000);
    // Use safety_factor=1.0 so the cap allows the first $4 buy in this test.
    let mut eng = Phase4PaperEngine::new(4.01, 1.0);

    let slug = "btc-updown-5m-1700000000";
    let slug_ts = Some(1_700_000_000);
    let kline_start_ms = (1_700_000_000_u64) * 1000;

    let ask_lvls = [lvl(0.49, 100.0)];

    let s = spot(3.0, 100.0, 100.03, kline_start_ms, clock.now_ms());
    let a_up = ask(UpDownSide::Up, 0.49, "up", clock.now_ms());
    let a_dn = ask(UpDownSide::Down, 0.49, "dn", clock.now_ms());

    // Spend essentially all free balance on a winning buy.
    assert!(eng
        .on_tick(
            slug,
            slug_ts,
            &s,
            Some(&a_up),
            Some(&a_dn),
            &ask_lvls,
            &ask_lvls,
            220,
            clock.now_ms(),
            &clock,
        )
        .unwrap());
    assert!(eng.inventory().free_balance() <= 0.01);

    // Market resolves Up (winner) but redemption has 3s delay: pending redemption should keep kill-switch from firing.
    eng.resolve_from_closed_candle(slug, "btc-updown-5m-1700000300", 100.0, 101.0, &clock)
        .unwrap();
    assert!(eng.inventory().winning_value_pending_redemption_pusd() > 0.0);
    assert!(eng.inventory().check_kill_switch().is_ok(), "must not die during pending redemption gap");

    // Before 3s: still pending; still alive.
    clock.advance_ms(2_500);
    let s2 = spot(3.0, 100.0, 100.03, kline_start_ms, clock.now_ms());
    let _ = eng
        .on_tick(
            slug,
            slug_ts,
            &s2,
            Some(&a_up),
            Some(&a_dn),
            &ask_lvls,
            &ask_lvls,
            220,
            clock.now_ms(),
            &clock,
        )
        .unwrap();
    assert!(eng.inventory().check_kill_switch().is_ok());

    // After 3s: redemption credits free balance; still alive.
    clock.advance_ms(1_000);
    let _ = eng
        .on_tick(
            slug,
            slug_ts,
            &s2,
            Some(&a_up),
            Some(&a_dn),
            &ask_lvls,
            &ask_lvls,
            220,
            clock.now_ms(),
            &clock,
        )
        .unwrap();
    assert!(eng.inventory().winning_value_pending_redemption_pusd() == 0.0);
    assert!(eng.inventory().free_balance() > 0.0);
    assert!(eng.inventory().check_kill_switch().is_ok());
}

#[test]
fn paper_inventory_round_trip_and_resume_redemption_timer() {
    use lag_arb_rs::risk::inventory::{InventoryTracker, ManualClock};

    let path = tmp_path("paper_inventory");
    let mut inv = InventoryTracker::new_with_free_balance(10.0);

    // Create a winning lot and start a pending redemption with a known clock.
    let mut clock = ManualClock::new(1_000_000);
    inv.record_buy_lot(lag_arb_rs::risk::inventory::Lot {
        market_slug: "m1".to_string(),
        side: Side::Up,
        token_id: "t1".to_string(),
        entry_price: 0.49,
        net_shares: 3.0,
        fee_shares: 0.0,
        cost_basis_pusd: 1.5,
        bought_at_ms: clock.now_ms(),
    });
    inv.mark_market_resolved(
        "m1",
        Side::Up,
        &clock,
        std::time::Duration::from_secs(3),
        None,
        None,
    )
    .unwrap();

    // Save then load.
    inventory_persist::save_inventory_atomic(&path, &inv).unwrap();
    let loaded = inventory_persist::load_inventory_or_backup_and_fresh(&path).expect("load");
    assert_eq!(loaded.free_balance(), inv.free_balance());
    assert_eq!(
        loaded.winning_value_pending_redemption_pusd(),
        inv.winning_value_pending_redemption_pusd()
    );
    assert_eq!(loaded.held_lots().len(), inv.held_lots().len());
    assert_eq!(loaded.pending_redemptions().len(), inv.pending_redemptions().len());

    // Advance beyond redemption delay and ensure tick completes redemption (resume timers).
    let mut loaded2 = loaded.clone();
    clock.advance_ms(3_500);
    let redeemed = loaded2.tick_redemptions(&clock).unwrap();
    assert!(redeemed >= 1);
    assert!(loaded2.winning_value_pending_redemption_pusd() == 0.0);
    assert!(loaded2.free_balance() > inv.free_balance());

    let _ = std::fs::remove_file(&path);
}

#[test]
fn paper_inventory_unsupported_schema_is_backed_up_and_starts_fresh() {
    use lag_arb_rs::risk::inventory::InventoryTracker;

    let path = tmp_path("paper_inventory_bad");
    // Write a payload with an unsupported version.
    let bad = r#"{ "version": 999, "v1": null }"#;
    std::fs::write(&path, bad).unwrap();

    let loaded = inventory_persist::load_inventory_or_backup_and_fresh(&path);
    assert!(loaded.is_none(), "should start fresh on unsupported schema");

    // Backup must exist.
    let parent = path.parent().unwrap();
    let fname = path.file_name().unwrap().to_string_lossy().to_string();
    let mut found_bak = false;
    if let Ok(rd) = std::fs::read_dir(parent) {
        for ent in rd.flatten() {
            let n = ent.file_name().to_string_lossy().to_string();
            if n.starts_with(&format!("{fname}.bak.")) {
                found_bak = true;
                let _ = std::fs::remove_file(ent.path());
            }
        }
    }
    assert!(found_bak, "expected .bak.<unix_ts> file to be created");

    // Clean up (original file should have been renamed away).
    let _ = std::fs::remove_file(&path);

    // Sanity: constructing fresh inventory still works.
    let _fresh = InventoryTracker::new_with_free_balance(100.0);
}

#[test]
fn walk_book_partial_fill_uses_vwap_and_refunds_leftover() {
    let mut clock = ManualClock::new(5_000_000);
    let mut eng = Phase4PaperEngine::new(100.0, 4.0);
    let slug = "btc-updown-5m-1700000000";
    let slug_ts = Some(1_700_000_000);
    let kline_start_ms = (1_700_000_000_u64) * 1000;

    let asks_up = [lvl(0.49, 2.0), lvl(0.55, 100.0)];
    let asks_dn = [lvl(0.49, 100.0)];

    let s = spot(3.0, 100.0, 100.03, kline_start_ms, clock.now_ms());
    let a_up = ask(UpDownSide::Up, 0.49, "up", clock.now_ms());
    let a_dn = ask(UpDownSide::Down, 0.49, "dn", clock.now_ms());

    assert!(eng
        .on_tick(
            slug,
            slug_ts,
            &s,
            Some(&a_up),
            Some(&a_dn),
            &asks_up,
            &asks_dn,
            220,
            clock.now_ms(),
            &clock,
        )
        .unwrap());

    let lot = eng.inventory().lots_for_market(slug).pop().expect("lot");
    assert!(
        (lot.cost_basis_pusd - 0.98).abs() < 1e-6,
        "spent $0.98 on first level"
    );
    // Gross ≈2 shares; Crypto fee-in-shares slightly reduces net.
    assert!(lot.net_shares > 1.90 && lot.net_shares < 2.0);
}

#[test]
fn walk_book_respects_limit_price_does_not_eat_higher_levels() {
    let mut clock = ManualClock::new(6_000_000);
    let mut eng = Phase4PaperEngine::new(100.0, 4.0);
    let slug = "btc-updown-5m-1700000000";
    let slug_ts = Some(1_700_000_000);
    let kline_start_ms = (1_700_000_000_u64) * 1000;

    let asks_up = [lvl(0.49, 2.0), lvl(0.55, 100.0)];
    let asks_dn = [lvl(0.49, 100.0)];

    let s = spot(3.0, 100.0, 100.03, kline_start_ms, clock.now_ms());
    let a_up = ask(UpDownSide::Up, 0.49, "up", clock.now_ms());
    let a_dn = ask(UpDownSide::Down, 0.49, "dn", clock.now_ms());

    assert!(eng
        .on_tick(
            slug,
            slug_ts,
            &s,
            Some(&a_up),
            Some(&a_dn),
            &asks_up,
            &asks_dn,
            220,
            clock.now_ms(),
            &clock,
        )
        .unwrap());

    let lot = eng.inventory().lots_for_market(slug).pop().expect("lot");
    assert!(
        (lot.entry_price - 0.49).abs() < 1e-9,
        "VWAP stays at first level when limited"
    );
}

#[test]
fn resolution_uses_closed_candle_not_cached_spot() {
    let mut clock = ManualClock::new(7_000_000);
    let mut eng = Phase4PaperEngine::new(50.0, 4.0);
    let slug = "btc-updown-5m-1700000000";
    let slug_ts = Some(1_700_000_000);
    let kline_start_ms = (1_700_000_000_u64) * 1000;

    let asks = [lvl(0.49, 100.0)];
    let s = spot(5.0, 100.0, 100.05, kline_start_ms, clock.now_ms());
    let a_up = ask(UpDownSide::Up, 0.49, "up", clock.now_ms());
    let a_dn = ask(UpDownSide::Down, 0.49, "dn", clock.now_ms());
    assert!(eng
        .on_tick(
            slug,
            slug_ts,
            &s,
            Some(&a_up),
            Some(&a_dn),
            &asks,
            &asks,
            220,
            clock.now_ms(),
            &clock,
        )
        .unwrap());

    // Candle settles DOWN (close < open) while spot drift might still look "up".
    eng.resolve_from_closed_candle(slug, "next-slug", 100.0, 99.0, &clock)
        .unwrap();
    assert!(eng.inventory().lots_for_market(slug).is_empty());
    clock.advance_ms(4_000);
    let _ = eng.tick_redemptions(&clock).unwrap();
    assert!(eng.inventory().realized_pnl_pusd() < 0.0);
}

#[test]
fn loser_lot_purged_from_held_lots_after_resolution() {
    let mut clock = ManualClock::new(8_000_000);
    let mut eng = Phase4PaperEngine::new(50.0, 4.0);
    let slug = "btc-updown-5m-1700000000";
    let slug_ts = Some(1_700_000_000);
    let kline_start_ms = (1_700_000_000_u64) * 1000;

    let asks = [lvl(0.49, 100.0)];
    let s = spot(5.0, 100.0, 100.05, kline_start_ms, clock.now_ms());
    let a_up = ask(UpDownSide::Up, 0.49, "up", clock.now_ms());
    let a_dn = ask(UpDownSide::Down, 0.49, "dn", clock.now_ms());
    assert!(eng
        .on_tick(
            slug,
            slug_ts,
            &s,
            Some(&a_up),
            Some(&a_dn),
            &asks,
            &asks,
            220,
            clock.now_ms(),
            &clock,
        )
        .unwrap());

    assert_eq!(eng.inventory().held_lots().len(), 1);
    eng.resolve_from_closed_candle(slug, "next", 100.0, 99.0, &clock).unwrap();
    assert!(eng.inventory().held_lots().is_empty());
}

/// Winning redemption credits `free_pusd` so capital-scaled `max_buys_per_market` compounds (not stuck at startup budget).
#[test]
fn redemption_credits_free_and_scales_max_buys_per_market() {
    use lag_arb_rs::risk::inventory::InventoryTracker;
    use lag_arb_rs::strategy::max_buys_per_market;

    let mut clock = ManualClock::new(1_000_000);
    let mut inv = InventoryTracker::new_with_free_balance(100.0);
    let slug = "btc-updown-5m-1700000000";

    inv.commit_partial_fill(
        4.0,
        4.0,
        8.0,
        0.0,
        0.50,
        slug,
        Side::Up,
        "tok".to_string(),
        &clock,
    )
    .unwrap();
    assert!((inv.free_balance() - 96.0).abs() < 1e-6);

    inv.mark_market_resolved(
        slug,
        Side::Up,
        &clock,
        std::time::Duration::from_secs(3),
        None,
        None,
    )
    .unwrap();

    let max_before_redemption = max_buys_per_market(inv.available(), 2.0);

    clock.advance_ms(3_500);
    inv.tick_redemptions(&clock).unwrap();

    assert!(
        (inv.free_balance() - 104.0).abs() < 1e-6,
        "expected $100 - $4 + $8 win = $104 free, got {}",
        inv.free_balance()
    );
    assert!(inv.winning_value_pending_redemption_pusd() < 1e-9);

    let max_after_redemption = max_buys_per_market(inv.available(), 2.0);
    assert!(
        max_after_redemption > max_before_redemption,
        "cap must rise after winnings credit free balance (before={max_before_redemption} after={max_after_redemption})"
    );
}
