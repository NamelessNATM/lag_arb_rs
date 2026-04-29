use std::collections::HashMap;

use super::{MarketInfo, OrderbookLevel, OrderbookSnapshot};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpDownSide {
    Up,
    Down,
}

pub fn token_id_for_side<'a>(market: &'a MarketInfo, side: UpDownSide) -> Option<&'a str> {
    match side {
        UpDownSide::Up => market.up_token(),
        UpDownSide::Down => market.down_token(),
    }
}

pub fn best_ask(snapshot: &OrderbookSnapshot) -> Option<f64> {
    let p = snapshot.asks.first().map(|a| a.price)?;
    if p > 0.0 && p < 1.0 { Some(p) } else { None }
}

pub fn side_for_snapshot(market: &MarketInfo, snapshot: &OrderbookSnapshot) -> Option<UpDownSide> {
    if Some(snapshot.asset_id.as_str()) == market.up_token() {
        Some(UpDownSide::Up)
    } else if Some(snapshot.asset_id.as_str()) == market.down_token() {
        Some(UpDownSide::Down)
    } else {
        None
    }
}

pub fn best_ask_for_side_from_books(
    market: &MarketInfo,
    side: UpDownSide,
    books: &HashMap<String, OrderbookSnapshot>,
) -> Option<f64> {
    let token_id = token_id_for_side(market, side)?;
    let snap = books.get(token_id)?;
    best_ask(snap)
}

/// Result of simulating a FAK BUY walk across ascending asks up to `limit_price`.
#[derive(Debug, Clone, PartialEq)]
pub struct WalkResult {
    /// Volume-weighted average fill price (spent / gross_shares), or 0 if no fill.
    pub vwap_price: f64,
    pub gross_shares: f64,
    pub spent_pusd: f64,
    /// Notional not consumed because liquidity exhausted below/at limit (FAK remainder concept).
    pub leftover_pusd: f64,
    pub levels_consumed: u32,
}

/// Simulate consuming liquidity from ascending asks until `notional_pusd` is spent or exhausted.
///
/// Skips levels with `price > limit_price`. Accumulates shares `min(level.size, remaining_pusd / price)`.
pub fn walk_book_for_fak_buy(
    asks: &[OrderbookLevel],
    limit_price: f64,
    notional_pusd: f64,
) -> WalkResult {
    if notional_pusd <= 0.0 || !(limit_price > 0.0 && limit_price < 1.0) {
        return WalkResult {
            vwap_price: 0.0,
            gross_shares: 0.0,
            spent_pusd: 0.0,
            leftover_pusd: notional_pusd.max(0.0),
            levels_consumed: 0,
        };
    }

    let mut remaining = notional_pusd;
    let mut gross_shares = 0.0;
    let mut spent = 0.0;
    let mut levels_consumed = 0u32;

    for lvl in asks {
        if lvl.price > limit_price + 1e-12 {
            break;
        }
        if lvl.price <= 0.0 || !(lvl.price < 1.0) {
            continue;
        }
        if remaining <= 1e-15 {
            break;
        }
        let max_shares_at_level = remaining / lvl.price;
        let take_shares = lvl.size.min(max_shares_at_level);
        if take_shares <= 0.0 {
            continue;
        }
        let cost = take_shares * lvl.price;
        gross_shares += take_shares;
        spent += cost;
        remaining -= cost;
        levels_consumed = levels_consumed.saturating_add(1);
    }

    let vwap = if gross_shares > 1e-15 {
        spent / gross_shares
    } else {
        0.0
    };

    WalkResult {
        vwap_price: vwap,
        gross_shares,
        spent_pusd: spent,
        leftover_pusd: remaining.max(0.0),
        levels_consumed,
    }
}

#[cfg(test)]
mod walk_tests {
    use super::*;

    fn lvl(price: f64, size: f64) -> OrderbookLevel {
        OrderbookLevel { price, size }
    }

    #[test]
    fn single_level_full_fill() {
        let asks = vec![lvl(0.50, 100.0)];
        let w = walk_book_for_fak_buy(&asks, 0.50, 4.0);
        assert!((w.spent_pusd - 4.0).abs() < 1e-9);
        assert!((w.gross_shares - 8.0).abs() < 1e-9);
        assert!((w.vwap_price - 0.50).abs() < 1e-9);
        assert!((w.leftover_pusd).abs() < 1e-9);
        assert_eq!(w.levels_consumed, 1);
    }

    #[test]
    fn two_level_partial_walk_and_leftover() {
        let asks = vec![lvl(0.50, 2.0), lvl(0.55, 100.0)];
        let w = walk_book_for_fak_buy(&asks, 0.50, 4.0);
        assert!((w.spent_pusd - 1.0).abs() < 1e-9, "spent={}", w.spent_pusd);
        assert!((w.gross_shares - 2.0).abs() < 1e-9);
        assert!((w.leftover_pusd - 3.0).abs() < 1e-9);
        assert_eq!(w.levels_consumed, 1);
    }

    #[test]
    fn respects_limit_price_no_second_level() {
        let asks = vec![lvl(0.50, 2.0), lvl(0.55, 100.0)];
        let w = walk_book_for_fak_buy(&asks, 0.50, 100.0);
        assert_eq!(w.levels_consumed, 1);
        assert!((w.leftover_pusd - 99.0).abs() < 1e-6);
    }

    #[test]
    fn empty_book_returns_leftover() {
        let w = walk_book_for_fak_buy(&[], 0.50, 4.0);
        assert_eq!(w.gross_shares, 0.0);
        assert!((w.leftover_pusd - 4.0).abs() < 1e-9);
    }
}

