//! CLOB price helpers shared by strategies.

use super::clob::OrderBookResponse;

/// Round a price to the nearest tick from order book metadata.
pub fn round_to_tick(price: f64, book_meta: &OrderBookResponse) -> f64 {
    let tick_str = book_meta.tick_size_or_default();
    let tick: f64 = match tick_str.parse::<f64>() {
        Ok(t) if t > 0.0 => t,
        _ => return price,
    };
    (price / tick).round() * tick
}
