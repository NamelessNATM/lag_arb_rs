//! Polymarket CLOB integration: signing, REST client, WebSocket, Gamma.
//!
//! This module groups all Polymarket‑specific components used by the
//! Binance‑Polymarket lag arbitrage bot:
//! - `gamma`: market discovery via Gamma API
//! - `ws`: real‑time CLOB market WebSocket (order book snapshots)
//! - `clob`: REST client for placing/cancelling orders
//! - `signer`: EIP‑712 / EIP‑191 signing

pub mod signer;
pub mod gamma;
pub mod clob;
pub mod live_clob;
pub mod book_helpers;
pub mod pricing;
pub mod ws;
pub mod market_manager;

pub use gamma::{try_resolved_up_down, GammaClient, GammaMarket};
pub use clob::{ClobClient, ClobError, OrderBookResponse};
pub use live_clob::{ApiCreds, LiveClob};
pub use book_helpers::{
    best_ask, best_ask_for_side_from_books, side_for_snapshot, token_id_for_side, walk_book_for_fak_buy,
    WalkResult, UpDownSide,
};
pub use pricing::round_to_tick;
pub use ws::{
    MarketWebSocket, OrderbookLevel, OrderbookSnapshot, ParsedEvent, ParsedPriceChange,
};
pub use market_manager::{MarketDuration, MarketInfo, MarketManager};
