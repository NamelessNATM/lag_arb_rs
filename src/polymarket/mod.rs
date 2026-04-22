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
pub mod pricing;
pub mod ws;
pub mod market_manager;

pub use gamma::{try_resolved_up_down, GammaClient, GammaMarket};
pub use clob::{ClobClient, ClobError, OrderBookResponse, OrderResponse};
pub use pricing::round_to_tick;
pub use ws::{
    MarketWebSocket, OrderbookLevel, OrderbookSnapshot, ParsedEvent, ParsedPriceChange,
};
pub use market_manager::{MarketDuration, MarketInfo, MarketManager};
