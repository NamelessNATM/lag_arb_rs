//! Lightweight stub CLOB client for Polymarket REST API.
//!
//! This is a minimal Rust counterpart used only for order sizing metadata in
//! the lag‑arb strategy. It mirrors just enough of the interface expected by
//! `strategy.rs`:
//! - `ClobClient` type with async `get_order_book`
//! - Error type `ClobError`
//! - `OrderBookResponse` struct with `tick_size_or_default`
//!
//! Actual order placement is delegated to the Python client; the Rust bot uses
//! this client only for book metadata and type compatibility.

use anyhow::Result;

/// Error type for CLOB operations.
#[derive(Debug, thiserror::Error)]
pub enum ClobError {
    #[error("CLOB request failed: {0}")]
    RequestFailed(String),
}

/// Minimal order book metadata response used for tick size handling.
#[derive(Debug, Clone)]
pub struct OrderBookResponse {
    tick_size: Option<String>,
}

impl OrderBookResponse {
    /// Construct a response with an optional tick size.
    pub fn new(tick_size: Option<String>) -> Self {
        Self { tick_size }
    }

    /// Return the tick size string if present, otherwise a safe default.
    pub fn tick_size_or_default(&self) -> String {
        self.tick_size.clone().unwrap_or_else(|| "0.01".to_string())
    }
}

/// Placeholder for a full CLOB REST client.
///
/// For now we only expose `get_order_book` so that the strategy can compute a
/// rounded limit price. The implementation returns a default `OrderBookResponse`
/// without hitting the network.
#[derive(Clone, Debug)]
pub struct ClobClient;

impl ClobClient {
    /// Create a new stub client.
    pub fn new_stub() -> Self {
        Self
    }

    /// Fetch order book metadata for a given token.
    ///
    /// The current implementation is a stub that always returns a default
    /// `OrderBookResponse` with no explicit tick size.
    pub async fn get_order_book(&self, _token_id: &str) -> Result<OrderBookResponse, ClobError> {
        Ok(OrderBookResponse::new(None))
    }

    /// Placeholder for place_order; not used in this Rust stub.
    pub async fn place_order<T>(
        &self,
        _signer: &T,
        _nonce: u64,
        _payload: &impl serde::Serialize,
    ) -> Result<(), ClobError> {
        Err(ClobError::RequestFailed(
            "place_order not implemented in Rust stub".to_string(),
        ))
    }
}

/// Placeholder for a full order response; not currently used.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct OrderResponse;

