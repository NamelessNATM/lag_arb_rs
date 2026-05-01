//! Lightweight CLOB metadata client for Polymarket REST API (v2).
//!
//! Used by the strategy only for read-only order-book metadata (tick size,
//! neg-risk flag). Live order placement lives in [`super::live_clob::LiveClob`]
//! and is routed through the BUY-only execution choke point in
//! `crate::execution::order_intent::execute_intent`.

use std::env;

use serde_json::Value;

fn parse_json_number(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
}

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
    neg_risk: Option<bool>,
    /// Minimum order size in **shares** when returned by `/book`; [`None`] if absent (caller must reject in paper).
    pub min_order_size: Option<f64>,
}

impl OrderBookResponse {
    pub fn new(
        tick_size: Option<String>,
        neg_risk: Option<bool>,
        min_order_size: Option<f64>,
    ) -> Self {
        Self {
            tick_size,
            neg_risk,
            min_order_size,
        }
    }

    /// Return the tick size string if present, otherwise a safe default.
    pub fn tick_size_or_default(&self) -> String {
        self.tick_size.clone().unwrap_or_else(|| "0.01".to_string())
    }

    #[allow(dead_code)]
    pub fn neg_risk_or_default(&self) -> bool {
        self.neg_risk.unwrap_or(false)
    }
}

#[derive(Clone, Debug)]
pub struct ClobClient {
    http: reqwest::Client,
    host: String,
}

impl ClobClient {
    /// Construct a metadata client using `POLY_CLOB_HOST` (or mainnet default).
    pub fn new_stub() -> Self {
        let host = env::var("POLY_CLOB_HOST").unwrap_or_else(|_| "https://clob.polymarket.com".to_string());
        Self::new(host).unwrap_or_else(|_| Self {
            http: reqwest::Client::builder()
                .tcp_nodelay(true)
                .build()
                .unwrap_or_default(),
            host: "https://clob.polymarket.com".to_string(),
        })
    }

    pub fn new(host: String) -> Result<Self, ClobError> {
        let host = host.trim().trim_end_matches('/').to_string();
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(15))
            .tcp_nodelay(true)
            .build()
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?;
        Ok(Self { http, host })
    }

    /// Fetch order book metadata for a given token (tick size, optional min size from `/book`).
    pub async fn get_order_book(
        &self,
        token_id: &str,
    ) -> Result<OrderBookResponse, ClobError> {
        let tick = self
            .get_tick_size(token_id)
            .await
            .map(Some)
            .unwrap_or(None);
        let neg_risk = self.get_neg_risk(token_id).await.ok();
        let min_order_size = self.get_book_min_order_size(token_id).await.ok().flatten();
        Ok(OrderBookResponse::new(tick, neg_risk, min_order_size))
    }

    async fn get_book_min_order_size(&self, token_id: &str) -> Result<Option<f64>, ClobError> {
        let url = format!("{}/book?token_id={}", self.host, token_id);
        let v: Value = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?
            .error_for_status()
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?
            .json()
            .await
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?;

        let mos = v.get("min_order_size").and_then(parse_json_number);
        Ok(mos)
    }

    async fn get_tick_size(&self, token_id: &str) -> Result<String, ClobError> {
        let url = format!("{}/tick-size?token_id={}", self.host, token_id);
        let v: Value = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?
            .error_for_status()
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?
            .json()
            .await
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?;
        Ok(v.get("minimum_tick_size")
            .and_then(|x| x.as_str())
            .unwrap_or("0.01")
            .to_string())
    }

    async fn get_neg_risk(&self, token_id: &str) -> Result<bool, ClobError> {
        let url = format!("{}/neg-risk?token_id={}", self.host, token_id);
        let v: Value = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?
            .error_for_status()
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?
            .json()
            .await
            .map_err(|e| ClobError::RequestFailed(e.to_string()))?;
        Ok(v.get("neg_risk").and_then(|x| x.as_bool()).unwrap_or(false))
    }
}

