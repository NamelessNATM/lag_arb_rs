use std::{collections::HashMap, time::Duration};

use anyhow::{anyhow, Result};
use chrono::{Timelike, Utc};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};

/// JSON value returned by the Gamma markets API.
///
/// We keep this loosely typed so new fields added by Polymarket
/// do not break deserialization.
pub type GammaMarket = Value;

/// Client for Polymarket's Gamma API (market discovery).
///
/// Only the endpoints needed for 5‑ and 15‑minute Up/Down markets are implemented.
#[derive(Clone, Debug)]
pub struct GammaClient {
    client: Client,
    host: String,
    timeout: Duration,
}

impl GammaClient {
    /// Default Gamma API host.
    pub const DEFAULT_HOST: &'static str = "https://gamma-api.polymarket.com";

    /// Create a new client with optional custom host and timeout in seconds.
    pub fn new(host: Option<String>, timeout_secs: Option<u64>) -> Result<Self> {
        let host = host.unwrap_or_else(|| Self::DEFAULT_HOST.to_string());
        let host = host.trim_end_matches('/').to_string();
        if host.is_empty() {
            return Err(anyhow!("Gamma host must not be empty"));
        }

        let timeout = Duration::from_secs(timeout_secs.unwrap_or(10));
        let client = Client::builder()
            .timeout(timeout)
            .tcp_nodelay(true)
            .build()
            .map_err(|e| anyhow!("failed to build Gamma HTTP client: {e}"))?;

        Ok(Self {
            client,
            host,
            timeout,
        })
    }

    /// Convenience constructor using the default host and a 10s timeout.
    pub fn new_default() -> Result<Self> {
        Self::new(None, None)
    }

    /// Fetch a single market by slug, e.g. `eth-updown-15m-1766671200`.
    ///
    /// Returns `Ok(None)` on 404, or `Err` for transport / decode errors.
    pub async fn get_market_by_slug(&self, slug: &str) -> Result<Option<GammaMarket>> {
        let url = format!("{}/markets/slug/{}", self.host, slug);
        let resp = self.client.get(&url).send().await.map_err(|e| {
            anyhow!("Gamma GET {url} failed: {e}")
        })?;

        match resp.status() {
            StatusCode::OK => {
                let market = resp
                    .json::<GammaMarket>()
                    .await
                    .map_err(|e| anyhow!("failed to decode Gamma market JSON: {e}"))?;
                Ok(Some(market))
            }
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(anyhow!("Gamma GET {url} returned unexpected status {status}")),
        }
    }

    /// Get the currently active 15‑minute Up/Down market for a coin.
    ///
    /// Slug format matches the Python client: `{coin}-updown-15m-{unix_ts}` where
    /// `unix_ts` is the start of a 15‑minute window in UTC.
    ///
    /// The search order is:
    /// 1. Current window
    /// 2. Next window (in case current just rolled)
    /// 3. Previous window (if still accepting orders)
    pub async fn get_current_15m_market(&self, coin: &str) -> Result<Option<GammaMarket>> {
        let prefix = coin_slug_prefix(coin)?;
        let current_ts = current_window_start_ts();

        // Current window
        if let Some(market) = self
            .try_window(&prefix, current_ts)
            .await?
        {
            return Ok(Some(market));
        }

        // Next window (current just ended)
        if let Some(market) = self
            .try_window(&prefix, current_ts + 900)
            .await?
        {
            return Ok(Some(market));
        }

        // Previous window (might still be active)
        if let Some(market) = self
            .try_window(&prefix, current_ts - 900)
            .await?
        {
            return Ok(Some(market));
        }

        Ok(None)
    }

    /// Get the currently active 5‑minute Up/Down market for a coin.
    ///
    /// Slug format: `{coin}-updown-5m-{unix_ts}` where `unix_ts` is the start of a
    /// 5‑minute window in UTC.
    ///
    /// The search order is:
    /// 1. Current window
    /// 2. Next window (in case current just rolled)
    /// 3. Previous window (if still accepting orders)
    pub async fn get_current_5m_market(&self, coin: &str) -> Result<Option<GammaMarket>> {
        let prefix = coin_slug_prefix_5m(coin)?;
        let current_ts = current_5m_window_start_ts();

        if let Some(market) = self.try_window(&prefix, current_ts).await? {
            return Ok(Some(market));
        }

        if let Some(market) = self
            .try_window(&prefix, current_ts + 300)
            .await?
        {
            return Ok(Some(market));
        }

        if let Some(market) = self
            .try_window(&prefix, current_ts - 300)
            .await?
        {
            return Ok(Some(market));
        }

        Ok(None)
    }

    /// Prefer the **next** 5-minute window (`current_ts + 300`), then current, then previous.
    ///
    /// Used by tooling that wants the upcoming market slug when Gamma already lists it.
    pub async fn get_upcoming_5m_market(&self, coin: &str) -> Result<Option<GammaMarket>> {
        let prefix = coin_slug_prefix_5m(coin)?;
        let current_ts = current_5m_window_start_ts();

        if let Some(market) = self.try_window(&prefix, current_ts + 300).await? {
            return Ok(Some(market));
        }
        if let Some(market) = self.try_window(&prefix, current_ts).await? {
            return Ok(Some(market));
        }
        if let Some(market) = self
            .try_window(&prefix, current_ts - 300)
            .await?
        {
            return Ok(Some(market));
        }

        Ok(None)
    }

    async fn try_window(&self, prefix: &str, ts: i64) -> Result<Option<GammaMarket>> {
        let slug = format!("{prefix}-{ts}");
        if let Some(market) = self.get_market_by_slug(&slug).await? {
            let accepting = market
                .get("acceptingOrders")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if accepting {
                return Ok(Some(market));
            }
        }
        Ok(None)
    }

    /// Extract `"up"` / `"down"` token IDs from a Gamma market JSON object.
    ///
    /// The `clobTokenIds` and `outcomes` fields may be JSON strings or arrays;
    /// this helper normalizes both forms and returns lower‑cased outcome keys.
    pub fn parse_token_ids(market: &GammaMarket) -> Result<HashMap<String, String>> {
        let clob_field = market.get("clobTokenIds").cloned().unwrap_or_else(|| json!([]));
        let mut token_values = normalize_json_field(clob_field)
            .ok_or_else(|| anyhow!("Gamma market missing clobTokenIds"))?;

        let outcomes_field = market
            .get("outcomes")
            .cloned()
            .unwrap_or_else(|| json!(["Up", "Down"]));
        let outcomes = normalize_json_field(outcomes_field)
            .ok_or_else(|| anyhow!("Gamma market has invalid outcomes field"))?;

        let mut out = HashMap::new();
        for (i, outcome) in outcomes.into_iter().enumerate() {
            if i >= token_values.len() {
                break;
            }
            let label = outcome.as_str().unwrap_or_default().to_lowercase();
            if label.is_empty() {
                continue;
            }
            let token = token_values
                .get(i)
                .map(|v| {
                    v.as_str()
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| v.to_string())
                })
                .unwrap_or_default();
            if !token.is_empty() {
                out.insert(label, token);
            }
        }
        Ok(out)
    }
}

fn coin_slug_prefix(coin: &str) -> Result<String> {
    let c = coin.to_uppercase();
    let slug = match c.as_str() {
        "BTC" => "btc-updown-15m",
        "ETH" => "eth-updown-15m",
        "SOL" => "sol-updown-15m",
        "XRP" => "xrp-updown-15m",
        _ => {
            return Err(anyhow!(
                "Unsupported coin: {coin}. Use one of BTC, ETH, SOL, XRP"
            ))
        }
    };
    Ok(slug.to_string())
}

fn coin_slug_prefix_5m(coin: &str) -> Result<String> {
    let c = coin.to_uppercase();
    let slug = match c.as_str() {
        "BTC" => "btc-updown-5m",
        "ETH" => "eth-updown-5m",
        "SOL" => "sol-updown-5m",
        "XRP" => "xrp-updown-5m",
        _ => {
            return Err(anyhow!(
                "Unsupported coin: {coin}. Use one of BTC, ETH, SOL, XRP"
            ))
        }
    };
    Ok(slug.to_string())
}

fn current_window_start_ts() -> i64 {
    let now = Utc::now();
    let minute_block = (now.minute() / 15) * 15;
    let window = now
        .with_minute(minute_block)
        .and_then(|dt| dt.with_second(0))
        .and_then(|dt| dt.with_nanosecond(0))
        .unwrap_or_else(|| now);
    window.timestamp()
}

fn current_5m_window_start_ts() -> i64 {
    let now = Utc::now();
    let minute_block = (now.minute() / 5) * 5;
    let window = now
        .with_minute(minute_block)
        .and_then(|dt| dt.with_second(0))
        .and_then(|dt| dt.with_nanosecond(0))
        .unwrap_or_else(|| now);
    window.timestamp()
}

fn normalize_json_field(value: Value) -> Option<Vec<Value>> {
    match value {
        Value::String(s) => serde_json::from_str::<Vec<Value>>(&s).ok(),
        Value::Array(arr) => Some(arr),
        _ => None,
    }
}

fn json_value_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// When Gamma reports the market as closed and `outcomePrices` show a settled binary Up/Down result,
/// returns `"Up"` or `"Down"`. Otherwise `None` (still trading, ambiguous prices, or missing fields).
pub fn try_resolved_up_down(market: &GammaMarket) -> Option<&'static str> {
    if market.get("closed").and_then(|v| v.as_bool()) != Some(true) {
        return None;
    }
    let prices_field = market.get("outcomePrices")?.clone();
    let arr = normalize_json_field(prices_field)?;
    if arr.len() < 2 {
        return None;
    }
    let first = json_value_as_f64(arr.get(0)?)?;
    let second = json_value_as_f64(arr.get(1)?)?;
    if first >= 0.999 && second < 0.01 {
        return Some("Up");
    }
    if second >= 0.999 && first < 0.01 {
        return Some("Down");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slug_prefixes_match_python_client() {
        assert_eq!(coin_slug_prefix("eth").unwrap(), "eth-updown-15m");
        assert_eq!(coin_slug_prefix("ETH").unwrap(), "eth-updown-15m");
        assert_eq!(coin_slug_prefix("btc").unwrap(), "btc-updown-15m");
        assert!(coin_slug_prefix("DOGE").is_err());
    }

    #[test]
    fn slug_prefixes_5m() {
        assert_eq!(coin_slug_prefix_5m("eth").unwrap(), "eth-updown-5m");
        assert_eq!(coin_slug_prefix_5m("ETH").unwrap(), "eth-updown-5m");
        assert_eq!(coin_slug_prefix_5m("btc").unwrap(), "btc-updown-5m");
        assert_eq!(coin_slug_prefix_5m("sol").unwrap(), "sol-updown-5m");
        assert_eq!(coin_slug_prefix_5m("xrp").unwrap(), "xrp-updown-5m");
        assert!(coin_slug_prefix_5m("DOGE").is_err());
    }

    #[test]
    fn current_window_is_multiple_of_15_minutes() {
        let ts = current_window_start_ts();
        let dt = chrono::DateTime::<Utc>::from_timestamp(ts, 0).unwrap();
        assert_eq!(dt.minute() % 15, 0);
        assert_eq!(dt.second(), 0);
    }

    #[test]
    fn current_5m_window_is_multiple_of_5_minutes() {
        let ts = current_5m_window_start_ts();
        let dt = chrono::DateTime::<Utc>::from_timestamp(ts, 0).unwrap();
        assert_eq!(dt.minute() % 5, 0);
        assert_eq!(dt.second(), 0);
    }

    #[test]
    fn parse_token_ids_from_stringified_json() {
        let market = json!({
            "slug": "eth-updown-15m-1700000000",
            "clobTokenIds": "[\"123\",\"456\"]",
            "outcomes": "[\"Up\",\"Down\"]",
            "acceptingOrders": true
        });

        let ids = GammaClient::parse_token_ids(&market).expect("parse");
        assert_eq!(ids.get("up").unwrap(), "123");
        assert_eq!(ids.get("down").unwrap(), "456");
    }

    #[test]
    fn parse_token_ids_from_arrays() {
        let market = json!({
            "slug": "eth-updown-15m-1700000000",
            "clobTokenIds": ["111","222"],
            "outcomes": ["Up","Down"],
            "acceptingOrders": true
        });

        let ids = GammaClient::parse_token_ids(&market).expect("parse");
        assert_eq!(ids.get("up").unwrap(), "111");
        assert_eq!(ids.get("down").unwrap(), "222");
    }

    #[test]
    fn try_resolved_up_down_from_stringified_outcome_prices() {
        let market = json!({
            "closed": true,
            "outcomePrices": "[\"1\",\"0\"]"
        });
        assert_eq!(try_resolved_up_down(&market), Some("Up"));

        let market_down = json!({
            "closed": true,
            "outcomePrices": "[\"0\",\"1\"]"
        });
        assert_eq!(try_resolved_up_down(&market_down), Some("Down"));
    }

    #[test]
    fn try_resolved_up_down_unresolved_or_open() {
        let open = json!({
            "closed": false,
            "outcomePrices": "[\"1\",\"0\"]"
        });
        assert_eq!(try_resolved_up_down(&open), None);

        let ambiguous = json!({
            "closed": true,
            "outcomePrices": "[\"0.5\",\"0.5\"]"
        });
        assert_eq!(try_resolved_up_down(&ambiguous), None);
    }
}

