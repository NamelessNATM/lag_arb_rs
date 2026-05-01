//! Live Polymarket CLOB helpers: L2 auth, orders, user WS.
//!
//! Extracted from `src/bin/latency_test/clob.rs` so production and tooling can share one
//! canonical implementation (avoid protocol drift).

use std::collections::HashMap;
use std::env;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use alloy::primitives::{Address, B256, U256};
use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::{STANDARD, URL_SAFE};
use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use rand::Rng;
use reqwest::header::{HeaderMap, HeaderValue};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::Sha256;
use thiserror::Error;
use tokio::sync::{Mutex, RwLock};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use super::signer::{ExchangeOrder, OrderSigner};

type HmacSha256 = Hmac<Sha256>;

/// Typed error returned by [`LiveClob::post_limit_buy_with_opts`].
///
/// Lets the caller (e.g. `execute_intent`) decide whether a failure is
/// retryable, indicates a credentials problem, or is a hard rejection.
#[derive(Debug, Error)]
pub enum ClobSubmitError {
    /// HTTP 401/403. Credentials problem; do not retry.
    #[error("auth failed: {0}")]
    Auth(String),
    /// HTTP 4xx (other than 401/403/429): order rejected. Do not retry.
    #[error("rejected: {0}")]
    Rejected(String),
    /// HTTP 429/5xx or connect errors. The in-`LiveClob` retry budget was
    /// exhausted; surfaced so the strategy can skip this signal.
    #[error("transient (after retries): {0}")]
    Transient(String),
    /// Local errors before we get an HTTP response (sign, serialize, parse).
    #[error("network/local: {0}")]
    Network(String),
}

/// HTTP retry policy for [`LiveClob::post_limit_buy_with_opts`]: backoffs (ms)
/// for each retry attempt **after** the initial submit. Length = number of
/// retries; total HTTP attempts = `1 + RETRY_BACKOFFS_MS.len()`.
const RETRY_BACKOFFS_MS: [u64; 2] = [100, 300];
/// Cache lifetime for token metadata preflight (`tick-size`, `neg-risk`).
const TOKEN_META_TTL_MS: u128 = 300_000; // 5 minutes

const USER_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";

/// Polymarket v2 immediate execution against resting liquidity (Fill-And-Kill).
pub const FAK_ORDER_TYPE: &str = "FAK";

// CLOB V2 exchange contracts (see https://docs.polymarket.com/v2-migration).
const EXCHANGE_MAINNET: &str = "0xE111180000d2663C0091e4f400237545B87B996B";
const EXCHANGE_NEG_RISK_MAINNET: &str = "0xe2222d279d744050d28e00520010520000310F59";

#[derive(Debug, Clone)]
pub struct ApiCreds {
    pub api_key: String,
    pub api_secret: String,
    pub passphrase: String,
}

#[derive(Debug, Deserialize)]
struct DeriveApiKeyResponse {
    #[serde(rename = "apiKey")]
    api_key: String,
    secret: String,
    passphrase: String,
}

#[derive(Debug, Clone)]
struct TokenMetaCacheEntry {
    tick_size: String,
    neg_risk: bool,
    fetched_at_ms: u128,
}

pub struct LiveClob {
    http: reqwest::Client,
    host: String,
    chain_id: u64,
    signer: OrderSigner,
    maker: Address,
    signature_type: u8,
    builder_code: B256,
    creds: ApiCreds,
    order_onchain_nonce: AtomicU64,
    token_meta_cache: RwLock<HashMap<String, TokenMetaCacheEntry>>,
}

impl LiveClob {
    pub fn api_creds(&self) -> ApiCreds {
        self.creds.clone()
    }

    pub async fn new(
        private_key_hex: &str,
        safe_address: &str,
        clob_host: &str,
        chain_id: u64,
        signature_type: u8,
    ) -> Result<Self> {
        let host = clob_host.trim().trim_end_matches('/').to_string();
        let signer = OrderSigner::new(private_key_hex).map_err(|e| anyhow!("{e}"))?;
        let maker = Address::from_str(safe_address).context("POLY_SAFE_ADDRESS parse")?;
        let builder_code = read_builder_code_env().context("POLY_BUILDER_CODE")?;
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .tcp_nodelay(true)
            .pool_idle_timeout(None)
            .pool_max_idle_per_host(4)
            .build()?;

        let creds = derive_api_key(&http, &host, &signer).await?;

        Ok(Self {
            http,
            host,
            chain_id,
            signer,
            maker,
            signature_type,
            builder_code,
            creds,
            order_onchain_nonce: AtomicU64::new(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(1),
            ),
            token_meta_cache: RwLock::new(HashMap::new()),
        })
    }

    pub fn signer_address_hex(&self) -> String {
        format!("{:#x}", self.signer.address)
    }

    /// Background heartbeat (required so the CLOB does not cancel all open orders).
    pub fn spawn_heartbeat(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let mut hb: Option<String> = None;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                match this.post_heartbeat(hb.as_deref()).await {
                    Ok(Some(id)) => hb = Some(id),
                    Ok(None) => {}
                    Err(e) => eprintln!("live_clob: heartbeat error: {e}"),
                }
            }
        })
    }

    async fn post_heartbeat(&self, heartbeat_id: Option<&str>) -> Result<Option<String>> {
        let body = json!({ "heartbeat_id": heartbeat_id.unwrap_or("") });
        let serialized = serde_json::to_string(&body)?;
        let path = "/v1/heartbeats";
        let url = format!("{}{}", self.host, path);
        let headers = self.l2_headers("POST", path, &serialized)?;
        let resp = self
            .http
            .post(&url)
            .headers(headers)
            .body(serialized)
            .send()
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let t = resp.text().await.unwrap_or_default();
            anyhow::bail!("heartbeat HTTP {}: {}", status, t);
        }
        let v: Value = resp.json().await?;
        Ok(v.get("heartbeat_id")
            .and_then(|x| x.as_str())
            .map(|s| s.to_string()))
    }

    pub async fn get_tick_size(&self, token_id: &str) -> Result<String> {
        let url = format!("{}/tick-size?token_id={}", self.host, token_id);
        let v: Value = self.http.get(&url).send().await?.error_for_status()?.json().await?;
        Ok(v.get("minimum_tick_size")
            .and_then(|x| x.as_str())
            .unwrap_or("0.01")
            .to_string())
    }

    pub async fn get_neg_risk(&self, token_id: &str) -> Result<bool> {
        let url = format!("{}/neg-risk?token_id={}", self.host, token_id);
        let v: Value = self.http.get(&url).send().await?.error_for_status()?.json().await?;
        Ok(v.get("neg_risk").and_then(|x| x.as_bool()).unwrap_or(false))
    }

    async fn get_token_meta_cached(&self, token_id: &str) -> Result<(String, bool), ClobSubmitError> {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        {
            let guard = self.token_meta_cache.read().await;
            if let Some(entry) = guard.get(token_id) {
                let age_ms = now_ms.saturating_sub(entry.fetched_at_ms);
                if age_ms <= TOKEN_META_TTL_MS {
                    return Ok((entry.tick_size.clone(), entry.neg_risk));
                }
            }
        }

        let (tick_size, neg_risk) = tokio::try_join!(self.get_tick_size(token_id), self.get_neg_risk(token_id))
            .map_err(|e| ClobSubmitError::Network(format!("token preflight: {e}")))?;

        let mut guard = self.token_meta_cache.write().await;
        guard.insert(
            token_id.to_string(),
            TokenMetaCacheEntry {
                tick_size: tick_size.clone(),
                neg_risk,
                fetched_at_ms: now_ms,
            },
        );

        Ok((tick_size, neg_risk))
    }

    /// Pre-warm the token metadata cache for `token_id` (tick size + neg-risk).
    /// Intended to be called fire-and-forget on market rotation so the first order
    /// of a new cycle does not pay the ~20ms preflight cost on the critical path.
    /// Errors are silently discarded — a cache miss at order time is handled gracefully.
    pub async fn prefetch_token_meta(&self, token_id: String) {
        let _ = self.get_token_meta_cached(&token_id).await;
    }

    /// GTC limit buy with `postOnly = false`. Returns REST `orderID` on success.
    pub async fn post_limit_buy(
        &self,
        token_id: &str,
        price: f64,
        size_shares: f64,
    ) -> Result<String, ClobSubmitError> {
        Ok(self
            .post_limit_buy_with_opts(token_id, price, size_shares, false)
            .await?
            .0)
    }

    /// FAK limit buy (taker-style: fill what you can at `price`, cancel remainder). Returns `(order_id, http_rtt_ms)`.
    pub async fn post_fak_limit_buy(
        &self,
        token_id: &str,
        price: f64,
        size_shares: f64,
    ) -> Result<(String, u128), ClobSubmitError> {
        self.post_limit_buy_with_opts_and_type(token_id, price, size_shares, false, FAK_ORDER_TYPE)
            .await
    }

    /// GTC limit buy with explicit `postOnly` flag.
    ///
    /// Returns `(order_id, http_rtt_ms)` where RTT is measured from immediately
    /// before the HTTP request is sent until the response body is received
    /// (last successful attempt if retries occurred).
    ///
    /// Retries up to [`RETRY_BACKOFFS_MS`].`len()` times for transient
    /// failures (HTTP 429 / 5xx / `reqwest` send errors). Auth (401/403) and
    /// other 4xx rejections never retry. The signed order body is identical
    /// across retries (same `salt`/`timestamp`) so Polymarket's
    /// salt-based de-duplication prevents double-fills.
    pub async fn post_limit_buy_with_opts(
        &self,
        token_id: &str,
        price: f64,
        size_shares: f64,
        post_only: bool,
    ) -> Result<(String, u128), ClobSubmitError> {
        self.post_limit_buy_with_opts_and_type(token_id, price, size_shares, post_only, "GTC")
            .await
    }

    async fn post_limit_buy_with_opts_and_type(
        &self,
        token_id: &str,
        price: f64,
        size_shares: f64,
        post_only: bool,
        order_type: &str,
    ) -> Result<(String, u128), ClobSubmitError> {
        let (tick_size, neg_risk) = self.get_token_meta_cached(token_id).await?;

        let exchange_addr: Address = Address::from_str(if neg_risk {
            EXCHANGE_NEG_RISK_MAINNET
        } else {
            EXCHANGE_MAINNET
        })
        .map_err(|e| ClobSubmitError::Network(format!("exchange addr: {e}")))?;

        let (side, maker_amt, taker_amt) = limit_buy_amounts(price, size_shares, &tick_size)
            .map_err(|e| ClobSubmitError::Network(format!("order amounts: {e}")))?;

        // Keep `salt` small enough to serialize as a JSON integer (CLOB V2 schema).
        let salt_u64: u64 = rand::thread_rng().gen();
        let salt = U256::from(salt_u64);

        let token_u = U256::from_str_radix(token_id, 10)
            .map_err(|e| ClobSubmitError::Network(format!("tokenId U256: {e}")))?;
        let ts_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(1);
        // Ensure uniqueness even if multiple orders in same millisecond.
        let ts_ms = std::cmp::max(ts_ms, self.order_onchain_nonce.fetch_add(1, Ordering::SeqCst));

        // Per Polymarket docs: signatureType=0 (EOA) requires funder == EOA == maker == signer.
        // For 1 (POLY_PROXY) and 2 (POLY_GNOSIS_SAFE), the maker is the proxy/safe funder address
        // controlled by the EOA signer.
        let maker = if self.signature_type == 0 {
            self.signer.address
        } else {
            self.maker
        };

        let order = ExchangeOrder {
            salt,
            maker,
            signer: self.signer.address,
            token_id: token_u,
            maker_amount: U256::from(maker_amt),
            taker_amount: U256::from(taker_amt),
            side,
            signature_type: self.signature_type,
            timestamp_ms: U256::from(ts_ms),
            metadata: B256::ZERO,
            builder: self.builder_code,
        };

        let sig = self
            .signer
            .sign_order(&order, self.chain_id, exchange_addr)
            .await
            .map_err(|e| ClobSubmitError::Network(format!("sign: {e}")))?;

        let order_json = signed_order_to_json(&order, &sig);
        let body = json!({
            "order": order_json,
            "owner": self.creds.api_key,
            "orderType": order_type,
            "postOnly": post_only,
        });
        let serialized = serde_json::to_string(&body)
            .map_err(|e| ClobSubmitError::Network(format!("serialize body: {e}")))?;
        let path = "/order";
        let url = format!("{}{}", self.host, path);

        let mut last_transient: Option<ClobSubmitError> = None;
        let max_attempts = 1 + RETRY_BACKOFFS_MS.len();
        for attempt in 0..max_attempts {
            // Re-sign HMAC headers each attempt (POLY_TIMESTAMP advances).
            let headers = self
                .l2_headers("POST", path, &serialized)
                .map_err(|e| ClobSubmitError::Network(format!("l2 headers: {e}")))?;

            eprintln!("[CLOB_REQUEST_BODY] {}", serialized);
            let start = std::time::Instant::now();
            let resp_res = self
                .http
                .post(&url)
                .headers(headers)
                .body(serialized.clone())
                .send()
                .await;

            let resp = match resp_res {
                Ok(r) => r,
                Err(e) => {
                    // Network-level send failure (DNS / connect / TLS / timeout): treat as transient.
                    last_transient =
                        Some(ClobSubmitError::Transient(format!("send (attempt {attempt}): {e}")));
                    if attempt < RETRY_BACKOFFS_MS.len() {
                        tokio::time::sleep(std::time::Duration::from_millis(
                            RETRY_BACKOFFS_MS[attempt],
                        ))
                        .await;
                        continue;
                    }
                    return Err(last_transient.unwrap());
                }
            };

            let status = resp.status();
            let code = status.as_u16();
            let text = resp.text().await.unwrap_or_default();
            let rtt_ms = start.elapsed().as_millis();

            if status.is_success() {
                let v: Value = serde_json::from_str(&text).map_err(|e| {
                    ClobSubmitError::Network(format!("post_order JSON parse: {e}; body={text}"))
                })?;
                if !v.get("success").and_then(|x| x.as_bool()).unwrap_or(false) {
                    return Err(ClobSubmitError::Rejected(format!(
                        "post_order success=false: {text}"
                    )));
                }
                let order_id = v
                    .get("orderID")
                    .or_else(|| v.get("order_id"))
                    .and_then(|x| x.as_str())
                    .map(|s| s.to_string())
                    .ok_or_else(|| {
                        ClobSubmitError::Rejected(format!("missing orderID in response: {text}"))
                    })?;
                return Ok((order_id, rtt_ms));
            }

            // Classify HTTP error.
            let err = if code == 401 || code == 403 {
                ClobSubmitError::Auth(format!("HTTP {code}: {text}"))
            } else if code == 429 || (500..=599).contains(&code) {
                ClobSubmitError::Transient(format!("HTTP {code}: {text}"))
            } else {
                ClobSubmitError::Rejected(format!("HTTP {code}: {text}"))
            };

            if matches!(err, ClobSubmitError::Transient(_)) && attempt < RETRY_BACKOFFS_MS.len() {
                last_transient = Some(err);
                tokio::time::sleep(std::time::Duration::from_millis(RETRY_BACKOFFS_MS[attempt]))
                    .await;
                continue;
            }
            return Err(err);
        }

        // Loop fall-through: exhausted retry budget on transient failures.
        Err(last_transient.unwrap_or_else(|| {
            ClobSubmitError::Transient("retry loop exited without classifying an error".to_string())
        }))
    }

    pub async fn cancel_order(&self, order_id: &str) -> Result<()> {
        let body = json!({ "orderID": order_id });
        let serialized = serde_json::to_string(&body)?;
        let path = "/order";
        let url = format!("{}{}", self.host, path);
        let headers = self.l2_headers("DELETE", path, &serialized)?;
        let req = self
            .http
            .delete(&url)
            .headers(headers)
            .body(serialized);
        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let t = resp.text().await.unwrap_or_default();
            anyhow::bail!("cancel HTTP {}: {}", status, t);
        }
        Ok(())
    }

    fn l2_headers(&self, method: &str, request_path: &str, body: &str) -> Result<HeaderMap> {
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            .to_string();
        let sig = build_hmac_signature(&self.creds.api_secret, &ts, method, request_path, body)?;
        let mut m = HeaderMap::new();
        m.insert(
            "POLY_ADDRESS",
            HeaderValue::from_str(&self.signer_address_hex()).unwrap(),
        );
        m.insert("POLY_SIGNATURE", HeaderValue::from_str(&sig).unwrap());
        m.insert("POLY_TIMESTAMP", HeaderValue::from_str(&ts).unwrap());
        m.insert(
            "POLY_API_KEY",
            HeaderValue::from_str(&self.creds.api_key).unwrap(),
        );
        m.insert(
            "POLY_PASSPHRASE",
            HeaderValue::from_str(&self.creds.passphrase).unwrap(),
        );
        m.insert("Content-Type", HeaderValue::from_static("application/json"));
        Ok(m)
    }
}

async fn derive_api_key(http: &reqwest::Client, host: &str, signer: &OrderSigner) -> Result<ApiCreds> {
    let time_url = format!("{}/time", host);
    let mut last_err: Option<anyhow::Error> = None;
    let mut backoff_ms = 500u64;
    let timestamp = loop {
        match http.get(&time_url).send().await {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    let ts = resp.text().await?.trim().to_string();
                    if !ts.is_empty() {
                        break ts;
                    }
                    last_err = Some(anyhow!("empty timestamp from {time_url}"));
                } else {
                    let body = resp.text().await.unwrap_or_default();
                    last_err = Some(anyhow!("time {}: {}", status, body));
                }
            }
            Err(e) => last_err = Some(anyhow!("time request failed: {e}")),
        }

        if backoff_ms > 8000 {
            break String::new();
        }
        tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
        backoff_ms *= 2;
    };
    if timestamp.is_empty() {
        return Err(last_err.unwrap_or_else(|| anyhow!("failed to fetch server time")));
    }

    let nonce = 0u64;
    let sig = signer
        .sign_auth_message(&timestamp, nonce)
        .await
        .map_err(|e| anyhow!("{e}"))?;

    let derive_url = format!("{}/auth/derive-api-key", host);
    let resp = http
        .get(&derive_url)
        .header("POLY_ADDRESS", format!("{:#x}", signer.address))
        .header("POLY_SIGNATURE", &sig)
        .header("POLY_TIMESTAMP", &timestamp)
        .header("POLY_NONCE", nonce.to_string())
        .send()
        .await?;

    let status = resp.status();
    if !status.is_success() {
        let t = resp.text().await.unwrap_or_default();
        anyhow::bail!("derive-api-key {}: {}", status, t);
    }

    let d: DeriveApiKeyResponse = resp.json().await?;
    Ok(ApiCreds {
        api_key: d.api_key,
        api_secret: d.secret,
        passphrase: d.passphrase,
    })
}

fn build_hmac_signature(
    secret_b64: &str,
    timestamp: &str,
    method: &str,
    request_path: &str,
    body: &str,
) -> Result<String> {
    let secret = URL_SAFE
        .decode(secret_b64.trim())
        .or_else(|_| STANDARD.decode(secret_b64.trim()))
        .map_err(|e| anyhow!("base64 secret: {e}"))?;
    let mut msg = String::new();
    msg.push_str(timestamp);
    msg.push_str(method);
    msg.push_str(request_path);
    msg.push_str(body);
    let mut mac = HmacSha256::new_from_slice(&secret).map_err(|e| anyhow!("hmac: {e}"))?;
    mac.update(msg.as_bytes());
    let digest = mac.finalize().into_bytes();
    Ok(URL_SAFE.encode(digest))
}

fn round_cfg(tick_size: &str) -> (i32, i32, i32) {
    match tick_size {
        "0.1" => (1, 2, 3),
        "0.01" => (2, 2, 4),
        "0.001" => (3, 2, 5),
        "0.0001" => (4, 2, 6),
        _ => (2, 2, 4),
    }
}

fn round_down(x: f64, sig: i32) -> f64 {
    let m = 10_f64.powi(sig);
    (x * m).floor() / m
}

fn round_normal(x: f64, sig: i32) -> f64 {
    let m = 10_f64.powi(sig);
    (x * m).round() / m
}

fn round_up(x: f64, sig: i32) -> f64 {
    let m = 10_f64.powi(sig);
    (x * m).ceil() / m
}

fn decimal_places(x: f64) -> usize {
    let s = format!("{:.12}", x);
    let Some(dot) = s.find('.') else {
        return 0;
    };
    let after = s[dot + 1..].trim_end_matches('0');
    after.len()
}

fn to_token_decimals(x: f64) -> u128 {
    let mut f = 10_f64.powi(6) * x;
    f = round_normal(f, 0);
    f as u128
}

/// Returns (side 0=BUY, maker_amount, taker_amount) in raw 1e6 token units.
fn limit_buy_amounts(price: f64, size: f64, tick_size: &str) -> Result<(u8, u128, u128)> {
    let (price_d, size_d, amount_d) = round_cfg(tick_size);
    let raw_price = round_normal(price, price_d);
    let raw_taker = round_down(size, size_d);
    let mut raw_maker = raw_taker * raw_price;
    let amount_u = amount_d as usize;
    if decimal_places(raw_maker) > amount_u {
        raw_maker = round_up(raw_maker, (amount_d + 4) as i32);
    }
    if decimal_places(raw_maker) > amount_u {
        raw_maker = round_down(raw_maker, amount_d as i32);
    }
    let maker_amount = to_token_decimals(raw_maker);
    let taker_amount = to_token_decimals(raw_taker);
    Ok((0u8, maker_amount, taker_amount))
}

fn signed_order_to_json(order: &ExchangeOrder, signature: &str) -> serde_json::Map<String, Value> {
    let mut m = serde_json::Map::new();
    // OpenAPI: `salt` is type integer; SDK confirms via `serialize_u64`.
    let salt_u64: u64 = order
        .salt
        .try_into()
        .expect("salt must fit in u64 (we generated it from u64)");
    m.insert("salt".into(), json!(salt_u64));
    m.insert("maker".into(), json!(format!("{:#x}", order.maker)));
    m.insert("signer".into(), json!(format!("{:#x}", order.signer)));
    // V2 migration docs show tokenId as a decimal string.
    m.insert("tokenId".into(), json!(order.token_id.to_string()));
    m.insert("makerAmount".into(), json!(order.maker_amount.to_string()));
    m.insert("takerAmount".into(), json!(order.taker_amount.to_string()));
    // `expiration` is still required in REST but is NOT part of the signed struct in V2.
    m.insert("expiration".into(), json!("0"));
    debug_assert_eq!(order.side, 0, "SELL orders are not supported");
    m.insert("side".into(), json!("BUY"));
    m.insert("signatureType".into(), json!(order.signature_type));
    m.insert("timestamp".into(), json!(order.timestamp_ms.to_string()));
    m.insert("metadata".into(), json!(b256_to_0x(order.metadata)));
    m.insert("builder".into(), json!(b256_to_0x(order.builder)));
    m.insert("signature".into(), json!(signature));
    m
}

fn b256_to_0x(x: B256) -> String {
    format!("0x{}", hex::encode(x.as_slice()))
}

fn read_builder_code_env() -> Result<B256> {
    let raw = env::var("POLY_BUILDER_CODE").unwrap_or_default();
    let s = raw.trim();
    if s.is_empty() {
        return Ok(B256::ZERO);
    }
    let hex = s.strip_prefix("0x").unwrap_or(s);
    if hex.len() != 64 {
        anyhow::bail!("must be 0x-prefixed 32-byte hex (64 hex chars), got len={}", hex.len());
    }
    let bytes = hex::decode(hex).map_err(|e| anyhow!("invalid hex: {e}"))?;
    let arr: [u8; 32] = bytes.try_into().map_err(|_| anyhow!("must decode to 32 bytes"))?;
    Ok(B256::from(arr))
}

/// Runs the user WebSocket; on each fill for a tracked `order_id`, completes the oneshot.
pub fn spawn_user_fill_listener(
    creds: ApiCreds,
    mut condition_watch: tokio::sync::watch::Receiver<Option<String>>,
    pending: Arc<Mutex<HashMap<String, tokio::sync::oneshot::Sender<u128>>>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut conn_task: Option<tokio::task::JoinHandle<()>> = None;
        let mut last_market: Option<String> = None;
        loop {
            let market = condition_watch.borrow().clone();
            if market != last_market {
                if let Some(h) = conn_task.take() {
                    h.abort();
                }
                last_market = market.clone();
                if let Some(ref mkt) = market {
                    let creds = creds.clone();
                    let pending = Arc::clone(&pending);
                    let mkt = mkt.clone();
                    conn_task = Some(tokio::spawn(async move {
                        if let Err(e) = user_ws_once(creds, mkt, pending).await {
                            eprintln!("live_clob: user WS ended: {e}");
                        }
                    }));
                }
            }
            if condition_watch.changed().await.is_err() {
                break;
            }
        }
    })
}

async fn user_ws_once(
    creds: ApiCreds,
    condition_id: String,
    pending: Arc<Mutex<HashMap<String, tokio::sync::oneshot::Sender<u128>>>>,
) -> Result<()> {
    let (ws, _) = connect_async(USER_WS_URL).await.context("connect user ws")?;
    let (mut write, mut read) = ws.split();
    let sub = json!({
        "type": "user",
        "auth": {
            "apiKey": creds.api_key,
            "secret": creds.api_secret,
            "passphrase": creds.passphrase,
        },
        "markets": [condition_id],
    });
    write
        .send(Message::Text(sub.to_string()))
        .await
        .context("user ws subscribe")?;

    let mut ping_iv = tokio::time::interval(std::time::Duration::from_secs(10));
    ping_iv.tick().await;

    loop {
        tokio::select! {
            _ = ping_iv.tick() => {
                let _ = write.send(Message::Text("PING".into())).await;
            }
            msg = read.next() => {
                let Some(msg) = msg else { break };
                let msg = msg.context("user ws read")?;
                let text = match msg {
                    Message::Text(t) => t,
                    _ => continue,
                };
                let Ok(val) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                let event = val
                    .get("type")
                    .or_else(|| val.get("event_type"))
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_uppercase();

                if !event.contains("TRADE") {
                    continue;
                }
                let status = val
                    .get("status")
                    .and_then(|x| x.as_str())
                    .unwrap_or("MATCHED");
                if status != "MATCHED" && status != "MINED" && status != "CONFIRMED" {
                    continue;
                }

                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u128)
                    .unwrap_or(0);

                if let Some(oid) = val.get("taker_order_id").and_then(|x| x.as_str()) {
                    complete_pending(&pending, oid, now_ms).await;
                }
                if let Some(arr) = val.get("maker_orders").and_then(|x| x.as_array()) {
                    for mo in arr {
                        if let Some(oid) = mo.get("order_id").and_then(|x| x.as_str()) {
                            complete_pending(&pending, oid, now_ms).await;
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

async fn complete_pending(
    pending: &Mutex<HashMap<String, tokio::sync::oneshot::Sender<u128>>>,
    order_id: &str,
    now_ms: u128,
) {
    let mut g = pending.lock().await;
    if let Some(tx) = g.remove(order_id) {
        let _ = tx.send(now_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pin the v2 wire format for the signed `order` payload so accidental
    /// type changes (e.g. `salt` becoming a string again, `tokenId` becoming
    /// an integer) get caught by `cargo test` before they hit the live REST
    /// endpoint as opaque `HTTP 400 {"error":"Invalid order payload"}`.
    #[test]
    fn signed_order_to_json_matches_v2_wire_format() {
        let order = ExchangeOrder {
            salt: U256::from(123_456_789u64),
            maker: Address::from([0x11u8; 20]),
            signer: Address::from([0x22u8; 20]),
            token_id: U256::from_str_radix("99999999999999999999999999999999", 10).unwrap(),
            maker_amount: U256::from(5_000_000u64),
            taker_amount: U256::from(10_000_000u64),
            side: 0,
            signature_type: 2,
            timestamp_ms: U256::from(1_700_000_000_000u64),
            metadata: B256::ZERO,
            builder: B256::from([0xabu8; 32]),
        };
        let m = signed_order_to_json(&order, "0xdeadbeef");

        // `salt` is a JSON integer (per v2 OpenAPI; previously sending as string failed validation).
        assert!(m["salt"].is_number(), "salt must be JSON integer; got {:?}", m["salt"]);
        assert_eq!(m["salt"].as_u64(), Some(123_456_789));

        // `tokenId` is a decimal string per v2 migration docs.
        assert!(m["tokenId"].is_string());
        assert_eq!(m["tokenId"].as_str(), Some("99999999999999999999999999999999"));

        // Amounts are decimal strings.
        assert_eq!(m["makerAmount"].as_str(), Some("5000000"));
        assert_eq!(m["takerAmount"].as_str(), Some("10000000"));

        // `side` is the BUY string (not the integer 0).
        assert_eq!(m["side"].as_str(), Some("BUY"));

        // `signatureType` is the integer (not stringified).
        assert!(m["signatureType"].is_number());
        assert_eq!(m["signatureType"].as_u64(), Some(2));

        // `expiration` is the literal string "0" for GTC (in REST body, not signed struct).
        assert_eq!(m["expiration"].as_str(), Some("0"));

        // Address fields are 0x-prefixed lowercase hex.
        assert_eq!(
            m["maker"].as_str(),
            Some("0x1111111111111111111111111111111111111111")
        );
        assert_eq!(
            m["signer"].as_str(),
            Some("0x2222222222222222222222222222222222222222")
        );

        // bytes32 fields: 0x-prefixed 32-byte hex.
        assert_eq!(
            m["metadata"].as_str(),
            Some("0x0000000000000000000000000000000000000000000000000000000000000000")
        );
        assert_eq!(
            m["builder"].as_str(),
            Some("0xabababababababababababababababababababababababababababababababab")
        );

        // `timestamp` is a decimal string (per v2 wire format).
        assert!(m["timestamp"].is_string());
        assert_eq!(m["timestamp"].as_str(), Some("1700000000000"));

        // Signature is included verbatim.
        assert_eq!(m["signature"].as_str(), Some("0xdeadbeef"));

        // The signed-order map must NOT contain v1-only fields.
        assert!(!m.contains_key("nonce"), "v1 `nonce` must not appear in v2 payload");
        assert!(!m.contains_key("taker"), "v1 `taker` must not appear in v2 payload");
        assert!(
            !m.contains_key("feeRateBps"),
            "v1 `feeRateBps` must not appear in v2 payload"
        );
    }

    /// Round-trip via `serde_json::Value` to make sure the produced map is
    /// stable JSON (no NaN, no non-string keys, etc.).
    #[test]
    fn signed_order_to_json_round_trips_through_serde_json() {
        let order = ExchangeOrder {
            salt: U256::from(42u64),
            maker: Address::from([0u8; 20]),
            signer: Address::from([0u8; 20]),
            token_id: U256::from(7u64),
            maker_amount: U256::from(1u64),
            taker_amount: U256::from(2u64),
            side: 0,
            signature_type: 0,
            timestamp_ms: U256::from(0u64),
            metadata: B256::ZERO,
            builder: B256::ZERO,
        };
        let m = signed_order_to_json(&order, "0x00");
        let v = Value::Object(m);
        let s = serde_json::to_string(&v).expect("serialize Value to string");
        let back: Value = serde_json::from_str(&s).expect("parse back");
        assert_eq!(v, back);
    }

    #[test]
    fn taker_buy_uses_fak_order_type_constant() {
        assert_eq!(FAK_ORDER_TYPE, "FAK");
        let body = json!({
            "orderType": FAK_ORDER_TYPE,
            "postOnly": false,
        });
        assert_eq!(body["orderType"].as_str(), Some("FAK"));
    }
}

