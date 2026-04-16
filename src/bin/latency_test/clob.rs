//! Live Polymarket CLOB helpers for the `latency_test` binary only (L2 auth, orders, user WS).

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use alloy::primitives::{Address, U256};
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
use tokio::sync::Mutex;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use lag_arb_rs::polymarket::signer::{ExchangeOrder, OrderSigner};

type HmacSha256 = Hmac<Sha256>;

const USER_WS_URL: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";
const EXCHANGE_MAINNET: &str = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E";
const EXCHANGE_NEG_RISK_MAINNET: &str = "0xC5d563A36AE78145C45a50134d48A1215220f80a";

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

pub struct LiveClob {
    http: reqwest::Client,
    host: String,
    chain_id: u64,
    signer: OrderSigner,
    maker: Address,
    creds: ApiCreds,
    order_onchain_nonce: AtomicU64,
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
    ) -> Result<Self> {
        let host = clob_host.trim().trim_end_matches('/').to_string();
        let signer = OrderSigner::new(private_key_hex).map_err(|e| anyhow!("{e}"))?;
        let maker = Address::from_str(safe_address).context("POLY_SAFE_ADDRESS parse")?;
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()?;

        let creds = derive_api_key(&http, &host, &signer).await?;

        Ok(Self {
            http,
            host,
            chain_id,
            signer,
            maker,
            creds,
            order_onchain_nonce: AtomicU64::new(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or(1),
            ),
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
                    Err(e) => eprintln!("latency_test: heartbeat error: {e}"),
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

    pub async fn get_fee_rate_bps(&self, token_id: &str) -> Result<u64> {
        let url = format!("{}/fee-rate?token_id={}", self.host, token_id);
        let v: Value = self.http.get(&url).send().await?.error_for_status()?.json().await?;
        Ok(v.get("base_fee")
            .and_then(|x| x.as_u64())
            .or_else(|| v.get("base_fee").and_then(|x| x.as_str()?.parse().ok()))
            .unwrap_or(0))
    }

    /// GTC limit buy. Returns REST `orderID` on success.
    pub async fn post_limit_buy(
        &self,
        token_id: &str,
        price: f64,
        size_shares: f64,
    ) -> Result<String> {
        let tick_size = self.get_tick_size(token_id).await?;
        let neg_risk = self.get_neg_risk(token_id).await?;
        let fee_bps = self.get_fee_rate_bps(token_id).await?;

        let exchange_addr: Address = Address::from_str(if neg_risk {
            EXCHANGE_NEG_RISK_MAINNET
        } else {
            EXCHANGE_MAINNET
        })?;

        let (side, maker_amt, taker_amt) =
            limit_buy_amounts(price, size_shares, &tick_size).context("order amounts")?;

        let salt = {
            let mut buf = [0u8; 32];
            rand::thread_rng().fill(&mut buf[..]);
            U256::from_be_bytes(buf)
        };

        let token_u = U256::from_str_radix(token_id, 10).context("tokenId U256")?;
        let onchain_nonce = self.order_onchain_nonce.fetch_add(1, Ordering::SeqCst);

        let order = ExchangeOrder {
            salt,
            maker: self.maker,
            signer: self.signer.address,
            taker: Address::ZERO,
            token_id: token_u,
            maker_amount: U256::from(maker_amt),
            taker_amount: U256::from(taker_amt),
            expiration: U256::ZERO,
            nonce: U256::from(onchain_nonce),
            fee_rate_bps: U256::from(fee_bps),
            side,
            signature_type: 2,
        };

        let sig = self
            .signer
            .sign_order(&order, self.chain_id, exchange_addr)
            .await
            .map_err(|e| anyhow!("{e}"))?;

        let order_json = signed_order_to_json(&order, &sig);
        let body = json!({
            "order": order_json,
            "owner": self.creds.api_key,
            "orderType": "GTC",
            "postOnly": false,
        });
        let serialized = serde_json::to_string(&body)?;
        let path = "/order";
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
        let text = resp.text().await?;
        if !status.is_success() {
            anyhow::bail!("post_order HTTP {}: {}", status, text);
        }
        let v: Value = serde_json::from_str(&text).context("post_order JSON")?;
        if !v.get("success").and_then(|x| x.as_bool()).unwrap_or(false) {
            anyhow::bail!("post_order failed: {}", text);
        }
        v.get("orderID")
            .or_else(|| v.get("order_id"))
            .and_then(|x| x.as_str())
            .map(|s| s.to_string())
            .context("missing orderID in response")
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
        let sig = build_hmac_signature(
            &self.creds.api_secret,
            &ts,
            method,
            request_path,
            body,
        )?;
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
    let timestamp = http
        .get(&time_url)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?
        .trim()
        .to_string();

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
    m.insert("salt".into(), json!(order.salt.to_string()));
    m.insert("maker".into(), json!(format!("{:#x}", order.maker)));
    m.insert("signer".into(), json!(format!("{:#x}", order.signer)));
    m.insert("taker".into(), json!(format!("{:#x}", order.taker)));
    m.insert("tokenId".into(), json!(order.token_id.to_string()));
    m.insert("makerAmount".into(), json!(order.maker_amount.to_string()));
    m.insert("takerAmount".into(), json!(order.taker_amount.to_string()));
    m.insert("expiration".into(), json!(order.expiration.to_string()));
    m.insert("nonce".into(), json!(order.nonce.to_string()));
    m.insert("feeRateBps".into(), json!(order.fee_rate_bps.to_string()));
    m.insert(
        "side".into(),
        json!(if order.side == 0 {
            "BUY"
        } else {
            "SELL"
        }),
    );
    m.insert(
        "signatureType".into(),
        json!(order.signature_type),
    );
    m.insert("signature".into(), json!(signature));
    m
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
                            eprintln!("latency_test: user WS ended: {e}");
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
