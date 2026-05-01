//! On-chain pUSD (ERC-20) balance via JSON-RPC `eth_call`.

use alloy::primitives::{hex, Address, U256};
use anyhow::{anyhow, Context, Result};
use serde_json::json;

const PUSD_TOKEN: &str = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"; // pUSD CollateralToken (proxy)

/// Public token address for logging / tooling.
pub const PUSD_TOKEN_ADDRESS: &str = PUSD_TOKEN;

#[derive(Debug, serde::Deserialize)]
struct RpcResponse {
    result: Option<String>,
    error: Option<serde_json::Value>,
}

/// Fetch pUSD balance for `wallet_address` (human units, 6 decimals) via `eth_call` to `balanceOf`.
pub async fn fetch_pusd_balance(rpc_url: &str, wallet_address: &str) -> Result<f64> {
    let owner: Address = wallet_address
        .parse()
        .with_context(|| format!("invalid wallet address: {wallet_address}"))?;
    let token: Address = PUSD_TOKEN
        .parse()
        .expect("PUSD_TOKEN is a valid address");
    let bal_raw = erc20_balance_of(rpc_url, token, owner).await?;
    Ok(u256_to_decimal_6(bal_raw))
}

async fn erc20_balance_of(rpc_url: &str, token: Address, owner: Address) -> Result<U256> {
    let mut data = Vec::with_capacity(4 + 32);
    data.extend_from_slice(&hex!("70a08231"));
    data.extend_from_slice(&pad_address(owner));
    let data_hex = format!("0x{}", hex::encode(&data));

    let call_obj = json!({
        "to": format!("{token:?}"),
        "data": data_hex,
    });

    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_call",
        "params": [call_obj, "latest"],
    });

    let client = reqwest::Client::new();
    let resp = client
        .post(rpc_url)
        .json(&req)
        .send()
        .await
        .with_context(|| format!("rpc POST failed: {rpc_url}"))?;

    let status = resp.status();
    let body: RpcResponse = resp
        .json()
        .await
        .with_context(|| format!("rpc response decode failed (HTTP {status})"))?;

    if let Some(err) = body.error {
        return Err(anyhow!("rpc error: {err}"));
    }

    let result = body
        .result
        .ok_or_else(|| anyhow!("rpc missing result field"))?;

    let hex_str = result.strip_prefix("0x").unwrap_or(&result);
    let bytes = hex::decode(hex_str).context("rpc result hex decode")?;
    Ok(U256::from_be_slice(&bytes))
}

fn pad_address(addr: Address) -> [u8; 32] {
    let mut out = [0u8; 32];
    let a = addr.as_slice();
    out[32 - a.len()..].copy_from_slice(a);
    out
}

fn u256_to_decimal_6(v: U256) -> f64 {
    let as_f64 = v.to_string().parse::<f64>().unwrap_or(0.0);
    as_f64 / 1_000_000.0
}
