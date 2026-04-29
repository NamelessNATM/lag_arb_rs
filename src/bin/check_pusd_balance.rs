//! Read-only helper: query pUSD ERC-20 balance for the configured Polymarket funder.
//!
//! Intended use: validate that the trading wallet (signature_type=1 proxy / signature_type=2 safe)
//! has sufficient pUSD collateral before running live tooling.

use std::env;

use anyhow::{anyhow, Context, Result};
use clap::Parser;

use alloy::primitives::{hex, Address, U256};
use serde_json::json;

const PUSD_TOKEN: &str = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"; // pUSD CollateralToken (proxy)

/// Simple JSON-RPC request/response types.
#[derive(Debug, serde::Deserialize)]
struct RpcResponse {
    result: Option<String>,
    error: Option<serde_json::Value>,
}

#[derive(Parser, Debug)]
#[command(name = "check_pusd_balance")]
#[command(about = "Check pUSD collateral balance for the configured Polymarket funder address")]
struct Cli {
    /// Minimum required balance in pUSD (human units, 6 decimals).
    #[arg(long)]
    min: Option<f64>,

    /// RPC URL (overrides POLYGON_RPC_URL). Example: https://polygon-rpc.com
    #[arg(long)]
    rpc: Option<String>,

    /// Address to query (overrides POLY_SAFE_ADDRESS).
    ///
    /// For signature_type=1 (POLY_PROXY), this should be your Proxy (funder) address.
    /// For signature_type=2 (GNOSIS_SAFE), this should be your Safe address.
    #[arg(long)]
    address: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let cli = Cli::parse();

    let addr_str = cli
        .address
        .or_else(|| env::var("POLY_SAFE_ADDRESS").ok())
        .ok_or_else(|| anyhow!("missing address: pass --address or set POLY_SAFE_ADDRESS"))?;

    let address: Address = addr_str
        .parse()
        .with_context(|| format!("invalid address: {addr_str}"))?;

    let rpc_url = cli
        .rpc
        .or_else(|| env::var("POLYGON_RPC_URL").ok())
        // Default to a public Polygon endpoint; override via --rpc or POLYGON_RPC_URL.
        .unwrap_or_else(|| "https://polygon.drpc.org".to_string());

    let token: Address = PUSD_TOKEN.parse().expect("PUSD_TOKEN address parse");

    let bal_raw = erc20_balance_of(&rpc_url, token, address).await?;
    let bal_pusd = u256_to_decimal_6(bal_raw);

    println!("pUSD token:   {PUSD_TOKEN}");
    println!("RPC:          {rpc_url}");
    println!("Address:      {address:?}");
    println!("Balance:      {bal_pusd:.6} pUSD");

    if let Some(min) = cli.min {
        if bal_pusd + 1e-12 < min {
            anyhow::bail!(
                "insufficient pUSD: have {:.6}, need at least {:.6}",
                bal_pusd,
                min
            );
        }
        println!("Minimum OK:   >= {min:.6} pUSD");
    }

    Ok(())
}

async fn erc20_balance_of(rpc_url: &str, token: Address, owner: Address) -> Result<U256> {
    // ERC-20 balanceOf(address) selector.
    // keccak256("balanceOf(address)") = 0x70a08231...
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
    // Safe for typical wallet-sized balances; this tool is for ops validation, not accounting.
    let as_f64 = v.to_string().parse::<f64>().unwrap_or(0.0);
    as_f64 / 1_000_000.0
}

