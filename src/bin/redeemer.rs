//! Redeem resolved Polymarket CTF positions via Polymarket Relayer v2 (PROXY wallet path).
//!
//! Contract addresses: https://docs.polymarket.com/resources/contracts
//!
//! Required environment variables:
//! - `RELAYER_API_KEY` — Polymarket Relayer API key (HTTP header `RELAYER_API_KEY`)
//! - `RELAYER_API_KEY_ADDRESS` — EOA address that owns the API key (must match `POLY_PRIVATE_KEY`)
//! - `POLY_PRIVATE_KEY` — EOA private key (same as LiveClob)
//! - `POLY_SAFE_ADDRESS` — Proxy wallet address (same as LiveClob `POLY_SAFE_ADDRESS`)
//!
//! Optional (reserved for future gas estimation; unused in this binary):
//! - `POLY_RPC_URL` — Polygon mainnet RPC URL

use std::env;
use std::time::{Duration, Instant};

use alloy::primitives::{keccak256, Address, B256, U256};
use alloy::signers::local::PrivateKeySigner;
use alloy::signers::Signer;
use alloy::sol;
use alloy::sol_types::SolCall;
use anyhow::{anyhow, bail, Context, Result};
use clap::Parser;
use serde::Deserialize;
use tokio::time::sleep;

/// Polymarket Relayer v2 base URL.
const RELAYER_URL: &str = "https://relayer-v2.polymarket.com";
/// Conditional Tokens Framework (Polygon mainnet).
const CTF_CONTRACT: &str = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045";
/// pUSD CollateralToken proxy (Polygon mainnet).
const PUSD_TOKEN: &str = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB";
/// Polymarket Proxy Factory (Polygon mainnet).
const PROXY_FACTORY: &str = "0xaB45c5A4B0c941a2F231C04C3f49182e1A254052";
/// Relay hub (Polygon mainnet).
const RELAY_HUB: &str = "0xD216153c06E857cD7f72665E0aF1d7D82172F494";
/// Neg Risk Adapter — use as inner call target when `--neg-risk` is set.
const NEG_RISK_ADAPTER: &str = "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296";

/// Parent collection id for Polymarket CTF redeem (zero bytes32).
const PARENT_COLLECTION_ID: B256 = B256::ZERO;
/// Outcome index sets for binary markets (YES=1, NO=2).
const INDEX_SETS: [u64; 2] = [1, 2];
const DEFAULT_GAS_LIMIT: u64 = 500_000;

sol! {
    function redeemPositions(address collateralToken, bytes32 parentCollectionId, bytes32 conditionId, uint256[] indexSets);
}

sol! {
    #[derive(Debug)]
    struct ProxyExecuteCall {
        uint8 typeCode;
        address to;
        uint256 value;
        bytes data;
    }

    function proxy(ProxyExecuteCall[] calls);
}

#[derive(Parser, Debug)]
#[command(name = "redeemer")]
#[command(about = "Redeem winning Polymarket CTF positions via Relayer (PROXY wallet)")]
struct Cli {
    /// Resolved market condition id (`0x` + 64 hex chars).
    #[arg(long = "condition-id")]
    condition_id: String,

    /// Use Neg Risk Adapter as the inner call target instead of CTF.
    #[arg(long)]
    neg_risk: bool,
}

#[derive(Debug, Deserialize)]
struct RelayPayloadResponse {
    address: String,
    nonce: String,
}

#[derive(Debug, Deserialize)]
struct SubmitResponse {
    #[serde(rename = "transactionID")]
    transaction_id: String,
}

#[derive(Debug, Deserialize)]
struct RelayerTxRow {
    #[serde(rename = "transactionID")]
    transaction_id: String,
    #[serde(rename = "transactionHash")]
    transaction_hash: Option<String>,
    state: String,
}

#[tokio::main]
async fn main() {
    let started = Instant::now();
    dotenvy::dotenv().ok();

    let code = match run_inner().await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("redeemer: error: {e:#}");
            1
        }
    };

    println!("redeemer: elapsed {:?}", started.elapsed());
    std::process::exit(code);
}

async fn run_inner() -> Result<i32> {
    let cli = Cli::parse();

    println!("redeemer: step 0 parse CLI / load env");

    let condition_id = parse_condition_hex(&cli.condition_id)
        .with_context(|| format!("invalid --condition-id {:?}", cli.condition_id))?;

    let api_key = env::var("RELAYER_API_KEY").context("missing env RELAYER_API_KEY")?;
    let api_key_address_str =
        env::var("RELAYER_API_KEY_ADDRESS").context("missing env RELAYER_API_KEY_ADDRESS")?;
    let pk_hex = env::var("POLY_PRIVATE_KEY").context("missing env POLY_PRIVATE_KEY")?;
    let proxy_wallet_str =
        env::var("POLY_SAFE_ADDRESS").context("missing env POLY_SAFE_ADDRESS")?;

    let api_key_address: Address = api_key_address_str
        .parse()
        .with_context(|| format!("invalid RELAYER_API_KEY_ADDRESS: {api_key_address_str}"))?;

    let signer = parse_private_key_signer(&pk_hex)?;
    let eoa = signer.address();
    if eoa != api_key_address {
        bail!(
            "POLY_PRIVATE_KEY address {eoa:?} does not match RELAYER_API_KEY_ADDRESS {:?}",
            api_key_address
        );
    }

    let proxy_wallet: Address = proxy_wallet_str
        .parse()
        .with_context(|| format!("invalid POLY_SAFE_ADDRESS: {proxy_wallet_str}"))?;

    let ctf: Address = CTF_CONTRACT.parse().expect("CTF_CONTRACT");
    let pusd: Address = PUSD_TOKEN.parse().expect("PUSD_TOKEN");
    let proxy_factory: Address = PROXY_FACTORY.parse().expect("PROXY_FACTORY");
    let relay_hub: Address = RELAY_HUB.parse().expect("RELAY_HUB");
    let neg_risk_adapter: Address = NEG_RISK_ADAPTER.parse().expect("NEG_RISK_ADAPTER");

    let inner_to = if cli.neg_risk {
        neg_risk_adapter
    } else {
        ctf
    };

    // STEP 1
    println!("redeemer: step 1 build redeemPositions calldata");
    let index_sets: Vec<U256> = INDEX_SETS.iter().copied().map(U256::from).collect();
    let redeem_call = redeemPositionsCall {
        collateralToken: pusd,
        parentCollectionId: PARENT_COLLECTION_ID,
        conditionId: condition_id,
        indexSets: index_sets,
    };
    let redeem_calldata = redeem_call.abi_encode();

    // STEP 2 — `proxy((uint8,address,uint256,bytes)[])`: `typeCode` must be `CALL` (= 1).
    // Matches Polymarket `builder-relayer-client` (`CallType.Call = "1"`) and on-chain
    // `ProxyWalletLib.CallType`; `Invalid` (0) does not execute `redeemPositions`.
    println!("redeemer: step 2 wrap with proxy((uint8,address,uint256,bytes)[])");
    let proxy_sig_expected = &keccak256(b"proxy((uint8,address,uint256,bytes)[])")[..4];
    debug_assert_eq!(
        proxyCall::SELECTOR.as_slice(),
        proxy_sig_expected,
        "proxy selector mismatch vs canonical sighash"
    );

    let proxy_inner_type_code: u8 = 1;
    let proxy_body_call = proxyCall {
        calls: vec![ProxyExecuteCall {
            typeCode: proxy_inner_type_code,
            to: inner_to,
            value: U256::ZERO,
            data: redeem_calldata.into(),
        }],
    };
    let encoded_data = proxy_body_call.abi_encode();
    println!(
        "redeemer: step 2 encoded proxy payload {} bytes",
        encoded_data.len()
    );

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
        .context("reqwest Client::builder")?;

    // STEP 3
    println!("redeemer: step 3 GET relay-payload");
    let relay_url = format!("{RELAYER_URL}/relay-payload?address={eoa:#x}&type=PROXY");
    let relay_resp = client
        .get(&relay_url)
        .header("RELAYER_API_KEY", &api_key)
        .header("RELAYER_API_KEY_ADDRESS", api_key_address_str.as_str())
        .send()
        .await
        .with_context(|| format!("relay-payload request failed: {relay_url}"))?;

    let relay_status = relay_resp.status();
    let relay_body_text = relay_resp
        .text()
        .await
        .with_context(|| format!("relay-payload read body failed (HTTP {relay_status})"))?;

    if !relay_status.is_success() {
        bail!(
            "relay-payload {relay_url} HTTP {relay_status}: {relay_body_text}"
        );
    }

    let relay_payload: RelayPayloadResponse = serde_json::from_str(&relay_body_text).with_context(
        || format!("relay-payload JSON parse failed (HTTP {relay_status}): {relay_body_text}"),
    )?;

    let relay_address: Address = relay_payload
        .address
        .parse()
        .with_context(|| format!("invalid relay address in payload: {}", relay_payload.address))?;

    let nonce_str = relay_payload.nonce.clone();
    let nonce_u256 = U256::from_str_radix(nonce_str.trim(), 10)
        .map_err(|e| anyhow!("parse relay nonce {:?}: {e}", relay_payload.nonce))?;

    // STEP 4
    println!("redeemer: step 4 build struct hash");
    let struct_hash = build_struct_hash(
        eoa,
        proxy_factory,
        &encoded_data,
        U256::ZERO,
        U256::ZERO,
        U256::from(DEFAULT_GAS_LIMIT),
        nonce_u256,
        relay_hub,
        relay_address,
    );

    // STEP 5 — EIP-191 personal_sign over 32-byte `struct_hash`.
    println!("redeemer: step 5 sign struct hash (EIP-191)");
    let mut eip191_payload = Vec::with_capacity(26 + 32);
    eip191_payload.extend_from_slice(b"\x19Ethereum Signed Message:\n32");
    eip191_payload.extend_from_slice(struct_hash.as_slice());
    let sign_digest = keccak256(&eip191_payload);

    let signature = signer
        .sign_hash(&sign_digest)
        .await
        .context("PrivateKeySigner::sign_hash")?;

    let sig_hex = format!("0x{}", ::hex::encode(signature.as_bytes()));

    // STEP 6
    println!("redeemer: step 6 POST /submit");
    let submit_url = format!("{RELAYER_URL}/submit");
    let submit_body = serde_json::json!({
        "from": format!("{eoa:#x}"),
        "to": format!("{proxy_factory:#x}"),
        "proxyWallet": format!("{proxy_wallet:#x}"),
        "data": format!("0x{}", ::hex::encode(&encoded_data)),
        "nonce": nonce_str,
        "signature": sig_hex,
        "signatureParams": {
            "gasPrice": "0",
            "gasLimit": format!("{DEFAULT_GAS_LIMIT}"),
            "relayerFee": "0",
            "relayHub": format!("{relay_hub:#x}"),
            "relay": format!("{relay_address:#x}"),
        },
        "type": "PROXY",
    });

    let submit_resp = client
        .post(&submit_url)
        .header("Content-Type", "application/json")
        .header("RELAYER_API_KEY", &api_key)
        .header("RELAYER_API_KEY_ADDRESS", api_key_address_str.as_str())
        .json(&submit_body)
        .send()
        .await
        .with_context(|| format!("submit POST failed: {submit_url}"))?;

    let submit_status = submit_resp.status();
    let submit_text = submit_resp
        .text()
        .await
        .with_context(|| format!("submit read body failed (HTTP {submit_status})"))?;

    if !submit_status.is_success() {
        println!("{submit_text}");
        bail!("submit {submit_url} HTTP {submit_status}");
    }

    let submit_parsed: SubmitResponse =
        serde_json::from_str(&submit_text).with_context(|| {
            format!("submit JSON parse failed (HTTP {submit_status}): {submit_text}")
        })?;

    let tx_id = submit_parsed.transaction_id.clone();
    println!("redeemer: submitted transactionID={tx_id}");

    // STEP 7
    println!("redeemer: step 7 poll GET /transaction (max 30 polls / 2s)");
    let tx_query_url_base = format!("{RELAYER_URL}/transaction");

    for attempt in 0..30 {
        let tx_url = format!("{tx_query_url_base}?id={tx_id}");
        let poll_resp = client
            .get(&tx_url)
            .header("RELAYER_API_KEY", &api_key)
            .header("RELAYER_API_KEY_ADDRESS", api_key_address_str.as_str())
            .send()
            .await
            .with_context(|| format!("transaction poll GET failed: {tx_url}"))?;

        let poll_status = poll_resp.status();
        let poll_text = poll_resp
            .text()
            .await
            .with_context(|| format!("transaction poll body read failed (HTTP {poll_status})"))?;

        if !poll_status.is_success() {
            bail!("transaction {tx_url} HTTP {poll_status}: {poll_text}");
        }

        let rows: Vec<RelayerTxRow> =
            serde_json::from_str(&poll_text).with_context(|| {
                format!("transaction JSON parse failed (HTTP {poll_status}): {poll_text}")
            })?;

        let row = rows
            .into_iter()
            .find(|r| r.transaction_id == tx_id)
            .context("transaction poll: no row matching transactionID")?;

        match row.state.as_str() {
            "STATE_CONFIRMED" => {
                let tx_hash = row.transaction_hash.unwrap_or_default();
                println!(
                    "redeemer: SUCCESS condition_id={} txHash={}",
                    cli.condition_id, tx_hash
                );
                return Ok(0);
            }
            "STATE_FAILED" | "STATE_INVALID" => {
                let tx_hash = row
                    .transaction_hash
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "-".to_string());
                println!(
                    "redeemer: FAILED condition_id={} state={} txHash={}",
                    cli.condition_id, row.state, tx_hash
                );
                return Ok(1);
            }
            _ => {}
        }

        if attempt + 1 < 30 {
            sleep(Duration::from_secs(2)).await;
        }
    }

    println!(
        "redeemer: TIMEOUT condition_id={} after 30 polls",
        cli.condition_id
    );
    Ok(2)
}

fn parse_private_key_signer(pk_hex: &str) -> Result<PrivateKeySigner> {
    let hex = pk_hex.strip_prefix("0x").unwrap_or(pk_hex);
    let key_str = format!("0x{hex}");
    key_str
        .parse::<PrivateKeySigner>()
        .with_context(|| "invalid POLY_PRIVATE_KEY (parse PrivateKeySigner)".to_string())
}

fn parse_condition_hex(s: &str) -> Result<B256> {
    if s.len() != 66 || !s.starts_with("0x") {
        bail!("expected 0x-prefixed 32-byte condition id (66 chars), got len {}", s.len());
    }
    let bytes =
        ::hex::decode(s.strip_prefix("0x").unwrap_or(s)).context("condition id hex")?;
    if bytes.len() != 32 {
        bail!("condition id must be 32 bytes, got {}", bytes.len());
    }
    Ok(B256::from_slice(&bytes))
}

fn build_struct_hash(
    from_addr: Address,
    proxy_factory_addr: Address,
    encoded_data: &[u8],
    tx_fee: U256,
    gas_price: U256,
    gas_limit: U256,
    nonce: U256,
    relay_hub_addr: Address,
    relay_addr: Address,
) -> B256 {
    let mut buf = Vec::with_capacity(
        4 + 20 + 20 + encoded_data.len() + 32 * 4 + 20 + 20,
    );
    buf.extend_from_slice(b"rlx:");
    buf.extend_from_slice(from_addr.as_slice());
    buf.extend_from_slice(proxy_factory_addr.as_slice());
    buf.extend_from_slice(encoded_data);
    buf.extend_from_slice(&tx_fee.to_be_bytes::<32>());
    buf.extend_from_slice(&gas_price.to_be_bytes::<32>());
    buf.extend_from_slice(&gas_limit.to_be_bytes::<32>());
    buf.extend_from_slice(&nonce.to_be_bytes::<32>());
    buf.extend_from_slice(relay_hub_addr.as_slice());
    buf.extend_from_slice(relay_addr.as_slice());
    keccak256(&buf)
}
