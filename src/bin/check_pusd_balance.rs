//! Read-only helper: query pUSD ERC-20 balance for the configured Polymarket funder.
//!
//! Intended use: validate that the trading wallet (signature_type=1 proxy / signature_type=2 safe)
//! has sufficient pUSD collateral before running live tooling.

use std::env;

use anyhow::{anyhow, Context, Result};
use clap::Parser;

use alloy::primitives::Address;

use lag_arb_rs::pusd_balance::{fetch_pusd_balance, PUSD_TOKEN_ADDRESS};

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

    let bal_pusd = fetch_pusd_balance(&rpc_url, &addr_str).await?;

    println!("pUSD token:   {PUSD_TOKEN_ADDRESS}");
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
