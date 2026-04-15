//! Crash-arb runner: 5m Polymarket markets + Binance + RTDS oracle.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;

use lag_arb_rs::bootstrap;
use lag_arb_rs::config::{Config, ConfigError};
use lag_arb_rs::crash_arb::{CrashArbConfig, CrashArbStrategy};
use lag_arb_rs::polymarket::{ClobClient, MarketDuration};
use lag_arb_rs::tui::{run_tui, SharedStatus, StatusSnapshot};
use tokio::sync::RwLock;

#[derive(Parser, Debug)]
#[command(name = "crash_arb")]
#[command(about = "Paper liquidity-imbalance arb on 5m Polymarket markets (Binance + RTDS oracle)")]
struct Cli {
    #[arg(long, default_value = "BTC")]
    coin: String,

    #[arg(long, default_value_t = 5.0)]
    size: f64,

    /// Reserved for future depth checks (Strategy 3 arms on YES/NO ask liquidity ratio, not this).
    #[arg(long, default_value_t = 1.0)]
    min_liquidity_usdc: f64,

    /// Reject entry if touch ask exceeds this price.
    #[arg(long, default_value_t = 0.60)]
    max_fill_price: f64,

    /// Paper trading (default). Pass `--no-paper` for live prep (still requires CLOB impl).
    #[arg(
        long = "no-paper",
        default_value_t = true,
        action = clap::ArgAction::SetFalse
    )]
    paper: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let cli = Cli::parse();
    let coin = cli.coin.to_uppercase();
    match coin.as_str() {
        "BTC" | "ETH" | "SOL" | "XRP" => {}
        other => anyhow::bail!("Unsupported --coin {other}. Use BTC, ETH, SOL, or XRP."),
    }

    println!("=== crash_arb (5m) ===");
    println!("coin:  {}", coin);
    println!("size:  {} USDC", cli.size);
    println!("min_liquidity_usdc: {}", cli.min_liquidity_usdc);
    println!("max_fill_price: {}", cli.max_fill_price);
    println!("paper: {}\n", cli.paper);

    if !cli.paper {
        match Config::from_env() {
            Ok(c) => {
                println!("Live prep: POLY_* loaded (clob_host={}, chain_id={}).", c.clob_host, c.chain_id);
                println!("  safe_address: {}...\n", &c.safe_address[..10.min(c.safe_address.len())]);
            }
            Err(e) => {
                eprintln!("Config error (required when --no-paper): {}", e);
                match e {
                    ConfigError::MissingEnv(name) => {
                        eprintln!("  Set {} in .env or environment.", name);
                    }
                    ConfigError::Invalid { key, message } => {
                        eprintln!("  {}: {}", key, message);
                    }
                }
                std::process::exit(1);
            }
        }
    }

    let gamma = bootstrap::connect_gamma()?;
    match gamma.get_current_5m_market(&coin).await? {
        Some(_) => println!("Discovered active 5m market for {} via Gamma.", coin),
        None => {
            eprintln!("No active 5m market found for {}. Exiting.", coin);
            std::process::exit(1);
        }
    }

    let manager = match bootstrap::start_market_manager(
        coin.clone(),
        gamma,
        MarketDuration::FiveMin,
        15,
        Duration::from_secs(5),
    )
    .await
    {
        Ok(m) => m,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    };
    println!("Received initial Polymarket orderbook snapshot.");

    let binance_rx = bootstrap::spawn_binance(&coin);
    let oracle_rx = bootstrap::spawn_oracle(&coin);

    let clob = ClobClient::new_stub();
    let status: SharedStatus = Arc::new(RwLock::new(StatusSnapshot {
        coin: coin.clone(),
        paper: cli.paper,
        ..StatusSnapshot::default()
    }));

    let cfg = CrashArbConfig {
        position_size_usdc: cli.size,
        min_fill_usdc: cli.min_liquidity_usdc,
        max_fill_price: cli.max_fill_price,
    };

    let mut strategy = CrashArbStrategy::new(
        coin.clone(),
        manager.clone(),
        clob,
        binance_rx,
        oracle_rx,
        status.clone(),
        cli.paper,
        cfg,
    )?;

    let tui_handle = tokio::spawn({
        let status = status.clone();
        let manager = manager.clone();
        async move {
            run_tui(status, manager).await;
        }
    });

    println!("Running crash_arb strategy. Press Ctrl+C to stop.\n");

    let run_res = strategy.run().await;
    tui_handle.abort();
    if let Err(e) = run_res {
        eprintln!("Strategy error: {e}");
    }

    let s = strategy.session_stats();
    let closed = s.wins + s.losses;
    let win_rate = if closed == 0 {
        0.0
    } else {
        (s.wins as f64 / closed as f64) * 100.0
    };

    println!("\nSession summary:");
    println!("  opportunities_seen: {}", s.opportunities_seen);
    println!("  trades_taken:       {}", s.trades_taken);
    println!("  wins:               {}", s.wins);
    println!("  losses:             {}", s.losses);
    println!("  win_rate:           {:.2}%", win_rate);
    println!("  total_pnl_usdc:     {:.6}", s.total_pnl_usdc);

    Ok(())
}
