//! Lag arbitrage bot: Binance leads Polymarket; buy on Binance move, sell when PM catches up.
//! Config from .env (POLY_*) and CLI args.

mod config;
mod polymarket;
mod oracle;
mod sizing;
mod binance;
mod strategy;
mod tui;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use tokio::signal;

use config::{Config, ConfigError};
use polymarket::{ClobClient, GammaClient, MarketDuration, MarketManager};
 use polymarket::signer::OrderSigner;
use binance::BinanceClient;
use oracle::OracleClient;
use strategy::LagArbStrategy;
 use tui::{run_tui, SharedStatus, StatusSnapshot};

#[derive(Parser, Debug)]
#[command(name = "lag_arb_rs")]
#[command(about = "Binance-Polymarket lag arbitrage bot")]
struct Cli {
    /// Coin symbol (ETH, BTC, SOL, XRP, etc.)
    #[arg(long, default_value = "ETH")]
    coin: String,

    /// Order size in USDC
    #[arg(long, default_value = "5")]
    size: f64,

    /// Max hold time in seconds before time-stop sell
    #[arg(long, default_value = "2")]
    time_stop: u64,

    /// Paper mode: log orders, do not send to CLOB
    #[arg(long)]
    paper: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    let cli = Cli::parse();

    if cli.coin.eq_ignore_ascii_case("SOL") {
        eprintln!("Error: coin SOL is not supported. Exiting.");
        std::process::exit(1);
    }

    let default_time_stop = 1;
    let effective_time_stop = if cli.time_stop == default_time_stop {
        match cli.coin.as_str() {
            "XRP" => 5,
            "BTC" | "ETH" => default_time_stop,
            _ => default_time_stop,
        }
    } else {
        cli.time_stop
    };

    let config = match Config::from_env() {
        Ok(c) => c.with_cli(cli.coin.clone(), cli.size, effective_time_stop, cli.paper),
        Err(e) => {
            eprintln!("Config error: {}", e);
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
    };

    println!("lag_arb_rs config:");
    println!("  coin:          {}", config.coin);
    println!("  size:          {} USDC", config.size);
    println!("  time_stop:     {}s", config.time_stop_secs);
    println!("  paper:         {}", config.paper);
    println!("  clob_host:     {}", config.clob_host);
    println!("  chain_id:      {}", config.chain_id);
    println!("  safe_address:  {}...", &config.safe_address[..10]);

    // Validate that there is an active 15m market before booting the rest of the system.
    let gamma = GammaClient::new_default()?;
    match gamma.get_current_15m_market(&config.coin).await? {
        Some(_) => {
            println!("Discovered active 15m market for {} via Gamma.", config.coin);
        }
        None => {
            eprintln!(
                "No active 15m market found for {}. Exiting.",
                config.coin
            );
            std::process::exit(1);
        }
    }

    // Start MarketManager (Gamma poller + Polymarket WS).
    let mut manager_raw = MarketManager::new(
        config.coin.clone(),
        gamma,
        MarketDuration::FifteenMin,
        30,
        true,
    );
    // Subscribe to books before starting to avoid racing the initial snapshot.
    let mut book_rx = manager_raw.subscribe_books();
    manager_raw.start().await?;
    let manager = Arc::new(manager_raw);

    // Wait for first book snapshot so we do not trade on empty data.
    if tokio::time::timeout(Duration::from_secs(5), book_rx.recv())
        .await
        .is_err()
    {
        eprintln!("Timed out waiting for initial Polymarket orderbook data.");
        std::process::exit(1);
    }
    println!("Received initial Polymarket orderbook snapshot.");

    // Pre-flight: signer and CLOB client.
    let signer = OrderSigner::new(&config.private_key)
        .map_err(|e| anyhow::anyhow!("failed to create OrderSigner: {}", e))?;
    let signer_address_hex = format!("{:#x}", signer.address);
    let clob_client = ClobClient::new_stub();

    // Binance WebSocket client (leading signal).
    let (mut binance_client, binance_rx) = BinanceClient::new(&config.coin);
    tokio::spawn(async move {
        binance_client.run().await;
    });

    // Polymarket Oracle/Asset price feed (RTDS) for exit logic.
    let (oracle_client, oracle_rx) = OracleClient::new(&config.coin);
    tokio::spawn(async move {
        oracle_client.run().await;
    });

    // Shared status for TUI; strategy updates this, TUI only reads and renders.
    let status: SharedStatus = Arc::new(tokio::sync::RwLock::new(StatusSnapshot {
        coin: config.coin.clone(),
        paper: config.paper,
        ..StatusSnapshot::default()
    }));

    // Strategy: consumes Binance + Oracle + Polymarket feeds and places CLOB orders.
    let mut strategy = LagArbStrategy::new(
        config,
        manager.clone(),
        clob_client,
        binance_rx,
        oracle_rx,
        status.clone(),
    );

    // Spawn TUI renderer (off the hot path).
    let tui_handle = {
        let status_clone = status.clone();
        let manager_clone = manager.clone();
        tokio::spawn(async move {
            run_tui(status_clone, manager_clone).await;
        })
    };

    println!("\nStarting lag-arb strategy. Press Ctrl+C to stop.");

    tokio::select! {
        res = strategy.run() => {
            if let Err(e) = res {
                eprintln!("Strategy exited with error: {}", e);
            } else {
                println!("Strategy run completed.");
            }
        }
        _ = signal::ctrl_c() => {
            println!("\nCtrl+C received, shutting down strategy...");
        }
    }

    // Stop TUI task.
    tui_handle.abort();

    // Print simple session summary.
    let stats = &strategy.stats;
    let win_rate = if stats.trades_closed == 0 {
        0.0
    } else {
        (stats.winning_trades as f64 / stats.trades_closed as f64) * 100.0
    };
    println!("\nSession summary:");
    println!("  trades_opened:  {}", stats.trades_opened);
    println!("  trades_closed:  {}", stats.trades_closed);
    println!("  winning_trades: {}", stats.winning_trades);
    println!("  losing_trades:  {}", stats.losing_trades);
    println!("  total_pnl_usdc: {:.6}", stats.total_pnl_usdc);
    println!("  win_rate:       {:.2}%", win_rate);

    Ok(())
}
