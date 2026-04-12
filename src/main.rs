//! Lag arbitrage bot: Binance leads Polymarket; buy on Binance move, sell when PM catches up.
//! Config from .env (POLY_*) and CLI args.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use tokio::signal;

use lag_arb_rs::bootstrap;
use lag_arb_rs::config::{Config, ConfigError};
use lag_arb_rs::polymarket::{ClobClient, MarketDuration};
use lag_arb_rs::strategy::LagArbStrategy;
use lag_arb_rs::tui::{run_tui, SharedStatus, StatusSnapshot};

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

    let gamma = bootstrap::connect_gamma()?;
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

    let manager = match bootstrap::start_market_manager(
        config.coin.clone(),
        gamma,
        MarketDuration::FifteenMin,
        30,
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

    let clob_client = ClobClient::new_stub();

    let binance_rx = bootstrap::spawn_binance(&config.coin);
    let oracle_rx = bootstrap::spawn_oracle(&config.coin);

    let status: SharedStatus = Arc::new(tokio::sync::RwLock::new(StatusSnapshot {
        coin: config.coin.clone(),
        paper: config.paper,
        ..StatusSnapshot::default()
    }));

    let mut strategy = LagArbStrategy::new(
        config,
        manager.clone(),
        clob_client,
        binance_rx,
        oracle_rx,
        status.clone(),
    );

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

    tui_handle.abort();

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
