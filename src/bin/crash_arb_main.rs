//! Paper crash-arb runner: 5m Polymarket markets + Binance + RTDS oracle.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;

use lag_arb_rs::binance::BinanceClient;
use lag_arb_rs::crash_arb::CrashArbStrategy;
use lag_arb_rs::oracle::OracleClient;
use lag_arb_rs::polymarket::{ClobClient, GammaClient, MarketDuration, MarketManager};
use lag_arb_rs::tui::{SharedStatus, StatusSnapshot};
use tokio::sync::RwLock;

#[derive(Parser, Debug)]
#[command(name = "crash_arb")]
#[command(about = "Paper crash-arb on 5m BTC (or --coin) Polymarket markets")]
struct Cli {
    #[arg(long, default_value = "BTC")]
    coin: String,

    #[arg(long, default_value_t = 5.0)]
    size: f64,

    /// Paper trading (default). Pass `--no-paper` to disable (CLOB remains a stub).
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
    println!("paper: {}\n", cli.paper);

    let gamma = GammaClient::new_default()?;
    match gamma.get_current_5m_market(&coin).await? {
        Some(_) => println!("Discovered active 5m market for {} via Gamma.", coin),
        None => {
            eprintln!("No active 5m market found for {}. Exiting.", coin);
            std::process::exit(1);
        }
    }

    let mut manager_raw = MarketManager::new(
        coin.clone(),
        gamma,
        MarketDuration::FiveMin,
        15,
        true,
    );
    let mut book_rx = manager_raw.subscribe_books();
    manager_raw.start().await?;
    let manager = Arc::new(manager_raw);

    if tokio::time::timeout(Duration::from_secs(5), book_rx.recv())
        .await
        .is_err()
    {
        eprintln!("Timed out waiting for initial Polymarket orderbook data.");
        std::process::exit(1);
    }
    println!("Received initial Polymarket orderbook snapshot.");

    let (mut binance_client, binance_rx) = BinanceClient::new(&coin);
    tokio::spawn(async move {
        binance_client.run().await;
    });

    let (oracle_client, oracle_rx) = OracleClient::new(&coin);
    tokio::spawn(async move {
        oracle_client.run().await;
    });

    let clob = ClobClient::new_stub();
    let status: SharedStatus = Arc::new(RwLock::new(StatusSnapshot {
        coin: coin.clone(),
        paper: cli.paper,
        ..StatusSnapshot::default()
    }));

    let mut strategy = CrashArbStrategy::new(
        manager.clone(),
        clob,
        binance_rx,
        oracle_rx,
        status,
        cli.paper,
        cli.size,
    )?;

    println!("Running crash_arb strategy. Press Ctrl+C to stop.\n");

    let run_res = strategy.run().await;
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
