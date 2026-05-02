//! Lag arbitrage bot: Binance leads Polymarket; BUY-only scaffold (no exits).
//! Config from .env (POLY_*) and CLI args.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use tokio::signal;
use tokio::sync::broadcast;

use lag_arb_rs::bootstrap;
use lag_arb_rs::feeds::{
    BinanceHawkesKappaFeed, BinanceMarkovFeed, BinanceOfiFeed, BinanceVarSiFeed, BinanceVpinFeed,
};
use lag_arb_rs::feeds::binance_var_si::VarSiSnapshot;
use lag_arb_rs::config::{Config, ConfigError};
use lag_arb_rs::polymarket::{ClobClient, LiveClob, MarketDuration};
use lag_arb_rs::strategy::LagArbStrategy;

#[derive(Parser, Debug)]
#[command(name = "lag_arb_rs")]
#[command(about = "Binance-Polymarket lag arbitrage bot")]
struct Cli {
    /// Coin symbol (ETH, BTC, SOL, XRP, etc.)
    #[arg(long, default_value = "ETH")]
    coin: String,

    /// Order size in pUSD
    #[arg(long, default_value = "5")]
    size: f64,

    /// Paper mode: log orders, do not send to CLOB
    #[arg(long)]
    paper: bool,

    /// Minimum edge `(fair - best_ask)` for buys; default 0.01. Pace-aware logic may require more when ahead of the spend curve (`PACE_EDGE_SLOPE`).
    #[arg(long, default_value = "0.01")]
    edge_floor: f64,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    // Install a process-wide default rustls CryptoProvider before any TLS handshake.
    // Required because the dep graph activates both `aws-lc-rs` and `ring` provider
    // features on rustls 0.23, which otherwise panics on first use.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let cli = Cli::parse();

    if cli.coin.eq_ignore_ascii_case("SOL") {
        eprintln!("Error: coin SOL is not supported. Exiting.");
        std::process::exit(1);
    }

    let config = match Config::from_env_for_mode(cli.paper) {
        Ok(c) => c.with_cli(cli.coin.clone(), cli.size, cli.paper, cli.edge_floor),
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
    println!("  size:          {} pUSD", config.size);
    println!("  paper:         {}", config.paper);
    println!("  edge_floor:    {}", config.edge_floor);
    println!("  clob_host:     {}", config.clob_host);
    println!("  chain_id:      {}", config.chain_id);
    if config.safe_address.is_empty() {
        println!("  safe_address:  <unset>");
    } else {
        println!("  safe_address:  {}...", &config.safe_address[..10]);
    }

    let gamma = bootstrap::connect_gamma()?;
    match gamma.get_current_5m_market(&config.coin).await? {
        Some(_) => {
            println!("Discovered active 5m market for {} via Gamma.", config.coin);
        }
        None => {
            eprintln!(
                "No active 5m market found for {}. Exiting.",
                config.coin
            );
            std::process::exit(1);
        }
    }

    let manager = match bootstrap::start_market_manager(
        config.coin.clone(),
        gamma,
        MarketDuration::FiveMin,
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

    // In live mode, derive an L2 API key and build the shared LiveClob executor.
    // Paper mode skips this so it can run without credentials.
    let live_clob: Option<Arc<LiveClob>> = if config.paper {
        None
    } else {
        match LiveClob::new(
            &config.private_key,
            &config.safe_address,
            &config.clob_host,
            config.chain_id,
            config.signature_type,
        )
        .await
        {
            Ok(c) => Some(Arc::new(c)),
            Err(e) => {
                eprintln!("Failed to initialize LiveClob (live mode): {e}");
                std::process::exit(1);
            }
        }
    };
    if let Some(ref lc) = live_clob {
        let _heartbeat = lc.spawn_heartbeat();
        println!("LiveClob ready (L2 API key derived; heartbeat task spawned).");
    } else {
        println!("LiveClob: skipped (paper mode).");
    }

    let (spot_rx, closed_kline_rx) = bootstrap::spawn_binance_spot_snapshots(&config.coin);

    let var_si_rx = if config.coin.eq_ignore_ascii_case("BTC") {
        let (ofi_feed, ofi_rx) = BinanceOfiFeed::new();
        let _ofi_h = ofi_feed.start();
        let (vpin_feed, vpin_rx) = BinanceVpinFeed::new();
        let _vpin_h = vpin_feed.start();
        let (hawkes_feed, hawkes_rx) = BinanceHawkesKappaFeed::new();
        tokio::spawn(async move { hawkes_feed.run().await });
        let (markov_feed, markov_rx) = BinanceMarkovFeed::new();
        tokio::spawn(async move { markov_feed.run().await });
        let (var_si_feed, var_si_rx) = BinanceVarSiFeed::new();
        tokio::spawn(var_si_feed.run(ofi_rx, vpin_rx, hawkes_rx, markov_rx));
        var_si_rx
    } else {
        let (dummy_tx, var_si_rx) = broadcast::channel::<VarSiSnapshot>(512);
        tokio::spawn(async move {
            let _hold = dummy_tx;
            std::future::pending::<()>().await;
        });
        var_si_rx
    };

    let mut strategy = match LagArbStrategy::new(
        config,
        manager.clone(),
        clob_client,
        live_clob,
        spot_rx,
        closed_kline_rx,
    )
    .await
    {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Failed to initialize strategy: {e}");
            std::process::exit(1);
        }
    };

    strategy.bootstrap_binance_resolution_backfill().await;

    println!("\nStarting lag-arb strategy. Press Ctrl+C to stop.");

    tokio::select! {
        res = strategy.run(var_si_rx) => {
            if let Err(e) = res {
                eprintln!("Strategy exited with error: {}", e);
                // Phase 4 kill-switch should hard-stop trading; exit non-zero.
                std::process::exit(2);
            } else {
                println!("Strategy run completed.");
            }
        }
        _ = signal::ctrl_c() => {
            println!("\nCtrl+C received, shutting down strategy...");
        }
    }

    strategy.shutdown();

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
    println!("  total_pnl_pusd: {:.6}", stats.total_pnl_pusd);
    println!("  win_rate:       {:.2}%", win_rate);

    Ok(())
}

