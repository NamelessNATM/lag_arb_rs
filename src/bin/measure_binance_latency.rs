use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::Parser;
use futures_util::StreamExt;
use serde::Deserialize;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

#[derive(Parser, Debug)]
#[command(name = "measure_binance_latency")]
#[command(about = "Measure receive-to-parse latency from Binance USDT-M futures aggTrade stream")]
struct Cli {
    /// Measurement duration in seconds (default: 60 minutes).
    #[arg(long, default_value_t = 60 * 60)]
    duration_secs: u64,

    /// Attempt to pin this process to CPU core 0 (Linux only).
    #[arg(long, default_value_t = true)]
    pin_cpu0: bool,
}

#[derive(Debug, Deserialize)]
struct AggTradeMsg<'a> {
    /// Binance event time (ms since epoch)
    #[serde(rename = "E")]
    event_time_ms: i64,
    /// Trade time (ms since epoch)
    #[serde(rename = "T")]
    trade_time_ms: i64,
    /// Aggregate trade id
    #[serde(rename = "a")]
    agg_trade_id: i64,
    /// Price (string in Binance payload)
    #[serde(rename = "p")]
    price: &'a str,
}

#[derive(Clone, Copy, Debug)]
struct Sample {
    received_at_ms: i64,
    delta_t_ms: i64,
    delta_e_ms: i64,
}

fn now_ms_i64() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0))
        .as_millis() as i64
}

fn percentile_sorted(sorted: &[i64], p: f64) -> i64 {
    debug_assert!(!sorted.is_empty());
    let n = sorted.len() as f64;
    let rank = (p * n).ceil().max(1.0) as usize; // 1..=n
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[idx]
}

fn summarize(name: &str, deltas_t: &[i64], deltas_e: &[i64], window_secs: f64) {
    if deltas_t.is_empty() {
        println!(
            "[{name}] n=0 | delta_T_ms: (no data) | delta_E_ms: (no data) | rate=0.00 msg/s"
        );
        return;
    }

    let mut t = deltas_t.to_vec();
    t.sort_unstable();
    let mut e = deltas_e.to_vec();
    e.sort_unstable();

    let n = t.len();
    let p10 = percentile_sorted(&t, 0.10);
    let p25 = percentile_sorted(&t, 0.25);
    let p50 = percentile_sorted(&t, 0.50);
    let p75 = percentile_sorted(&t, 0.75);
    let p90 = percentile_sorted(&t, 0.90);
    let p99 = percentile_sorted(&t, 0.99);
    let e50 = percentile_sorted(&e, 0.50);
    let e99 = percentile_sorted(&e, 0.99);

    let rate = (n as f64) / window_secs.max(1e-9);
    println!(
        "[{name}] n={n} | delta_T_ms p10={p10} p25={p25} p50={p50} p75={p75} p90={p90} p99={p99} | delta_E_ms p50={e50} p99={e99} | rate={rate:.2} msg/s"
    );
}

async fn verify_clock_sync() -> Result<()> {
    let output = Command::new("chronyc")
        .args(["tracking"])
        .output()
        .context("failed to run `chronyc tracking` (is chrony installed and chronyc in PATH?)")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        anyhow::bail!(
            "`chronyc tracking` failed (exit {})\nstdout: {}\nstderr: {}",
            output.status,
            stdout.trim(),
            stderr.trim()
        );
    }

    let text = String::from_utf8(output.stdout)
        .context("`chronyc tracking` output was not valid UTF-8")?;

    // Example line:
    // RMS offset     : 0.000007875 seconds
    let rms_seconds: f64 = text
        .lines()
        .find_map(|line| {
            let line = line.trim();
            if !line.starts_with("RMS offset") {
                return None;
            }
            let (_k, v) = line.split_once(':')?;
            let first_token = v.trim().split_whitespace().next()?;
            first_token.parse::<f64>().ok()
        })
        .with_context(|| {
            format!(
                "failed to parse RMS offset from `chronyc tracking` output (expected a line like `RMS offset     : 0.000007875 seconds`)\nOutput:\n{}",
                text.trim()
            )
        })?;

    let rms_ms = rms_seconds.abs() * 1000.0;
    if rms_ms > 1.0 {
        anyhow::bail!(
            "clock sync BAD: RMS offset {:.3}ms exceeds 1.000ms (chrony authoritative sync state)",
            rms_ms
        );
    }
    println!("clock sync OK: RMS offset {:.3}ms", rms_ms);
    Ok(())
}

#[cfg(target_os = "linux")]
fn pin_to_cpu0() -> Result<()> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(0, &mut set);
        let rc = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            anyhow::bail!("sched_setaffinity failed: {e}");
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn pin_to_cpu0() -> Result<()> {
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    verify_clock_sync().await?;

    if cli.pin_cpu0 {
        if let Err(e) = pin_to_cpu0() {
            eprintln!("WARNING: failed to pin to CPU0: {e}");
        } else {
            println!("Pinned to CPU core 0 (best-effort).");
        }
    }

    let start_ms = now_ms_i64();
    let stop_ms = start_ms + (cli.duration_secs as i64) * 1000;
    let out_path = format!("/tmp/binance_latency_{}.csv", start_ms);
    println!("Writing CSV to {}", out_path);

    let mut out = BufWriter::new(File::create(&out_path).context("create output csv")?);
    out.write_all(b"received_at_ms,E,T,a,p,delta_E_ms,delta_T_ms\n")
        .context("write csv header")?;
    out.flush().ok();

    let url = "wss://fstream.binance.com/ws/btcusdt@aggTrade";
    println!("Connecting WS {}", url);
    let (ws, _resp) = connect_async(url).await.context("connect_async")?;
    let (_write, mut read) = ws.split();

    let mut window: VecDeque<Sample> = VecDeque::with_capacity(50_000);
    let mut all_delta_t: Vec<i64> = Vec::with_capacity(200_000);
    let mut all_delta_e: Vec<i64> = Vec::with_capacity(200_000);

    let mut tmp_t: Vec<i64> = Vec::with_capacity(50_000);
    let mut tmp_e: Vec<i64> = Vec::with_capacity(50_000);
    let mut csv_line = String::with_capacity(128);

    let mut next_report_ms = start_ms + 60_000;

    loop {
        let now_ms = now_ms_i64();
        if now_ms >= stop_ms {
            break;
        }

        let sleep_ms = (next_report_ms - now_ms).max(0) as u64;
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(sleep_ms)), if sleep_ms > 0 => {
                // report below
            }
            maybe_msg = read.next() => {
                let Some(msg_res) = maybe_msg else {
                    eprintln!("WS stream ended.");
                    break;
                };
                let msg = match msg_res {
                    Ok(m) => m,
                    Err(e) => {
                        eprintln!("WS read error: {e}");
                        break;
                    }
                };

                let text = match msg {
                    Message::Text(t) => t,
                    Message::Binary(b) => match String::from_utf8(b) {
                        Ok(t) => t,
                        Err(_) => continue,
                    },
                    Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
                    Message::Close(frame) => {
                        eprintln!("WS closed: {:?}", frame);
                        break;
                    }
                };

                let parsed: AggTradeMsg<'_> = match serde_json::from_str(&text) {
                    Ok(v) => v,
                    Err(_) => continue,
                };

                // Hot path: take receive timestamp after parsing is complete.
                let received_at_ms = now_ms_i64();
                let delta_e_ms = received_at_ms - parsed.event_time_ms;
                let delta_t_ms = received_at_ms - parsed.trade_time_ms;

                let _price: f64 = match parsed.price.parse() {
                    Ok(v) => v,
                    Err(_) => continue,
                };

                csv_line.clear();
                use std::fmt::Write as _;
                let _ = write!(
                    &mut csv_line,
                    "{},{},{},{},{},{},{}\n",
                    received_at_ms,
                    parsed.event_time_ms,
                    parsed.trade_time_ms,
                    parsed.agg_trade_id,
                    parsed.price,
                    delta_e_ms,
                    delta_t_ms
                );
                out.write_all(csv_line.as_bytes()).ok();

                window.push_back(Sample {
                    received_at_ms,
                    delta_t_ms,
                    delta_e_ms,
                });
                all_delta_t.push(delta_t_ms);
                all_delta_e.push(delta_e_ms);

                let cutoff = received_at_ms - 60_000;
                while let Some(front) = window.front().copied() {
                    if front.received_at_ms < cutoff {
                        window.pop_front();
                    } else {
                        break;
                    }
                }
            }
        }

        let now_ms = now_ms_i64();
        if now_ms >= next_report_ms {
            tmp_t.clear();
            tmp_e.clear();
            tmp_t.extend(window.iter().map(|s| s.delta_t_ms));
            tmp_e.extend(window.iter().map(|s| s.delta_e_ms));
            summarize("last_60s", &tmp_t, &tmp_e, 60.0);

            out.flush().ok();
            next_report_ms += 60_000;
        }
    }

    out.flush().ok();

    summarize(
        "full_run",
        &all_delta_t,
        &all_delta_e,
        (cli.duration_secs as f64).max(1e-9),
    );
    println!("CSV written to {}", out_path);
    Ok(())
}

