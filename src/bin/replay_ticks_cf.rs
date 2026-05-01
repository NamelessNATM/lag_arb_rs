//! Replay Phase5 tick CSV under counterfactual gate configs (drift band, tau ceiling).
//!
//! Usage:
//!   cargo run --release --bin replay_ticks_cf -- state/logs/phase5/ticks_2026-04-28.csv

use csv::StringRecord;
use lag_arb_rs::signals::fair_price::{fair_price_up, FairPriceParams};
use std::env;
use std::path::PathBuf;

/// Up-only path matches `eval_signal` in `strategy.rs` (favored side fixed to Up).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct QuoteFingerprint {
    best_ask_cents: i64,
    fair_cents: i64,
    time_left_bucket_s: i64,
}

const BTC_5M_PARAMS: FairPriceParams = FairPriceParams {
    sigma_bps_per_sqrt_s: 0.581,
    mu_bps_per_s: 0.0,
};

#[cfg(test)]
use static_assertions::const_assert;

#[cfg(test)]
const_assert!(BTC_5M_PARAMS.sigma_bps_per_sqrt_s == 0.581);
#[cfg(test)]
const_assert!(BTC_5M_PARAMS.mu_bps_per_s == 0.0);

const PRICE_CEILING: f64 = 0.49;

#[derive(Clone, Copy)]
struct Scenario {
    name: &'static str,
    drift_min_bps: f64,
    drift_max_bps: f64,
    allow_zero_drift: bool,
    tau_max_s: i64,
}

const WINDOW_SEC: i64 = 300;
const TRADABLE_HEAD_SEC: i64 = 60;
const TAU_MAX_S: i64 = WINDOW_SEC - TRADABLE_HEAD_SEC;

const SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "A drift[1,10] tau<=240",
        drift_min_bps: 1.0,
        drift_max_bps: 10.0,
        allow_zero_drift: false,
        tau_max_s: TAU_MAX_S,
    },
    Scenario {
        name: "B drift[0,10] tau<=240",
        drift_min_bps: 0.0,
        drift_max_bps: 10.0,
        allow_zero_drift: true,
        tau_max_s: TAU_MAX_S,
    },
];

fn round_to_cents(x: f64) -> i64 {
    (x * 100.0).round() as i64
}

fn time_left_bucket_30s(tau_s: i64) -> i64 {
    (((tau_s as f64) / 30.0).round() as i64) * 30
}

fn slug_ts_from_slug(slug: &str) -> Option<i64> {
    slug.strip_prefix("btc-updown-5m-")?
        .parse::<i64>()
        .ok()
}

fn drift_passes(sc: Scenario, d: f64) -> bool {
    if !d.is_finite() {
        return false;
    }
    if d < 0.0 {
        return false;
    }
    if d == 0.0 && !sc.allow_zero_drift {
        return false;
    }
    d >= sc.drift_min_bps && d <= sc.drift_max_bps
}

fn row_passes_data_price(record: &StringRecord, headers: &csv::StringRecord) -> Option<(bool, bool)> {
    let po = field_bool(record, headers, "price_ok")?;
    let dok = field_bool(record, headers, "data_ok")?;
    Some((po, dok))
}

fn field_bool(record: &StringRecord, headers: &csv::StringRecord, name: &str) -> Option<bool> {
    let idx = headers.iter().position(|h| h == name)?;
    let s = record.get(idx)?.trim();
    Some(s.eq_ignore_ascii_case("true"))
}

fn field_f64(record: &StringRecord, headers: &csv::StringRecord, name: &str) -> Option<f64> {
    let idx = headers.iter().position(|h| h == name)?;
    let s = record.get(idx)?.trim();
    if s.is_empty() {
        return None;
    }
    s.parse().ok()
}

fn field_i64(record: &StringRecord, headers: &csv::StringRecord, name: &str) -> Option<i64> {
    let idx = headers.iter().position(|h| h == name)?;
    let s = record.get(idx)?.trim();
    if s.is_empty() {
        return None;
    }
    s.parse().ok()
}

fn field_str<'a>(record: &'a StringRecord, headers: &csv::StringRecord, name: &str) -> Option<&'a str> {
    let idx = headers.iter().position(|h| h == name)?;
    record.get(idx)
}

/// Returns true if this row would emit a new fingerprint (same as live post-eval path).
fn replay_scenario(
    rows: &[(StringRecord, i64)], // sorted by timestamp_ms, slug_ts for stable ordering
    headers: &csv::StringRecord,
    sc: Scenario,
) -> u64 {
    let mut last_fp: Option<QuoteFingerprint> = None;
    let mut fires: u64 = 0;

    for (record, _ts) in rows {
        let slug = match field_str(record, headers, "market_slug") {
            Some(s) if s.starts_with("btc-updown-5m-") => s,
            _ => continue,
        };

        let kline_ms = field_i64(record, headers, "binance_spot_kline_start_ms");
        let slug_ts = slug_ts_from_slug(slug);
        if let (Some(st), Some(km)) = (slug_ts, kline_ms) {
            if st != km / 1000 {
                continue;
            }
        }

        let (price_ok, data_ok) = match row_passes_data_price(record, headers) {
            Some(x) => x,
            None => continue,
        };
        if !price_ok || !data_ok {
            continue;
        }

        let d = match field_f64(record, headers, "drift_bps_raw") {
            Some(v) => v,
            None => continue,
        };

        let tau_s = match field_i64(record, headers, "time_left_ms") {
            Some(ms) => ms / 1000,
            None => continue,
        };

        if !(tau_s > 0 && tau_s <= sc.tau_max_s) {
            continue;
        }

        if !drift_passes(sc, d) {
            continue;
        }

        let best_ask = match field_f64(record, headers, "best_ask") {
            Some(v) => v,
            None => continue,
        };
        if best_ask > PRICE_CEILING {
            continue;
        }

        let fair = match fair_price_up(d, tau_s as f64, BTC_5M_PARAMS) {
            Some(v) => v,
            None => continue,
        };

        let fp = QuoteFingerprint {
            best_ask_cents: round_to_cents(best_ask),
            fair_cents: round_to_cents(fair),
            time_left_bucket_s: time_left_bucket_30s(tau_s),
        };

        if last_fp == Some(fp) {
            continue;
        }

        fires += 1;
        last_fp = Some(fp);
    }

    fires
}

fn main() -> anyhow::Result<()> {
    let path: PathBuf = env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("state/logs/phase5/ticks_2026-04-28.csv"));

    let mut rdr = csv::Reader::from_path(&path)?;
    let headers = rdr.headers()?.clone();

    let mut rows: Vec<(StringRecord, i64)> = Vec::new();
    for rec in rdr.records() {
        let rec = rec?;
        let ts = field_i64(&rec, &headers, "timestamp_ms").unwrap_or(0);
        rows.push((rec, ts));
    }
    rows.sort_by_key(|(r, ts)| {
        let id = field_i64(r, &headers, "decision_tick_id").unwrap_or(0);
        (*ts, id)
    });

    println!("Replay: {} ({} rows)", path.display(), rows.len());
    println!(
        "Note: τ is a time-left field; live gating blocks the first 60s of a 5m window (tau>240s), so replays apply tau<=240.\n"
    );
    for sc in SCENARIOS {
        let n = replay_scenario(&rows, &headers, *sc);
        println!("{:>6}  {}", n, sc.name);
    }

    Ok(())
}
