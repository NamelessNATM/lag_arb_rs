use serde::Serialize;

use crate::logging::csv_rotate::DailyRotatingCsv;

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorClass {
    None,
    Auth,
    Rejected,
    Transient,
    Network,
    Internal,
}

#[derive(Debug, Clone, Serialize)]
pub struct Phase5TickRow {
    pub timestamp_ms: u64,
    pub decision_tick_id: u64,

    pub market_slug: String,
    pub market_id: Option<String>,

    pub favored_side: String,

    pub best_ask: Option<f64>,
    pub fair_price: Option<f64>,
    pub fair_edge: Option<f64>,

    pub up_ask: Option<f64>,
    pub down_ask: Option<f64>,

    pub drift_bps_raw: Option<f64>,
    pub drift_bps_favored_signed: Option<f64>,

    pub time_left_ms: Option<i64>,

    pub binance_spot_kline_start_ms: Option<u64>,
    pub binance_spot_open_price: Option<f64>,
    pub binance_spot_last_price: Option<f64>,
    pub spot_age_ms: Option<u64>,
    pub ask_age_ms: Option<u64>,

    pub drift_ok: bool,
    pub time_ok: bool,
    pub price_ok: bool,
    pub data_ok: bool,

    pub buy_count: u32,
    pub max_buys_for_market: u32,

    pub available_balance: f64,
    pub locked_balance: f64,
    pub pending_redemption: f64,

    pub gate_fail_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Phase5OrderRow {
    pub timestamp_ms: u64,
    pub decision_tick_id: u64,

    pub market_slug: String,
    pub side: String,

    pub order_id: Option<String>,

    pub notional_pusd: f64,
    pub submitted_price: f64,

    pub expected_fill_price: f64,
    pub actual_fill_price: Option<f64>,
    pub slippage_bps: Option<f64>,
    /// Ask levels fully or partially consumed during paper FAK walk simulation.
    pub levels_consumed: Option<u32>,

    pub size_shares: f64,

    pub latency_submit_to_ack_ms: Option<u64>,
    pub latency_http_rtt_ms: Option<u64>,

    pub response_status: String,
    pub error_class: ErrorClass,
    pub error: Option<String>,
}

pub struct Phase5CsvLogger {
    ticks: DailyRotatingCsv<Phase5TickRow>,
    orders: DailyRotatingCsv<Phase5OrderRow>,
}

impl Phase5CsvLogger {
    pub fn new(base_dir: impl AsRef<std::path::Path>) -> Self {
        let base = base_dir.as_ref();
        Self {
            ticks: DailyRotatingCsv::new(base.join("phase5"), "ticks"),
            orders: DailyRotatingCsv::new(base.join("phase5"), "orders"),
        }
    }

    pub fn log_tick_best_effort(&mut self, row: &Phase5TickRow) {
        let _ = self.ticks.write_row(row);
    }

    pub fn log_order_best_effort(&mut self, row: &Phase5OrderRow) {
        let _ = self.orders.write_row(row);
    }
}

