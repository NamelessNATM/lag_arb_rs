//! CSV audit trail for provisional Binance-kline resolution vs Gamma confirmation.

use serde::Serialize;

use crate::logging::csv_rotate::DailyRotatingCsv;

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolvedVia {
    ProvisionalKline,
    ConfirmedGamma,
    CorrectedGamma,
}

#[derive(Debug, Serialize)]
pub struct ResolutionAuditRow {
    pub timestamp_ms: u64,
    pub market_slug: String,
    pub provisional_side: String,
    pub gamma_side: Option<String>,
    pub resolved_via: ResolvedVia,
    pub notes: String,
}

pub struct ResolutionAuditLogger {
    inner: DailyRotatingCsv<ResolutionAuditRow>,
}

impl ResolutionAuditLogger {
    pub fn new(log_base: impl AsRef<std::path::Path>) -> Self {
        Self {
            inner: DailyRotatingCsv::new(log_base.as_ref().join("resolution_audit"), "resolution"),
        }
    }

    pub fn log_row_best_effort(&mut self, row: &ResolutionAuditRow) {
        let _ = self.inner.write_row(row);
    }
}
