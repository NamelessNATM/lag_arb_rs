use thiserror::Error;

use crate::polymarket::live_clob::{ClobSubmitError, LiveClob};

/// BUY-only order intent. This type cannot represent a SELL.
#[derive(Debug, Clone)]
pub enum OrderIntent {
    /// Maker post-only BUY at a limit price.
    MakerBuy {
        token_id: String,
        limit_price: f64,
        /// Size expressed in shares (net shares post-fee if you sized that way).
        size_shares: f64,
        post_only: bool,
    },
    /// Taker BUY modeled as a FAK (Fill-And-Kill) limit at a price.
    ///
    /// Rationale: avoid overloading `MakerBuy { post_only: false }`, which is a semantic footgun.
    TakerBuy {
        token_id: String,
        price: f64,
        /// Size expressed in shares (net shares post-fee if you sized that way).
        size_shares: f64,
    },
}

/// Live execution policy (Phase 0 safety rail).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveExecMode {
    /// Disallow any networked execution. Useful while paper-trading-first.
    Disabled,
    /// Allow live order submission via [`LiveClob::post_limit_buy_with_opts`].
    Enabled,
}

#[derive(Debug, Error)]
pub enum ExecutionError {
    #[error("live execution is disabled (paper-trading-first safety rail)")]
    LiveExecutionDisabled,
    /// Auth/rejection failures: never retry.
    #[error("CLOB rejected order: {0}")]
    Rejected(String),
    /// Auth failures: never retry; usually fatal until creds are refreshed.
    #[error("CLOB auth failed: {0}")]
    Auth(String),
    /// Transient (HTTP 429 / 5xx / connection) failures even after the
    /// in-`LiveClob` retry budget was exhausted. Caller may treat this as
    /// "skip this signal" without considering the order placed.
    #[error("CLOB transient failure: {0}")]
    Transient(String),
    /// Network / serialization / unknown errors.
    #[error("CLOB execution failed: {0}")]
    Clob(String),
}

impl From<ClobSubmitError> for ExecutionError {
    fn from(e: ClobSubmitError) -> Self {
        match e {
            ClobSubmitError::Auth(m) => ExecutionError::Auth(m),
            ClobSubmitError::Rejected(m) => ExecutionError::Rejected(m),
            ClobSubmitError::Transient(m) => ExecutionError::Transient(m),
            ClobSubmitError::Network(m) => ExecutionError::Clob(m),
        }
    }
}

/// Single choke-point for strategy -> execution.
///
/// - Only BUY intents are representable (`OrderIntent` cannot construct a SELL).
/// - Caller is responsible for only invoking this in non-paper mode.
/// - `live_mode == Disabled` returns [`ExecutionError::LiveExecutionDisabled`]
///   as a defense-in-depth gate (callers must opt in to live trading).
///
/// Returns the CLOB-assigned `orderID` on success.
pub async fn execute_intent(
    clob: &LiveClob,
    intent: &OrderIntent,
    live_mode: LiveExecMode,
) -> Result<String, ExecutionError> {
    if live_mode == LiveExecMode::Disabled {
        return Err(ExecutionError::LiveExecutionDisabled);
    }

    match intent {
        OrderIntent::MakerBuy {
            token_id,
            limit_price,
            size_shares,
            post_only,
        } => {
            let (order_id, _rtt_ms) = clob
                .post_limit_buy_with_opts(token_id, *limit_price, *size_shares, *post_only)
                .await?;
            Ok(order_id)
        }
        OrderIntent::TakerBuy {
            token_id,
            price,
            size_shares,
        } => {
            let (order_id, _rtt_ms) = clob
                .post_fak_limit_buy(token_id, *price, *size_shares)
                .await?;
            Ok(order_id)
        }
    }
}
