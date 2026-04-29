//! Phase 0 facade: execution (BUY-only intent + executors; CLOB signing/wire lives in `polymarket::live_clob`).

pub use crate::polymarket::live_clob as polymarket_live_clob;
pub use crate::polymarket::signer as polymarket_signer;

mod order_intent;
pub use order_intent::{execute_intent, ExecutionError, LiveExecMode, OrderIntent};

