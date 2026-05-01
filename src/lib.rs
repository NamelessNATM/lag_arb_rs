pub mod polymarket;
pub mod pusd_balance;
pub mod binance;
pub mod strategy;
pub mod sizing;
pub mod config;
pub mod tui;
pub mod bootstrap;
pub mod status;

// Phase 0 module boundaries (facades for incremental migration).
pub mod feeds;
pub mod signals;
pub mod execution;
pub mod risk;
pub mod logging;

pub use status::{RecentLogBuffer, SharedStatus, SideBookView, StatusSnapshot};
