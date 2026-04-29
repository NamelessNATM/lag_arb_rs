pub mod polymarket;
pub mod binance;
pub mod strategy;
pub mod sizing;
pub mod config;
pub mod tui;
pub mod bootstrap;

// Phase 0 module boundaries (facades for incremental migration).
pub mod feeds;
pub mod signals;
pub mod execution;
pub mod risk;
pub mod logging;
