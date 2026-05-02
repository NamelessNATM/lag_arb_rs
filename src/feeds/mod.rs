//! Phase 0 facade: data feeds (Binance, oracle, Polymarket books).

pub use crate::binance;
pub use crate::polymarket::ws as polymarket_ws;
pub use crate::polymarket::market_manager as polymarket_market_manager;

pub mod binance_spot;
pub mod binance_ofi;
pub use binance_ofi::BinanceOfiFeed;
pub mod binance_vpin;
pub mod binance_hawkes_kappa;
pub mod binance_markov;
pub mod binance_var_si;
pub use binance_var_si::{BinanceVarSiFeed, VarSiSnapshot};
pub use binance_vpin::{BinanceVpinFeed, VpinSnapshot};
pub use binance_hawkes_kappa::{BinanceHawkesKappaFeed, HawkesKappaSnapshot};
pub use binance_markov::{BinanceMarkovFeed, MarkovSnapshot};
pub use binance_spot::ClosedKline;
pub mod polymarket_book;

pub use polymarket_book::{BestAskFeed, BestAskSnapshot};

