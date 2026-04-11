//! Configuration loaded from environment variables.
//! Compatible with .env from polymarket-trading-bot (POLY_* vars).

use std::env;

/// Configuration errors.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("Missing required env var: {0}")]
    MissingEnv(String),
    #[error("Invalid value for {key}: {message}")]
    Invalid { key: &'static str, message: String },
}

/// Bot configuration from env + CLI overrides.
#[derive(Debug, Clone)]
pub struct Config {
    /// Polymarket Safe/Proxy wallet address (required).
    pub safe_address: String,
    /// Private key hex, with or without 0x (required).
    pub private_key: String,
    /// CLOB API base URL (e.g. https://clob.polymarket.com).
    pub clob_host: String,
    /// Chain ID (Polygon mainnet = 137).
    pub chain_id: u64,
    /// Coin symbol: ETH, BTC, SOL, etc. (from CLI).
    pub coin: String,
    /// Order size in USDC (from CLI).
    pub size: f64,
    /// Max hold time in seconds before time-stop sell (from CLI).
    pub time_stop_secs: u64,
    /// If true, log orders but do not send to CLOB.
    pub paper: bool,
}

impl Config {
    /// Load config from environment. Requires POLY_PRIVATE_KEY and POLY_SAFE_ADDRESS.
    /// Call after dotenvy::dotenv().ok() so .env is loaded.
    pub fn from_env() -> Result<Self, ConfigError> {
        let private_key = env::var("POLY_PRIVATE_KEY").map_err(|_| {
            ConfigError::MissingEnv("POLY_PRIVATE_KEY".to_string())
        })?;
        let private_key = private_key.trim().trim_start_matches("0x").to_string();
        if private_key.is_empty() || private_key.len() != 64 {
            return Err(ConfigError::Invalid {
                key: "POLY_PRIVATE_KEY",
                message: "must be 64 hex characters (optional 0x prefix)".to_string(),
            });
        }

        let safe_address = env::var("POLY_SAFE_ADDRESS").map_err(|_| {
            ConfigError::MissingEnv("POLY_SAFE_ADDRESS".to_string())
        })?;
        let safe_address = safe_address.trim().to_lowercase();
        if safe_address.is_empty() || !safe_address.starts_with("0x") || safe_address.len() != 42 {
            return Err(ConfigError::Invalid {
                key: "POLY_SAFE_ADDRESS",
                message: "must be 0x-prefixed 40-char hex address".to_string(),
            });
        }

        let clob_host = env::var("POLY_CLOB_HOST")
            .unwrap_or_else(|_| "https://clob.polymarket.com".to_string());
        let clob_host = clob_host.trim().trim_end_matches('/').to_string();
        if clob_host.is_empty() || (!clob_host.starts_with("http://") && !clob_host.starts_with("https://")) {
            return Err(ConfigError::Invalid {
                key: "POLY_CLOB_HOST",
                message: "must be http(s) URL".to_string(),
            });
        }

        let chain_id: u64 = env::var("POLY_CHAIN_ID")
            .unwrap_or_else(|_| "137".to_string())
            .trim()
            .parse()
            .map_err(|_| ConfigError::Invalid {
                key: "POLY_CHAIN_ID",
                message: "must be a number (e.g. 137)".to_string(),
            })?;

        Ok(Self {
            safe_address,
            private_key,
            clob_host,
            chain_id,
            coin: String::new(), // filled by CLI
            size: 0.0,
            time_stop_secs: 0,
            paper: false,
        })
    }

    /// Apply CLI args on top of env config.
    pub fn with_cli(
        mut self,
        coin: String,
        size: f64,
        time_stop_secs: u64,
        paper: bool,
    ) -> Self {
        self.coin = coin;
        self.size = size;
        self.time_stop_secs = time_stop_secs;
        self.paper = paper;
        self
    }
}
