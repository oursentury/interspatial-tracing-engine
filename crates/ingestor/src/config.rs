use anyhow::{Context, Result};
use detector::DetectorConfig;
use serde::Deserialize;

use crate::config;

#[derive(Debug, Deserialize, Clone)]
pub struct Config {
    pub feed: FeedConfig,
    pub detector: DetectorConfig,
    pub event_log: EventLogConfig,
    pub fees: FeesConfig,
    /// Exit parameters are read here so the config file is the single source
    /// of truth; they are used by the executor crate (built in a later slice).
    pub exit: ExitConfig,
    pub bybit: BybitConfig,
}

#[derive(Debug, Deserialize, Clone)]
pub struct FeedConfig {
    pub symbol: String,
    pub ws_url: String,
    pub orderbook_depth: usize,
}

#[derive(Debug, Deserialize, Clone)]
pub struct EventLogConfig {
    pub path: String,
    /// Path to a lock file created by the executor while a position is open.
    /// The detector will suppress new events if this file exists.
    pub position_lock_path: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct FeesConfig {
    /// Round-trip taker fee in basis points (both legs combined).
    pub taker_bps: f64,
}

#[derive(Debug, Deserialize, Clone)]
pub struct BybitConfig {
    pub rest_url: String,
    pub private_ws_url: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ExitConfig {
    /// Minimum favorable excursion (bps) before the trailing stop activates.
    /// Set to 2× round-trip taker fee by default.
    pub trail_activation_bps: f64,
    /// Distance (bps) the trailing stop sits behind the best price seen.
    pub trail_offset_bps: f64,
    /// Initial hard stop distance from entry (bps).
    pub hard_stop_bps: f64,
    /// Maximum time to hold a position (seconds) before exiting flat.
    pub max_hold_secs: u64,
    /// If the entry order is not filled within this many seconds, cancel it.
    pub entry_timeout_secs: u64,
}

/// Load configuration from `config/demo.toml` with optional environment
/// overrides prefixed with `MOMENTUM__` (double-underscore as separator).
///
/// Example override: `MOMENTUM__FEED__SYMBOL=ETHUSDT`
pub fn load() -> Result<Config> {
    let cfg = ::config::Config::builder()
        .add_source(::config::File::with_name("config/demo"))
        .add_source(::config::Environment::with_prefix("MOMENTUM").separator("__"))
        .build()
        .context("failed to build config")?;

    cfg.try_deserialize()
        .context("failed to deserialize config")
}
