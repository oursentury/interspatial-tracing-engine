use anyhow::{Context, Result};
use tracing::info;

mod config;
mod event_sink;
mod orderbook;
mod trade_tape;
mod wsclient;

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();

    let cfg = config::load().context("failed to load config")?;

    info!(
        symbol    = %cfg.feed.symbol,
        ws_url    = %cfg.feed.ws_url,
        rest_url  = %cfg.bybit.rest_url,
        event_log = %cfg.event_log.path,
        "momentum starting"
    );

    wsclient::run(cfg).await
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("ingestor=info,detector=info"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .json()
        .init();
}
