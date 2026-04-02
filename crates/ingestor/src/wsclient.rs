use crate::config::Config;
use crate::event_sink::EventSink;
use crate::orderbook::{Orderbook, OrderbookPayload};
use crate::trade_tape::{Trade, TradeTape};
use anyhow::{Context, Result};
use detector::{Detector, MarketSnapshot};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::Value;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::interval;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{error, info, warn};

const INITIAL_BACKOFF_MS: u64 = 1_000;
const MAX_BACKOFF_MS: u64 = 30_000;
const HEARTBEAT_SECS: u64 = 20;

// ---------------------------------------------------------------------------
// Wire format — Bybit V5 envelope
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct WsEnvelope {
    /// Present for market data messages (e.g. "orderbook.50.BTCUSDT").
    topic: Option<String>,
    /// "snapshot" or "delta" for book/trade messages.
    #[serde(rename = "type")]
    msg_type: Option<String>,
    /// Server-side UTC timestamp in milliseconds.
    ts: Option<u64>,
    /// Message payload; shape varies by topic.
    data: Option<Value>,
    /// Present for op responses ("subscribe", "pong", etc.).
    op: Option<String>,
    success: Option<bool>,
}

// ---------------------------------------------------------------------------
// Public entry point
// ---------------------------------------------------------------------------

/// Run the ingestor loop. Connects, streams, and reconnects indefinitely.
/// Backoff doubles on each error; resets to the initial value on a clean close.
pub async fn run(cfg: Config) -> Result<()> {
    let mut backoff_ms = INITIAL_BACKOFF_MS;

    loop {
        match connect_and_stream(&cfg).await {
            Ok(()) => {
                info!("stream closed cleanly; reconnecting");
                backoff_ms = INITIAL_BACKOFF_MS;
            }
            Err(e) => {
                error!(error = %e, backoff_ms, "stream error; reconnecting");
            }
        }

        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
    }
}

// ---------------------------------------------------------------------------
// Single connection lifetime
// ---------------------------------------------------------------------------

async fn connect_and_stream(cfg: &Config) -> Result<()> {
    info!(url = %cfg.feed.ws_url, "connecting");

    let (ws_stream, _) = connect_async(&cfg.feed.ws_url)
        .await
        .context("WebSocket connect failed")?;

    info!("connected; subscribing");
    let (mut write, mut read) = ws_stream.split();

    let sub = serde_json::json!({
        "op": "subscribe",
        "args": [
            format!("orderbook.{}.{}", cfg.feed.orderbook_depth, cfg.feed.symbol),
            format!("publicTrade.{}", cfg.feed.symbol),
        ]
    });
    write
        .send(Message::Text(sub.to_string().into()))
        .await
        .context("failed to send subscription")?;

    let mut book = Orderbook::default();
    let mut tape = TradeTape::new(cfg.detector.flow_window_secs);
    let mut detector_cfg = cfg.detector.clone();
    detector_cfg.position_lock_path = Some(cfg.event_log.position_lock_path.clone());
    let mut detector = Detector::new(detector_cfg);
    let mut sink = EventSink::new(&cfg.event_log.path)?;

    // Consume the immediate tick so the first real tick fires after HEARTBEAT_SECS.
    let mut heartbeat = interval(Duration::from_secs(HEARTBEAT_SECS));
    heartbeat.tick().await;

    loop {
        tokio::select! {
            msg = read.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        if let Err(e) = handle_message(
                            &text, cfg, &mut book, &mut tape, &mut detector, &mut sink,
                        ) {
                            warn!(error = %e, "message handling error");
                        }
                    }
                    Some(Ok(Message::Ping(data))) => {
                        // Respond to WebSocket-level pings.
                        write.send(Message::Pong(data)).await
                            .context("failed to send pong")?;
                    }
                    Some(Ok(Message::Close(_))) => {
                        info!("server closed the connection");
                        return Ok(());
                    }
                    Some(Err(e)) => return Err(e.into()),
                    None => return Ok(()),
                    _ => {} // binary frames, etc. — ignore
                }
            }
            _ = heartbeat.tick() => {
                // Bybit-level application heartbeat.
                let ping = serde_json::json!({"op": "ping"});
                write.send(Message::Text(ping.to_string().into())).await
                    .context("failed to send heartbeat ping")?;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Message dispatch
// ---------------------------------------------------------------------------

fn handle_message(
    text: &str,
    cfg: &Config,
    book: &mut Orderbook,
    tape: &mut TradeTape,
    detector: &mut Detector,
    sink: &mut EventSink,
) -> Result<()> {
    let envelope: WsEnvelope = serde_json::from_str(text).context("failed to parse WS envelope")?;

    // Op responses (subscribe confirm, pong) — nothing to do.
    if envelope.op.is_some() {
        return Ok(());
    }

    let topic = match envelope.topic.as_deref() {
        Some(t) => t.to_string(),
        None => return Ok(()),
    };

    if topic.starts_with("orderbook.") {
        handle_orderbook(envelope, cfg, book, tape, detector, sink)
    } else if topic.starts_with("publicTrade.") {
        handle_trades(envelope, tape)
    } else {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Orderbook handler — updates book state and evaluates the detector
// ---------------------------------------------------------------------------

fn handle_orderbook(
    envelope: WsEnvelope,
    cfg: &Config,
    book: &mut Orderbook,
    tape: &TradeTape,
    detector: &mut Detector,
    sink: &mut EventSink,
) -> Result<()> {
    let ts = envelope.ts.unwrap_or_else(now_ms);
    let msg_type = envelope.msg_type.as_deref().unwrap_or("").to_string();
    let data = envelope.data.context("missing orderbook data")?;

    let payload: OrderbookPayload =
        serde_json::from_value(data).context("failed to parse orderbook payload")?;

    match msg_type.as_str() {
        "snapshot" => book.apply_snapshot(&payload)?,
        "delta" => book.apply_delta(&payload)?,
        other => {
            warn!(msg_type = other, "unknown orderbook message type; skipping");
            return Ok(());
        }
    }

    if !book.is_valid() {
        return Ok(());
    }

    let (Some(mid_price), Some(best_bid), Some(best_ask), Some(spread_bps)) = (
        book.mid_price(),
        book.best_bid(),
        book.best_ask(),
        book.spread_bps(),
    ) else {
        return Ok(());
    };

    let snapshot = MarketSnapshot {
        timestamp_ms: ts,
        symbol: cfg.feed.symbol.clone(),
        mid_price,
        best_bid,
        best_ask,
        spread_bps,
        depth_ahead_asks: book.depth_ahead_asks(cfg.detector.book_levels_ahead),
        depth_ahead_bids: book.depth_ahead_bids(cfg.detector.book_levels_ahead),
        trades: tape.snapshot(),
    };

    if let Some(event) = detector.check(&snapshot) {
        if let Err(e) = sink.write(&event) {
            error!(error = %e, event_id = %event.event_id, "failed to write event");
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Trade handler — adds new trades to the rolling buffer
// ---------------------------------------------------------------------------

fn handle_trades(envelope: WsEnvelope, tape: &mut TradeTape) -> Result<()> {
    let now = envelope.ts.unwrap_or_else(now_ms);
    let data = envelope.data.context("missing trade data")?;
    let raw_trades: Vec<RawTrade> =
        serde_json::from_value(data).context("failed to parse trade array")?;

    for raw in raw_trades {
        match raw.into_trade() {
            Ok(trade) => tape.push(trade, now),
            Err(e) => warn!(error = %e, "failed to parse trade; skipping"),
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Bybit trade wire format
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct RawTrade {
    #[serde(rename = "T")]
    timestamp_ms: u64,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "v")]
    qty: String,
    #[serde(rename = "p")]
    price: String,
}

impl RawTrade {
    fn into_trade(self) -> Result<Trade> {
        Ok(Trade {
            timestamp_ms: self.timestamp_ms,
            is_buy: self.side == "Buy",
            qty: self.qty.parse().context("invalid trade qty")?,
            price: self.price.parse().context("invalid trade price")?,
        })
    }
}

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

/// Current UTC time in milliseconds; used as fallback when `ts` is absent.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
