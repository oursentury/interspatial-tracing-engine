use anyhow::{anyhow, Context, Result};
use detector::CandidateEvent;
use futures_util::{SinkExt, StreamExt};
use hex;
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::interval;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use tracing::{error, info, warn};

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, Clone)]
pub struct Config {
    pub feed: FeedConfig,
    pub event_log: EventLogConfig,
    pub bybit: BybitConfig,
    pub exit: ExitConfig,
}

#[derive(Debug, Deserialize, Clone)]
pub struct FeedConfig {
    pub symbol: String,
    pub ws_url: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct EventLogConfig {
    pub path: String,
    pub position_lock_path: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct BybitConfig {
    pub rest_url: String,
    pub private_ws_url: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ExitConfig {
    pub trail_offset_bps: f64,
    pub hard_stop_bps: f64,
    pub max_hold_secs: u64,
    pub entry_timeout_secs: u64,
}

pub fn load_config() -> Result<Config> {
    let cfg = config::Config::builder()
        .add_source(config::File::with_name("config/demo"))
        .add_source(config::Environment::with_prefix("MOMENTUM").separator("__"))
        .build()
        .context("failed to build config")?;

    cfg.try_deserialize().context("failed to deserialize config")
}

// ---------------------------------------------------------------------------
// States
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum State {
    Idle,
    Entering,
    InPosition,
    Exiting,
}

// ---------------------------------------------------------------------------
// Bybit V5 Client implementation
// ---------------------------------------------------------------------------

pub struct BybitClient {
    client: Client,
    api_key: String,
    api_secret: String,
    base_url: String,
}

impl BybitClient {
    pub fn new(base_url: &str) -> Result<Self> {
        let api_key = std::env::var("BYBIT_API_KEY").context("BYBIT_API_KEY not set")?;
        let api_secret = std::env::var("BYBIT_API_SECRET").context("BYBIT_API_SECRET not set")?;

        Ok(Self {
            client: Client::new(),
            api_key,
            api_secret,
            base_url: base_url.to_string(),
        })
    }

    fn sign(&self, timestamp: u64, recv_window: u64, payload: &str) -> String {
        let param_str = format!("{}{}{}{}", timestamp, self.api_key, recv_window, payload);
        let mut mac = Hmac::<Sha256>::new_from_slice(self.api_secret.as_bytes())
            .expect("HMAC can take key of any size");
        mac.update(param_str.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    pub async fn post(&self, endpoint: &str, body: serde_json::Value) -> Result<serde_json::Value> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_millis() as u64;
        let recv_window = 5000;
        let payload = body.to_string();
        let signature = self.sign(timestamp, recv_window, &payload);

        let url = format!("{}{}", self.base_url, endpoint);
        let resp = self
            .client
            .post(&url)
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-SIGN", signature)
            .header("X-BAPI-TIMESTAMP", timestamp.to_string())
            .header("X-BAPI-RECV-WINDOW", recv_window.to_string())
            .header("Content-Type", "application/json")
            .body(payload)
            .send()
            .await?;

        let text = resp.text().await?;
        let val: serde_json::Value = serde_json::from_str(&text)?;

        if val["retCode"] != 0 {
            return Err(anyhow!("Bybit error {}: {}", val["retCode"], val["retMsg"]));
        }

        Ok(val)
    }

    pub async fn place_order(
        &self,
        symbol: &str,
        side: &str,
        qty: f64,
        price: f64,
    ) -> Result<String> {
        let body = serde_json::json!({
            "category": "linear",
            "symbol": symbol,
            "side": side,
            "orderType": "Limit",
            "qty": qty.to_string(),
            "price": price.to_string(),
            "timeInForce": "GTC",
        });

        let resp = self.post("/v5/order/create", body).await?;
        let order_id = resp["result"]["orderId"]
            .as_str()
            .ok_or_else(|| anyhow!("missing orderId in response"))?
            .to_string();

        Ok(order_id)
    }

    pub async fn cancel_order(&self, symbol: &str, order_id: &str) -> Result<()> {
        let body = serde_json::json!({
            "category": "linear",
            "symbol": symbol,
            "orderId": order_id,
        });

        self.post("/v5/order/cancel", body).await?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

/// Simple JSONL tailer that watches a file for new lines.
pub struct JsonlTail {
    reader: BufReader<File>,
}

impl JsonlTail {
    pub fn new(path: &str) -> Result<Self> {
        let mut file = File::open(path).with_context(|| format!("failed to open {}", path))?;
        // Start at the end of the file
        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            reader: BufReader::new(file),
        })
    }

    pub fn next_event(&mut self) -> Result<Option<CandidateEvent>> {
        let mut line = String::new();
        let len = self.reader.read_line(&mut line)?;
        if len == 0 {
            return Ok(None);
        }
        let event: CandidateEvent = serde_json::from_str(&line).context("failed to parse event")?;
        Ok(Some(event))
    }
}

// ---------------------------------------------------------------------------
// State Tracking
// ---------------------------------------------------------------------------

pub struct OrderManager {
    client: BybitClient,
    symbol: String,
}

impl OrderManager {
    pub fn new(base_url: &str, symbol: &str) -> Result<Self> {
        Ok(Self {
            client: BybitClient::new(base_url)?,
            symbol: symbol.to_string(),
        })
    }
    pub async fn place_entry(&self, direction: i8, qty: f64, price: f64) -> Result<String> {
        let side = if direction == 1 { "Buy" } else { "Sell" };
        self.client.place_order(&self.symbol, side, qty, price).await
    }
    pub async fn cancel_entry(&self, order_id: &str) -> Result<()> {
        self.client.cancel_order(&self.symbol, order_id).await
    }
    pub async fn exit_position(&self, direction: i8, qty: f64, price: f64) -> Result<String> {
        // To exit a Long (1), we Sell. To exit a Short (-1), we Buy.
        let side = if direction == 1 { "Sell" } else { "Buy" };
        self.client.place_order(&self.symbol, side, qty, price).await
    }
}

pub struct Position {
    pub entry_price: f64,
    pub entry_time: Instant,
    pub qty: f64,
    pub direction: i8, // 1 for long, -1 for short
    pub max_fav_price: f64,
    pub trail_stop_price: f64,
}

impl Position {
    pub fn update_trailing_stop(&mut self, current_price: f64, trail_offset_bps: f64) {
        let trail_offset = self.entry_price * (trail_offset_bps / 10000.0);
        if self.direction == 1 {
            if current_price > self.max_fav_price {
                self.max_fav_price = current_price;
                self.trail_stop_price = self.max_fav_price - trail_offset;
            }
        } else {
            if current_price < self.max_fav_price {
                self.max_fav_price = current_price;
                self.trail_stop_price = self.max_fav_price + trail_offset;
            }
        }
    }
}

pub struct ExitLogic {
    pub trail_offset_bps: f64,
    pub hard_stop_bps: f64,
    pub max_hold_secs: u64,
}

impl ExitLogic {
    pub fn should_exit(&self, pos: &Position, current_price: f64) -> (bool, String) {
        if pos.entry_time.elapsed().as_secs() >= self.max_hold_secs {
            return (true, "timeout".to_string());
        }

        let hard_stop_dist = pos.entry_price * (self.hard_stop_bps / 10000.0);
        if pos.direction == 1 {
            if current_price <= pos.entry_price - hard_stop_dist {
                return (true, "hard_stop".to_string());
            }
            if current_price <= pos.trail_stop_price {
                return (true, "trailing_stop".to_string());
            }
        } else {
            if current_price >= pos.entry_price + hard_stop_dist {
                return (true, "hard_stop".to_string());
            }
            if current_price >= pos.trail_stop_price {
                return (true, "trailing_stop".to_string());
            }
        }

        (false, String::new())
    }
}

#[derive(Serialize, Deserialize)]
pub struct TradeRecord {
    pub entry_time_ms: u64,
    pub exit_time_ms: u64,
    pub entry_price: f64,
    pub exit_price: f64,
    pub direction: i8,
    pub pnl_bps: f64,
    pub exit_reason: String,
}

pub fn log_trade(record: &TradeRecord) -> Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open("data/trades.jsonl")?;
    let mut line = serde_json::to_string(record)?;
    line.push('\n');
    file.write_all(line.as_bytes())?;
    Ok(())
}

fn create_lock(path: &str) -> Result<()> {
    File::create(path)?;
    Ok(())
}

fn remove_lock(path: &str) {
    let _ = std::fs::remove_file(path);
}

// ---------------------------------------------------------------------------
// Executor Loop
// ---------------------------------------------------------------------------

async fn run_executor(cfg: Config) -> Result<()> {
    let mut state = State::Idle;
    let om = OrderManager::new(&cfg.bybit.rest_url, &cfg.feed.symbol)?;
    let el = ExitLogic {
        trail_offset_bps: cfg.exit.trail_offset_bps,
        hard_stop_bps: cfg.exit.hard_stop_bps,
        max_hold_secs: cfg.exit.max_hold_secs,
    };
    let mut current_pos: Option<Position> = None;
    let mut tail = JsonlTail::new(&cfg.event_log.path)?;
    let mut ticker_rx = subscribe_ticker(&cfg.feed.ws_url, &cfg.feed.symbol).await?;

    info!("Executor starting in IDLE state");

    loop {
        // Non-blocking event check
        if state == State::Idle {
            if let Some(event) = tail.next_event()? {
                info!(event_id = %event.event_id, "Received candidate event");
                state = State::Entering;
                create_lock(&cfg.event_log.position_lock_path)?;

                // Entry logic
                let entry_price = if event.direction == 1 { event.best_ask } else { event.best_bid };
                let qty = 0.01; // Hardcoded for demo safety
                match om.place_entry(event.direction, qty, entry_price).await {
                    Ok(_order_id) => {
                        info!(price = entry_price, "Entry order placed");
                        // For demo trading, assume immediate fill for now
                        current_pos = Some(Position {
                            entry_price,
                            entry_time: Instant::now(),
                            qty,
                            direction: event.direction,
                            max_fav_price: entry_price,
                            trail_stop_price: if event.direction == 1 {
                                entry_price - (entry_price * (el.trail_offset_bps / 10000.0))
                            } else {
                                entry_price + (entry_price * (el.trail_offset_bps / 10000.0))
                            },
                        });
                        state = State::InPosition;
                    }
                    Err(e) => {
                        error!(error = %e, "Failed to place entry order");
                        state = State::Idle;
                        remove_lock(&cfg.event_log.position_lock_path);
                    }
                }
            }
        }

        // Live price update from WebSocket
        while let Ok(current_price) = ticker_rx.try_recv() {
            if let Some(pos) = current_pos.as_mut() {
                pos.update_trailing_stop(current_price, el.trail_offset_bps);
                let (should_exit, reason) = el.should_exit(pos, current_price);
                if should_exit && state == State::InPosition {
                    info!(reason = %reason, price = current_price, "Exit condition met");
                    state = State::Exiting;

                    let exit_price = current_price; // Assume fill at ticker
                    match om.exit_position(pos.direction, pos.qty, exit_price).await {
                        Ok(_) => {
                            info!("Exit order placed");
                            let pnl_bps = if pos.direction == 1 {
                                (exit_price - pos.entry_price) / pos.entry_price * 10000.0
                            } else {
                                (pos.entry_price - exit_price) / pos.entry_price * 10000.0
                            };

                            let record = TradeRecord {
                                entry_time_ms: now_ms() - pos.entry_time.elapsed().as_millis() as u64,
                                exit_time_ms: now_ms(),
                                entry_price: pos.entry_price,
                                exit_price,
                                direction: pos.direction,
                                pnl_bps,
                                exit_reason: reason,
                            };
                            let _ = log_trade(&record);

                            state = State::Idle;
                            current_pos = None;
                            remove_lock(&cfg.event_log.position_lock_path);
                        }
                        Err(e) => {
                            error!(error = %e, "Failed to place exit order");
                        }
                    }
                }
            }
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn subscribe_ticker(ws_url: &str, symbol: &str) -> Result<tokio::sync::mpsc::Receiver<f64>> {
    let (ws_stream, _) = connect_async(ws_url).await.context("WS connect failed")?;
    let (mut write, mut read) = ws_stream.split();

    let sub = serde_json::json!({
        "op": "subscribe",
        "args": [format!("tickers.{}", symbol)]
    });
    write.send(Message::Text(sub.to_string().into())).await?;

    let (tx, rx) = tokio::sync::mpsc::channel(100);

    tokio::spawn(async move {
        let mut heartbeat = interval(Duration::from_secs(20));
        loop {
            tokio::select! {
                msg = read.next() => {
                    if let Some(Ok(Message::Text(text))) = msg {
                        let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
                        if let Some(last_price) = v["data"]["lastPrice"].as_str() {
                            if let Ok(p) = last_price.parse::<f64>() {
                                let _ = tx.send(p).await;
                            }
                        }
                    }
                }
                _ = heartbeat.tick() => {
                    let ping = serde_json::json!({"op": "ping"});
                    let _ = write.send(Message::Text(ping.to_string().into())).await;
                }
            }
        }
    });

    Ok(rx)
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("executor=info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let cfg = load_config()?;
    info!("Momentum Executor starting...");

    if !Path::new(&cfg.event_log.path).exists() {
        warn!("Event log file not found: {}", cfg.event_log.path);
    }

    run_executor(cfg).await
}
