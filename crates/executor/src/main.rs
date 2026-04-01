use anyhow::Result;
use std::time::{Duration, Instant};
use tracing::{info, warn, error};
use serde::{Serialize, Deserialize};
use std::fs::OpenOptions;
use std::io::Write;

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
// Core Component Skeletons
// ---------------------------------------------------------------------------

pub struct BybitClient {
    // Placeholder for API keys and endpoint
}

impl BybitClient {
    pub fn new() -> Self { Self {} }
    pub async fn place_order(&self, _side: &str, _qty: f64, _price: f64) -> Result<String> {
        // Mock API call
        Ok("mock_order_id".to_string())
    }
    pub async fn cancel_order(&self, _order_id: &str) -> Result<()> {
        Ok(())
    }
}

pub struct OrderManager {
    client: BybitClient,
}

impl OrderManager {
    pub fn new() -> Self {
        Self { client: BybitClient::new() }
    }
    pub async fn place_entry(&self, side: &str, qty: f64, price: f64) -> Result<String> {
        self.client.place_order(side, qty, price).await
    }
    pub async fn cancel_entry(&self, order_id: &str) -> Result<()> {
        self.client.cancel_order(order_id).await
    }
    pub async fn exit_position(&self, side: &str, qty: f64, price: f64) -> Result<String> {
        self.client.place_order(side, qty, price).await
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
        // 1. Timeout check
        if pos.entry_time.elapsed().as_secs() >= self.max_hold_secs {
            return (true, "timeout".to_string());
        }

        // 2. Hard stop check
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

// ---------------------------------------------------------------------------
// Executor loop skeleton
// ---------------------------------------------------------------------------

async fn run_executor() -> Result<()> {
    let mut state = State::Idle;
    let om = OrderManager::new();
    let el = ExitLogic {
        trail_offset_bps: 8.0,
        hard_stop_bps: 10.0,
        max_hold_secs: 30,
    };
    let mut current_pos: Option<Position> = None;

    info!("Executor starting in IDLE state");

    loop {
        match state {
            State::Idle => {
                // TODO: Listen for CandidateEvent from detector
            }
            State::Entering => {
                info!("Placing entry order...");
                let _order_id = om.place_entry("Buy", 0.01, 60000.0).await?;
                // Mock fill
                current_pos = Some(Position {
                    entry_price: 60000.0,
                    entry_time: Instant::now(),
                    qty: 0.01,
                    direction: 1,
                    max_fav_price: 60000.0,
                    trail_stop_price: 60000.0 - (60000.0 * 0.0008),
                });
                state = State::InPosition;
            }
            State::InPosition => {
                let pos = current_pos.as_mut().unwrap();
                let current_price = 60005.0; // Mock price from feed

                pos.update_trailing_stop(current_price, el.trail_offset_bps);
                let (should_exit, reason) = el.should_exit(pos, current_price);

                if should_exit {
                    info!(reason = %reason, "Exit condition met; moving to EXITING");
                    state = State::Exiting;
                }
            }
            State::Exiting => {
                info!("Placing exit order...");
                om.exit_position("Sell", 0.01, 60010.0).await?;

                let record = TradeRecord {
                    entry_time_ms: 0, // Mock
                    exit_time_ms: 0, // Mock
                    entry_price: 60000.0,
                    exit_price: 60010.0,
                    direction: 1,
                    pnl_bps: 16.6,
                    exit_reason: "trailing_stop".to_string(),
                };
                if let Err(e) = log_trade(&record) {
                    error!(error = %e, "Failed to log trade");
                }

                state = State::Idle;
                current_pos = None;
            }
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    info!("Executor skeleton finished.");
    Ok(())
}
