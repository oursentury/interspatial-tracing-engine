use serde::{Deserialize, Serialize};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Direction
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Long,
    Short,
}

impl Direction {
    pub fn as_i8(self) -> i8 {
        match self {
            Direction::Long => 1,
            Direction::Short => -1,
        }
    }
}

// ---------------------------------------------------------------------------
// Inputs to the detector
// ---------------------------------------------------------------------------

/// A single trade in the rolling window, as passed from the ingestor.
#[derive(Debug, Clone)]
pub struct TapeTrade {
    pub timestamp_ms: u64,
    /// `true` = taker buy (aggressive buying pressure).
    pub is_buy: bool,
    pub qty: f64,
    pub price: f64,
}

/// Full market state snapshot passed from the ingestor on every book update.
#[derive(Debug, Clone)]
pub struct MarketSnapshot {
    pub timestamp_ms: u64,
    pub symbol: String,
    pub mid_price: f64,
    pub best_bid: f64,
    pub best_ask: f64,
    pub spread_bps: f64,
    /// Total qty across the configured ask levels (passive supply ahead of longs).
    pub depth_ahead_asks: f64,
    /// Total qty across the configured bid levels (passive demand ahead of shorts).
    pub depth_ahead_bids: f64,
    /// All trades in the rolling window, oldest first.
    pub trades: Vec<TapeTrade>,
}

// ---------------------------------------------------------------------------
// Computed metrics
// ---------------------------------------------------------------------------

/// Flow metrics derived from the rolling trade window.
#[derive(Debug, Clone, Serialize)]
pub struct FlowMetrics {
    pub buy_volume: f64,
    pub sell_volume: f64,
    pub total_volume: f64,
    /// Range [−1, +1]. Positive = net aggressive buying pressure.
    pub flow_imbalance: f64,
    /// Fraction of trades that were taker buys, by count.
    pub trade_count_ratio: f64,
    /// Fraction of time sub-buckets where the dominant side matched the
    /// overall direction. Higher = more persistent directional pressure.
    pub persistence: f64,
}

/// Passive book depth metrics in the direction of flow pressure.
#[derive(Debug, Clone, Serialize)]
pub struct BookMetrics {
    pub direction: Direction,
    /// Total qty across the next N levels in the direction of pressure.
    pub depth_ahead: f64,
    /// Ratio of rolling volume rate to depth_ahead.
    /// Higher value = thinner book relative to current aggressive flow.
    pub thinness_ratio: f64,
}

// ---------------------------------------------------------------------------
// Output: the candidate event
// ---------------------------------------------------------------------------

/// Emitted when the rule fires. Fields populated at detection time; execution
/// and research fields are filled in later by the executor / label_events.py.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandidateEvent {
    pub event_id: String,
    pub symbol: String,
    pub timestamp_ms: u64,

    // Market context at trigger
    pub mid_price: f64,
    pub best_bid: f64,
    pub best_ask: f64,
    pub spread_bps: f64,

    // Flow signals
    pub window_secs: u64,
    pub buy_volume: f64,
    pub sell_volume: f64,
    pub flow_imbalance: f64,
    pub persistence: f64,
    pub trade_count_ratio: f64,

    // Book signals
    pub direction: i8,
    pub depth_ahead_levels: usize,
    pub depth_ahead: f64,
    pub thinness_ratio: f64,

    // Rule outcome
    pub rule_triggered: bool,
    pub trigger_reason: String,

    // ML filter — populated later if the ML layer is enabled
    pub ml_score: Option<f64>,
    pub ml_filtered: Option<bool>,

    // Execution outcome — populated by the executor
    pub traded: bool,
    pub entry_price: Option<f64>,
    pub entry_time_ms: Option<u64>,
    pub exit_price: Option<f64>,
    pub exit_time_ms: Option<u64>,
    pub exit_reason: Option<String>,
    pub pnl_bps: Option<f64>,

    // Forward labels — populated offline by label_events.py
    pub fwd_return_5s_bps: Option<f64>,
    pub fwd_return_15s_bps: Option<f64>,
    pub fwd_return_30s_bps: Option<f64>,
    pub fwd_max_favorable_bps: Option<f64>,
    pub fwd_max_adverse_bps: Option<f64>,
    pub label: Option<String>,
}

impl CandidateEvent {
    pub fn new(
        snapshot: &MarketSnapshot,
        flow: &FlowMetrics,
        book: &BookMetrics,
        window_secs: u64,
        depth_ahead_levels: usize,
    ) -> Self {
        Self {
            event_id: Uuid::new_v4().to_string(),
            symbol: snapshot.symbol.clone(),
            timestamp_ms: snapshot.timestamp_ms,
            mid_price: snapshot.mid_price,
            best_bid: snapshot.best_bid,
            best_ask: snapshot.best_ask,
            spread_bps: snapshot.spread_bps,
            window_secs,
            buy_volume: flow.buy_volume,
            sell_volume: flow.sell_volume,
            flow_imbalance: flow.flow_imbalance,
            persistence: flow.persistence,
            trade_count_ratio: flow.trade_count_ratio,
            direction: book.direction.as_i8(),
            depth_ahead_levels,
            depth_ahead: book.depth_ahead,
            thinness_ratio: book.thinness_ratio,
            rule_triggered: true,
            trigger_reason: "flow_imbalance+persistence+thinness".to_string(),
            ml_score: None,
            ml_filtered: None,
            traded: false,
            entry_price: None,
            entry_time_ms: None,
            exit_price: None,
            exit_time_ms: None,
            exit_reason: None,
            pnl_bps: None,
            fwd_return_5s_bps: None,
            fwd_return_15s_bps: None,
            fwd_return_30s_bps: None,
            fwd_max_favorable_bps: None,
            fwd_max_adverse_bps: None,
            label: None,
        }
    }
}

// ---------------------------------------------------------------------------
// Detector configuration — mirrors the [detector] section in TOML
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct DetectorConfig {
    /// Optional path to a position lock file.
    pub position_lock_path: Option<String>,
    pub flow_window_secs: u64,
    pub flow_imbalance_min: f64,
    pub persistence_min: f64,
    pub thinness_min: f64,
    pub min_volume: f64,
    pub cooldown_secs: u64,
    pub book_levels_ahead: usize,
    pub persistence_bucket_secs: u64,
}
