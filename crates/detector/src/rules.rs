use crate::book_depth;
use crate::flow_pressure;
use crate::types::{BookMetrics, CandidateEvent, DetectorConfig, FlowMetrics, MarketSnapshot};
use tracing::{debug, info};

/// Stateful event detector.
///
/// Call [`Detector::check`] on every market tick. The detector evaluates the
/// rule, enforces the inter-event cooldown, and returns a [`CandidateEvent`]
/// when all conditions are satisfied.
pub struct Detector {
    config: DetectorConfig,
    /// Timestamp of the most recently emitted event; used for cooldown enforcement.
    last_event_ms: Option<u64>,
    /// When true the detector suppresses all events regardless of rule state.
    /// Set to true by the executor while a position is open.
    pub position_open: bool,
}

impl Detector {
    pub fn new(config: DetectorConfig) -> Self {
        Self {
            config,
            last_event_ms: None,
            position_open: false,
        }
    }

    /// Evaluate the current market snapshot.
    ///
    /// Returns `Some(event)` if the rule fires, `None` otherwise.
    pub fn check(&mut self, snapshot: &MarketSnapshot) -> Option<CandidateEvent> {
        if self.position_open || self.is_lock_file_present() {
            return None;
        }

        if self.in_cooldown(snapshot.timestamp_ms) {
            return None;
        }

        let window_ms = self.config.flow_window_secs * 1000;
        let bucket_ms = self.config.persistence_bucket_secs * 1000;

        let flow = flow_pressure::compute(&snapshot.trades, window_ms, bucket_ms)?;

        debug!(
            imbalance  = %format!("{:.3}", flow.flow_imbalance),
            persistence = %format!("{:.3}", flow.persistence),
            volume     = %format!("{:.4}", flow.total_volume),
            "flow tick"
        );

        let book = book_depth::compute(
            flow.flow_imbalance,
            flow.total_volume,
            snapshot.depth_ahead_asks,
            snapshot.depth_ahead_bids,
            self.config.flow_window_secs,
        );

        if !self.passes(&flow, &book) {
            return None;
        }

        let event = CandidateEvent::new(
            snapshot,
            &flow,
            &book,
            self.config.flow_window_secs,
            self.config.book_levels_ahead,
        );

        info!(
            event_id   = %event.event_id,
            direction  = event.direction,
            imbalance  = %format!("{:.3}", flow.flow_imbalance),
            persistence = %format!("{:.3}", flow.persistence),
            thinness   = %format!("{:.3}", book.thinness_ratio),
            mid        = event.mid_price,
            "candidate event fired"
        );

        self.last_event_ms = Some(snapshot.timestamp_ms);
        Some(event)
    }

    fn is_lock_file_present(&self) -> bool {
        match &self.config.position_lock_path {
            None => false,
            Some(p) => std::path::Path::new(p).exists(),
        }
    }

    fn in_cooldown(&self, now_ms: u64) -> bool {
        match self.last_event_ms {
            None => false,
            Some(last_ms) => now_ms.saturating_sub(last_ms) < self.config.cooldown_secs * 1000,
        }
    }

    fn passes(&self, flow: &FlowMetrics, book: &BookMetrics) -> bool {
        flow.flow_imbalance.abs() >= self.config.flow_imbalance_min
            && flow.persistence >= self.config.persistence_min
            && book.thinness_ratio >= self.config.thinness_min
            && flow.total_volume >= self.config.min_volume
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{MarketSnapshot, TapeTrade};

    fn config() -> DetectorConfig {
        DetectorConfig {
            position_lock_path: None,
            flow_window_secs: 30,
            flow_imbalance_min: 0.65,
            persistence_min: 0.70,
            thinness_min: 0.30,
            min_volume: 0.5,
            cooldown_secs: 30,
            book_levels_ahead: 20,
            persistence_bucket_secs: 5,
        }
    }

    /// Build a snapshot where aggressive buying dominates across all buckets.
    fn buying_snapshot(timestamp_ms: u64, depth_ahead_asks: f64) -> MarketSnapshot {
        // 30 trades spread across 30 s; 90% buys in every 5 s bucket.
        let trades: Vec<TapeTrade> = (0..30)
            .map(|i| TapeTrade {
                timestamp_ms: timestamp_ms.saturating_sub(30_000) + i as u64 * 1_000,
                is_buy: i % 10 != 0, // 9 out of 10 = 90% buys
                qty: 0.1,
                price: 60_000.0,
            })
            .collect();

        MarketSnapshot {
            timestamp_ms,
            symbol: "BTCUSDT".to_string(),
            mid_price: 60_000.0,
            best_bid: 59_999.5,
            best_ask: 60_000.5,
            spread_bps: 0.17,
            depth_ahead_asks,
            depth_ahead_bids: 20.0,
            trades,
        }
    }

    #[test]
    fn fires_when_all_conditions_met() {
        let mut d = Detector::new(config());
        // Thin asks: 0.3 BTC vs ~0.08 BTC/s volume rate → thinness ≈ 0.27... hmm
        // volume_rate = (0.1 * 30 * 0.8) / 30 = 0.08 BTC/s
        // thinness = 0.08 / 0.2 = 0.4  → passes 0.30 threshold
        let snap = buying_snapshot(1_000_000, 0.2);
        assert!(d.check(&snap).is_some());
    }

    #[test]
    fn direction_is_long_for_buying_pressure() {
        let mut d = Detector::new(config());
        let snap = buying_snapshot(1_000_000, 0.2);
        let event = d.check(&snap).unwrap();
        assert_eq!(event.direction, 1);
    }

    #[test]
    fn cooldown_suppresses_second_event() {
        let mut d = Detector::new(config());
        let snap = buying_snapshot(1_000_000, 0.2);
        assert!(d.check(&snap).is_some());
        // Same tick — well within cooldown
        assert!(d.check(&snap).is_none());
    }

    #[test]
    fn cooldown_expires_after_configured_window() {
        let mut d = Detector::new(config());
        let snap = buying_snapshot(1_000_000, 0.2);
        assert!(d.check(&snap).is_some());

        // Advance past the cooldown (30 s + 1 ms)
        let later = buying_snapshot(1_031_001, 0.2);
        assert!(d.check(&later).is_some());
    }

    #[test]
    fn suppressed_when_position_open() {
        let mut d = Detector::new(config());
        d.position_open = true;
        let snap = buying_snapshot(1_000_000, 0.2);
        assert!(d.check(&snap).is_none());
    }

    #[test]
    fn does_not_fire_when_book_is_thick() {
        let mut d = Detector::new(config());
        // Thick asks: thinness ratio will be well below 0.30
        let snap = buying_snapshot(1_000_000, 100.0);
        assert!(d.check(&snap).is_none());
    }
}
