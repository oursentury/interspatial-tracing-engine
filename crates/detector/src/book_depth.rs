use crate::types::{BookMetrics, Direction};

/// Compute passive book depth metrics from flow direction and book state.
///
/// * `flow_imbalance`    – from `FlowMetrics`; sign determines direction
/// * `total_volume`      – from `FlowMetrics`; used to estimate volume rate
/// * `depth_ahead_asks`  – total qty across the configured ask levels
/// * `depth_ahead_bids`  – total qty across the configured bid levels
/// * `window_secs`       – rolling window length; used to compute volume/sec
pub fn compute(
    flow_imbalance: f64,
    total_volume: f64,
    depth_ahead_asks: f64,
    depth_ahead_bids: f64,
    window_secs: u64,
) -> BookMetrics {
    let direction = if flow_imbalance >= 0.0 {
        Direction::Long
    } else {
        Direction::Short
    };

    let depth_ahead = match direction {
        Direction::Long => depth_ahead_asks,
        Direction::Short => depth_ahead_bids,
    };

    // Average aggressive volume per second over the rolling window.
    let volume_rate = total_volume / window_secs.max(1) as f64;

    // Thinness: how quickly the current flow rate would exhaust the visible book.
    // A value > 1.0 means the book would be consumed in under one second.
    let thinness_ratio = if depth_ahead > 0.0 {
        volume_rate / depth_ahead
    } else {
        f64::INFINITY
    };

    BookMetrics {
        direction,
        depth_ahead,
        thinness_ratio,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_direction_reads_asks() {
        let m = compute(0.8, 10.0, 5.0, 20.0, 30);
        assert_eq!(m.direction, Direction::Long);
        assert_eq!(m.depth_ahead, 5.0);
    }

    #[test]
    fn short_direction_reads_bids() {
        let m = compute(-0.8, 10.0, 5.0, 20.0, 30);
        assert_eq!(m.direction, Direction::Short);
        assert_eq!(m.depth_ahead, 20.0);
    }

    #[test]
    fn thinness_ratio_is_volume_rate_over_depth() {
        // volume_rate = 30.0 / 30 = 1.0;  depth = 2.0  → ratio = 0.5
        let m = compute(0.8, 30.0, 2.0, 0.0, 30);
        assert!((m.thinness_ratio - 0.5).abs() < 1e-9);
    }

    #[test]
    fn zero_depth_gives_infinity() {
        let m = compute(0.8, 10.0, 0.0, 0.0, 30);
        assert!(m.thinness_ratio.is_infinite());
    }
}
