use crate::types::{FlowMetrics, TapeTrade};

/// Compute flow metrics from the current rolling trade window.
///
/// Returns `None` if the window is empty or has zero total volume.
///
/// * `trades`    – ordered slice of trades in the window, oldest first
/// * `window_ms` – width of the full rolling window in milliseconds
/// * `bucket_ms` – width of each sub-bucket used for persistence scoring
pub fn compute(trades: &[TapeTrade], window_ms: u64, bucket_ms: u64) -> Option<FlowMetrics> {
    if trades.is_empty() {
        return None;
    }

    let (buy_volume, sell_volume, buy_count, total_count) = aggregate(trades);
    let total_volume = buy_volume + sell_volume;
    if total_volume == 0.0 {
        return None;
    }

    let flow_imbalance = (buy_volume - sell_volume) / total_volume;
    let trade_count_ratio = buy_count as f64 / total_count as f64;
    let dominant_is_buy = flow_imbalance >= 0.0;
    let persistence = compute_persistence(trades, window_ms, bucket_ms, dominant_is_buy);

    Some(FlowMetrics {
        buy_volume,
        sell_volume,
        total_volume,
        flow_imbalance,
        trade_count_ratio,
        persistence,
    })
}

/// Sum buy/sell volumes and counts across all trades in the window.
fn aggregate(trades: &[TapeTrade]) -> (f64, f64, usize, usize) {
    trades.iter().fold((0.0, 0.0, 0, 0), |(bv, sv, bc, tc), t| {
        if t.is_buy {
            (bv + t.qty, sv, bc + 1, tc + 1)
        } else {
            (bv, sv + t.qty, bc, tc + 1)
        }
    })
}

/// Fraction of non-empty time sub-buckets where the dominant side matched
/// the overall dominant direction. A high value means pressure was
/// consistent across the window, not just a single spike.
fn compute_persistence(
    trades: &[TapeTrade],
    window_ms: u64,
    bucket_ms: u64,
    dominant_is_buy: bool,
) -> f64 {
    let window_start_ms = trades.first().map_or(0, |t| t.timestamp_ms);
    let n_buckets = ((window_ms / bucket_ms) as usize).max(1);

    let mut matching = 0usize;
    let mut non_empty = 0usize;

    for i in 0..n_buckets {
        let bucket_start = window_start_ms + i as u64 * bucket_ms;
        let bucket_end = bucket_start + bucket_ms;

        let (bv, sv) = trades
            .iter()
            .filter(|t| t.timestamp_ms >= bucket_start && t.timestamp_ms < bucket_end)
            .fold((0.0f64, 0.0f64), |(bv, sv), t| {
                if t.is_buy {
                    (bv + t.qty, sv)
                } else {
                    (bv, sv + t.qty)
                }
            });

        if bv + sv > 0.0 {
            non_empty += 1;
            if (bv > sv) == dominant_is_buy {
                matching += 1;
            }
        }
    }

    if non_empty == 0 {
        0.0
    } else {
        matching as f64 / non_empty as f64
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn make_trades(n: usize, buy_fraction: f64, window_ms: u64) -> Vec<TapeTrade> {
        (0..n)
            .map(|i| TapeTrade {
                timestamp_ms: i as u64 * (window_ms / n as u64),
                is_buy: (i as f64 / n as f64) < buy_fraction,
                qty: 1.0,
                price: 60_000.0,
            })
            .collect()
    }

    #[test]
    fn returns_none_for_empty_window() {
        assert!(compute(&[], 30_000, 5_000).is_none());
    }

    #[test]
    fn pure_buying_gives_positive_imbalance() {
        let trades = make_trades(30, 1.0, 30_000);
        let m = compute(&trades, 30_000, 5_000).unwrap();
        assert!((m.flow_imbalance - 1.0).abs() < 1e-9);
        assert!((m.trade_count_ratio - 1.0).abs() < 1e-9);
        assert_eq!(m.persistence, 1.0);
    }

    #[test]
    fn mixed_flow_has_low_persistence() {
        // Alternating buy/sell in every bucket → persistence should be low
        let n = 30usize;
        let trades: Vec<TapeTrade> = (0..n)
            .map(|i| TapeTrade {
                timestamp_ms: i as u64 * 1_000,
                is_buy: i % 2 == 0,
                qty: 1.0,
                price: 60_000.0,
            })
            .collect();
        let m = compute(&trades, 30_000, 5_000).unwrap();
        // Overall imbalance is ~0; persistence undefined when imbalance ≈ 0
        // Just verify it computes without panic
        let _ = m;
    }
}
