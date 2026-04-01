use detector::TapeTrade;
use std::collections::VecDeque;

// ---------------------------------------------------------------------------
// Internal representation
// ---------------------------------------------------------------------------

/// A parsed trade stored in the rolling buffer.
#[derive(Debug, Clone)]
pub struct Trade {
    pub timestamp_ms: u64,
    /// `true` = taker buy (aggressive buying pressure).
    pub is_buy: bool,
    pub qty: f64,
    pub price: f64,
}

// ---------------------------------------------------------------------------
// TradeTape
// ---------------------------------------------------------------------------

/// Rolling buffer of recent trades within a fixed time window.
///
/// Trades outside the window are evicted eagerly on every [`push`] call so
/// that the buffer never grows unbounded.
pub struct TradeTape {
    trades: VecDeque<Trade>,
    window_ms: u64,
}

impl TradeTape {
    pub fn new(window_secs: u64) -> Self {
        Self {
            trades: VecDeque::new(),
            window_ms: window_secs * 1000,
        }
    }

    /// Add a trade and evict anything older than the window relative to `now_ms`.
    pub fn push(&mut self, trade: Trade, now_ms: u64) {
        self.trades.push_back(trade);
        self.evict(now_ms);
    }

    /// Number of trades currently in the window.
    pub fn len(&self) -> usize {
        self.trades.len()
    }

    /// Returns `true` if the window contains no trades.
    pub fn is_empty(&self) -> bool {
        self.trades.is_empty()
    }

    /// Produce a snapshot of all trades in the window as detector-compatible
    /// [`TapeTrade`] values, oldest first.
    pub fn snapshot(&self) -> Vec<TapeTrade> {
        self.trades
            .iter()
            .map(|t| TapeTrade {
                timestamp_ms: t.timestamp_ms,
                is_buy: t.is_buy,
                qty: t.qty,
                price: t.price,
            })
            .collect()
    }

    // -----------------------------------------------------------------------
    // Private
    // -----------------------------------------------------------------------

    fn evict(&mut self, now_ms: u64) {
        let cutoff = now_ms.saturating_sub(self.window_ms);
        while self
            .trades
            .front()
            .map_or(false, |t| t.timestamp_ms < cutoff)
        {
            self.trades.pop_front();
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_stale_trades() {
        let mut tape = TradeTape::new(10); // 10 s window

        tape.push(
            Trade {
                timestamp_ms: 1_000,
                is_buy: true,
                qty: 1.0,
                price: 60_000.0,
            },
            5_000,
        );
        tape.push(
            Trade {
                timestamp_ms: 5_000,
                is_buy: true,
                qty: 1.0,
                price: 60_000.0,
            },
            5_000,
        );
        assert_eq!(tape.len(), 2);

        // Advance time so the first trade (ts=1000) is outside the 10 s window
        tape.push(
            Trade {
                timestamp_ms: 12_000,
                is_buy: false,
                qty: 1.0,
                price: 60_000.0,
            },
            12_000,
        );
        // ts=1000 is now 11 s behind → evicted; ts=5000 is 7 s behind → still in
        assert_eq!(tape.len(), 2);
    }

    #[test]
    fn snapshot_preserves_order() {
        let mut tape = TradeTape::new(60);
        for i in 0..5u64 {
            tape.push(
                Trade {
                    timestamp_ms: i * 1_000,
                    is_buy: true,
                    qty: 1.0,
                    price: 60_000.0,
                },
                5_000,
            );
        }
        let snap = tape.snapshot();
        assert_eq!(snap.len(), 5);
        for i in 0..4 {
            assert!(snap[i].timestamp_ms < snap[i + 1].timestamp_ms);
        }
    }
}
