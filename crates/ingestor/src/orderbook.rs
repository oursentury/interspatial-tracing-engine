use anyhow::{Context, Result};
use ordered_float::OrderedFloat;
use serde::Deserialize;
use std::collections::BTreeMap;

// ---------------------------------------------------------------------------
// Wire format from Bybit V5 WebSocket
// ---------------------------------------------------------------------------

/// Bybit V5 orderbook data payload (snapshot and delta share the same shape).
#[derive(Debug, Deserialize)]
pub struct OrderbookPayload {
    /// Symbol, e.g. "BTCUSDT".
    pub s: String,
    /// Bid levels: each entry is [price_string, qty_string].
    pub b: Vec<[String; 2]>,
    /// Ask levels: each entry is [price_string, qty_string].
    pub a: Vec<[String; 2]>,
    /// Update ID; monotonically increasing within the connection.
    pub u: u64,
    /// Cross-connection sequence number.
    pub seq: u64,
}

// ---------------------------------------------------------------------------
// Maintained book state
// ---------------------------------------------------------------------------

/// In-memory L2 order book maintained from Bybit snapshot + delta messages.
///
/// Bids and asks are stored as `BTreeMap<OrderedFloat<f64>, f64>` so that:
/// - Bids can be iterated highest-first via `.iter().rev()`.
/// - Asks can be iterated lowest-first via `.iter()`.
/// - Price lookup and update are O(log n).
#[derive(Debug, Default)]
pub struct Orderbook {
    pub bids: BTreeMap<OrderedFloat<f64>, f64>,
    pub asks: BTreeMap<OrderedFloat<f64>, f64>,
    pub last_update_id: u64,
    pub seq: u64,
}

impl Orderbook {
    /// Replace the entire book from a snapshot payload.
    pub fn apply_snapshot(&mut self, payload: &OrderbookPayload) -> Result<()> {
        self.bids = parse_levels(&payload.b).context("failed to parse bid snapshot")?;
        self.asks = parse_levels(&payload.a).context("failed to parse ask snapshot")?;
        self.last_update_id = payload.u;
        self.seq = payload.seq;
        Ok(())
    }

    /// Apply an incremental delta. A qty of "0" means remove that price level.
    pub fn apply_delta(&mut self, payload: &OrderbookPayload) -> Result<()> {
        apply_delta_levels(&mut self.bids, &payload.b).context("failed to apply bid delta")?;
        apply_delta_levels(&mut self.asks, &payload.a).context("failed to apply ask delta")?;
        self.last_update_id = payload.u;
        self.seq = payload.seq;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Derived quantities used by the detector
    // -----------------------------------------------------------------------

    /// Highest bid price.
    pub fn best_bid(&self) -> Option<f64> {
        self.bids.keys().next_back().map(|k| k.0)
    }

    /// Lowest ask price.
    pub fn best_ask(&self) -> Option<f64> {
        self.asks.keys().next().map(|k| k.0)
    }

    /// Arithmetic mid between best bid and best ask.
    pub fn mid_price(&self) -> Option<f64> {
        Some((self.best_bid()? + self.best_ask()?) / 2.0)
    }

    /// Bid-ask spread expressed in basis points.
    pub fn spread_bps(&self) -> Option<f64> {
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        let mid = (bid + ask) / 2.0;
        Some((ask - bid) / mid * 10_000.0)
    }

    /// Sum of qty across the `levels` nearest ask levels.
    /// Used as passive supply ahead of a potential long.
    pub fn depth_ahead_asks(&self, levels: usize) -> f64 {
        self.asks.values().take(levels).sum()
    }

    /// Sum of qty across the `levels` nearest bid levels.
    /// Used as passive demand ahead of a potential short.
    pub fn depth_ahead_bids(&self, levels: usize) -> f64 {
        self.bids.values().rev().take(levels).sum()
    }

    /// Returns `true` when the book has at least one bid and one ask, and the
    /// spread is positive (best bid < best ask).
    pub fn is_valid(&self) -> bool {
        match (self.best_bid(), self.best_ask()) {
            (Some(bid), Some(ask)) => bid < ask,
            _ => false,
        }
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

fn parse_levels(raw: &[[String; 2]]) -> Result<BTreeMap<OrderedFloat<f64>, f64>> {
    let mut map = BTreeMap::new();
    for [price_str, qty_str] in raw {
        let price: f64 = price_str
            .parse()
            .with_context(|| format!("invalid price: {price_str}"))?;
        let qty: f64 = qty_str
            .parse()
            .with_context(|| format!("invalid qty: {qty_str}"))?;
        if qty > 0.0 {
            map.insert(OrderedFloat(price), qty);
        }
    }
    Ok(map)
}

fn apply_delta_levels(
    map: &mut BTreeMap<OrderedFloat<f64>, f64>,
    raw: &[[String; 2]],
) -> Result<()> {
    for [price_str, qty_str] in raw {
        let price: f64 = price_str
            .parse()
            .with_context(|| format!("invalid price: {price_str}"))?;
        let qty: f64 = qty_str
            .parse()
            .with_context(|| format!("invalid qty: {qty_str}"))?;
        let key = OrderedFloat(price);
        if qty == 0.0 {
            map.remove(&key);
        } else {
            map.insert(key, qty);
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn level(price: &str, qty: &str) -> [String; 2] {
        [price.to_string(), qty.to_string()]
    }

    fn snapshot_payload(bids: Vec<[String; 2]>, asks: Vec<[String; 2]>) -> OrderbookPayload {
        OrderbookPayload {
            s: "BTCUSDT".to_string(),
            b: bids,
            a: asks,
            u: 1,
            seq: 1,
        }
    }

    #[test]
    fn snapshot_populates_book() {
        let mut book = Orderbook::default();
        let payload = snapshot_payload(
            vec![level("60000.0", "1.0"), level("59999.0", "2.0")],
            vec![level("60001.0", "1.5"), level("60002.0", "3.0")],
        );
        book.apply_snapshot(&payload).unwrap();

        assert!(book.is_valid());
        assert_eq!(book.best_bid(), Some(60_000.0));
        assert_eq!(book.best_ask(), Some(60_001.0));
    }

    #[test]
    fn delta_removes_level_when_qty_is_zero() {
        let mut book = Orderbook::default();
        book.apply_snapshot(&snapshot_payload(
            vec![level("60000.0", "1.0"), level("59999.0", "2.0")],
            vec![level("60001.0", "1.5")],
        ))
        .unwrap();

        // Remove best bid
        book.apply_delta(&OrderbookPayload {
            s: "BTCUSDT".to_string(),
            b: vec![level("60000.0", "0")],
            a: vec![],
            u: 2,
            seq: 2,
        })
        .unwrap();

        assert_eq!(book.best_bid(), Some(59_999.0));
    }

    #[test]
    fn depth_aggregation_is_correct() {
        let mut book = Orderbook::default();
        book.apply_snapshot(&snapshot_payload(
            vec![
                level("60000.0", "1.0"),
                level("59999.0", "2.0"),
                level("59998.0", "3.0"),
            ],
            vec![level("60001.0", "0.5"), level("60002.0", "0.5")],
        ))
        .unwrap();

        assert!((book.depth_ahead_asks(2) - 1.0).abs() < 1e-9);
        assert!((book.depth_ahead_bids(2) - 3.0).abs() < 1e-9);
    }

    #[test]
    fn invalid_before_snapshot() {
        let book = Orderbook::default();
        assert!(!book.is_valid());
    }
}
