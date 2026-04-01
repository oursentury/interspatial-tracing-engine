# Microstructure Event Trading System — Architecture Design

This is a well-reasoned reset. The core insight — that the trade idea is an *event* (aggressive flow meets thin book), not a *row* — changes everything about the architecture. Here's the full design.

---

## 1. Project Structure

```
momentum/
├── Cargo.toml                  # Workspace root
├── crates/
│   ├── ingestor/               # Rust: WebSocket → internal state
│   │   ├── src/
│   │   │   ├── main.rs
│   │   │   ├── ws_client.rs    # Bybit WS connection, reconnect logic
│   │   │   ├── orderbook.rs    # Level-2 book maintenance
│   │   │   ├── trade_tape.rs   # Recent aggressive trade ring buffer
│   │   │   └── event_sink.rs   # Writes candidate events to JSONL
│   │   └── Cargo.toml
│   ├── detector/               # Rust: rule-based event detection (lib)
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── flow_pressure.rs   # Aggressive flow metrics
│   │   │   ├── book_depth.rs      # Passive liquidity ahead
│   │   │   └── rules.rs           # Compose signals into candidate events
│   │   └── Cargo.toml
│   └── executor/               # Rust: order management + position
│       ├── src/
│       │   ├── main.rs
│       │   ├── event_reader.rs    # Reads from event queue (channel or file tail)
│       │   ├── position.rs        # Single open position state machine
│       │   ├── order_manager.rs   # Place/cancel/amend via Bybit REST
│       │   └── exit_logic.rs      # Rule-based exits (trailing, timeout)
│       └── Cargo.toml
├── research/                   # Python: offline analysis only
│   ├── pyproject.toml
│   ├── label_events.py         # Attach forward outcomes to logged events
│   ├── explore.ipynb
│   ├── train_filter.py         # Optional ML filter training
│   └── evaluate.py             # Strategy performance analysis
├── config/
│   ├── demo.toml
│   └── live.toml               # Kept out of git
├── data/
│   └── events/                 # JSONL event logs (gitignored)
└── README.md
```

**Key principle:** `detector` is a library crate used by `ingestor`. The executor is a separate process. They communicate via a shared event queue — a named Unix socket, a Redis stream, or simply a watched JSONL file, depending on your latency needs. Start with a file tail; upgrade later.

---

## 2. Event Detector Spec

The detector answers one question: *"Is there a credible setup right now?"*

### Inputs (computed per tick, on every book update or trade)

**A. Flow Pressure** — from `trade_tape` (rolling window, configurable 20–50s)

```
buy_volume   = sum of taker-buy qty in window
sell_volume  = sum of taker-sell qty in window
total_volume = buy_volume + sell_volume

flow_imbalance = (buy_volume - sell_volume) / total_volume
  → range [-1, +1]; +1 = pure aggressive buying
  
trade_count_ratio = count(buy trades) / count(all trades)
  → confirms it's not a few large orders skewing volume

persistence = fraction of sub-windows (e.g., 5s buckets) 
              where the dominant side was the same
  → eliminates erratic alternating flow
```

**B. Passive Book Depth Ahead** — from `orderbook` (next N levels in direction of pressure)

```
direction = sign(flow_imbalance)   # +1 = look at asks, -1 = look at bids

absorbed_levels = first K levels where cumulative qty < aggressive_volume_rate
  → how many levels the current flow rate could eat in ~T seconds

depth_ahead = sum of qty across next 20 ask (or bid) levels

thinness_ratio = aggressive_volume_rate / depth_ahead
  → how quickly current flow would consume the visible book
  → > 1.0 means flow exceeds book depth; < 0.05 means book is thick
```

### Trigger Rule (first version — keep it simple)

```
CANDIDATE EVENT if ALL of:
  abs(flow_imbalance)  >= FLOW_IMBALANCE_MIN      # e.g., 0.65
  persistence          >= PERSISTENCE_MIN          # e.g., 0.70
  thinness_ratio       >= THINNESS_MIN             # e.g., 0.30
  total_volume         >= MIN_VOLUME               # noise floor
  no open position currently held
```

Direction of trade follows sign of `flow_imbalance`.

**Cooldown:** After a candidate event fires, suppress further events for `COOLDOWN_SECS` (e.g., 30s) to avoid stacking entries from the same move.

---

## 3. Event Log Schema

Every candidate event (whether traded or not) is written to JSONL immediately. This is your ground truth for all future research.

```jsonc
{
  // Identity
  "event_id": "uuid-v4",
  "symbol": "BTCUSDT",
  "timestamp_ms": 1714000000000,       // UTC ms, when rule fired

  // Market snapshot at trigger
  "mid_price": 62341.50,
  "best_bid": 62341.00,
  "best_ask": 62342.00,
  "spread_bps": 1.6,

  // Flow signals
  "window_secs": 30,
  "buy_volume": 14.32,
  "sell_volume": 3.10,
  "flow_imbalance": 0.785,
  "persistence": 0.80,
  "trade_count_ratio": 0.74,

  // Book signals
  "direction": 1,                      // +1 long, -1 short
  "depth_ahead_20": 42.5,              // total qty in next 20 levels
  "thinness_ratio": 0.34,

  // Rule outcome
  "rule_triggered": true,
  "trigger_reason": "flow_imbalance+persistence+thinness",
  
  // ML filter (filled in later if used)
  "ml_score": null,
  "ml_filtered": null,

  // Execution outcome (filled in by executor)
  "traded": false,
  "entry_price": null,
  "entry_time_ms": null,
  "exit_price": null,
  "exit_time_ms": null,
  "exit_reason": null,                 // "tp" | "sl" | "timeout" | "trail"
  "pnl_bps": null,

  // Forward labels (filled in offline by label_events.py)
  "fwd_return_5s_bps": null,
  "fwd_return_15s_bps": null,
  "fwd_return_30s_bps": null,
  "fwd_max_favorable_bps": null,       // max excursion in direction
  "fwd_max_adverse_bps": null,         // max adverse excursion
  "label": null                        // "good" | "neutral" | "bad"
}
```

Write all fields at trigger time that are known. Patch the record when execution completes. Patch forward labels in offline research.

---

## 4. Labeling Events for Research

Labels are assigned *offline*, in Python, after the fact. `label_events.py` loads the JSONL event log and price history (Parquet), then computes forward outcomes.

### Label Logic (first pass)

```python
def label_event(event, price_series) -> str:
    direction = event["direction"]
    entry_price = event["mid_price"]   # or actual entry if traded

    fwd_15s = forward_return(price_series, event["timestamp_ms"], 15_000)
    fwd_max_fav = max_favorable_excursion(price_series, event["timestamp_ms"], 60_000, direction)
    fwd_max_adv = max_adverse_excursion(price_series, event["timestamp_ms"], 60_000, direction)

    # "Good" = clear directional follow-through before significant adverse move
    if fwd_max_fav > 2 * fwd_max_adv and fwd_15s * direction > 0:
        return "good"
    # "Bad" = immediately reversed
    elif fwd_max_adv > 2 * fwd_max_fav:
        return "bad"
    else:
        return "neutral"
```

### What to store per event for labeling

The price series needs to be stored separately — write a 1-second OHLCV Parquet alongside the event log, keyed by `timestamp_ms`. The labeler joins on time.

---

## 5. ML as an Optional Filter Layer

The rule fires first. ML only acts as a gate.

```
[Rule Detector] → candidate_event
                      ↓
              [ML Filter] (optional)
              ├── enabled=false  →  pass through
              └── enabled=true   →  score event
                                     ├── score >= threshold  →  pass
                                     └── score < threshold   →  suppress (still logged)
                      ↓
              [Executor]
```

### What ML trains on

- Features: all numeric fields in the event log (`flow_imbalance`, `persistence`, `thinness_ratio`, `spread_bps`, time-of-day, etc.)
- Target: the `label` field from offline labeling (binary: `good` vs `not-good`, or ternary)
- Model: start with gradient boosted trees (XGBoost/LightGBM) — fast, interpretable, good on tabular data with few features
- Do **not** use sequential/temporal models until you have a meaningful event corpus (500+ labeled events minimum)

### How ML integrates at runtime

Option A (simple): The executor calls a Python subprocess or HTTP service that returns a score. Latency ~5–20ms — acceptable for 20–50s setup windows.

Option B (embedded): Export the trained model to ONNX; call it from Rust via `ort`. Zero external dependency.

Start with Option A. The score threshold is a config parameter, never hard-coded.

### Discipline rule

The ML filter must never be the *reason* an event exists. If ML alone says "this looks good" but the rule didn't fire, no trade. ML is a veto, not a trigger.

---

## 6. Executor Flow

The executor is a single-purpose process. It watches for candidate events and manages one position at a time.

```
State machine:

  IDLE
    ↓  (event arrives, not filtered)
  ENTERING  
    → place limit order at mid or slight improvement
    → set entry timeout (e.g., 2s; if not filled, cancel and return to IDLE)
    ↓  (fill confirmed)
  IN_POSITION
    → set initial stop (e.g., X bps adverse from entry)
    → set profit target (e.g., Y bps favorable, or trailing)
    → set max hold timeout (e.g., 30s)
    ↓  (exit condition met)
  EXITING
    → place closing order
    → wait for fill confirmation
    ↓  (closed)
  IDLE
```

### Exit design (lessons from prior work)

- Do **not** use fixed symmetric TP/SL. Fees + spread eat fixed small targets.
- Prefer: **trail the stop** once the trade moves favorably (e.g., once +3 bps, trail at +1 bps).
- Use **timeout exit** as a catch-all: if the move doesn't happen within 30s, get out flat.
- Log exit reason in the event record so you can analyze which exits are leaking.

### Executor–Detector coupling

The executor holds a `position_open: bool` flag and exposes it back to the detector (via shared memory, a file, or a channel). The detector will not emit a new event while a position is open — this is enforced in the detector, not just hoped for in the executor.

---

## 7. First Implementation Slice

Build in this order. Each slice is independently testable before the next begins.

### Slice 1 — Orderbook + Trade Tape (1–2 days)
- `ingestor`: Connect to Bybit public WS (orderbook L2 + trades feed)
- Maintain a correct L2 book (handle snapshots + deltas)
- Maintain a ring buffer of recent trades with timestamps
- Log raw data to JSONL for offline inspection
- **Test:** Replay 10 minutes of data; verify book is consistent (bid < ask, no gaps)

### Slice 2 — Flow Pressure + Depth Metrics (1 day)
- `detector`: Implement `flow_pressure.rs` and `book_depth.rs`
- Compute `flow_imbalance`, `persistence`, `thinness_ratio` on each tick
- Write computed metrics to a debug log (CSV or JSONL) for offline plotting
- **Test:** Plot metrics against price; visually verify flow spikes precede moves

### Slice 3 — Rule Engine + Event Log (1 day)
- `detector`: Implement `rules.rs` with the trigger logic
- Emit candidate events to JSONL with full schema
- Tune thresholds so events fire ~2–10 times per hour (not too rare, not noise)
- **Test:** Run for a few hours; inspect events manually; does the context look right?

### Slice 4 — Labeling Pipeline (1 day)
- `research/label_events.py`: Load events + price history; attach forward labels
- Plot labeled events on a price chart; sanity-check "good" vs "bad"
- **Do not train ML yet.** Just understand the base rate of good events

### Slice 5 — Executor (2–3 days)
- Connect to Bybit demo REST API
- Implement the state machine: IDLE → ENTERING → IN_POSITION → EXITING
- Start with market orders to confirm the loop works end-to-end
- Transition to limit orders once round-trip is verified
- **Test:** Place 20–30 demo trades; verify PnL accounting and state transitions

### Slice 6 — Evaluation Loop (ongoing)
- After 100+ events (traded or logged), run `evaluate.py`
- Measure: event base rate, good/bad/neutral split, traded PnL, slippage, exit quality
- Adjust thresholds before touching ML

---

## 8. What Not to Build Yet

To keep this tractable: don't build multi-symbol support, the ML filter, a Prometheus exporter, or a web dashboard until the event detection loop has been validated with real forward-test results. The architecture supports all of these cleanly — just leave the interfaces defined and the implementations empty.

---

## Summary

| Component | Language | Responsibility |
|---|---|---|
| `ingestor` | Rust | WS feed, book maintenance, trade tape |
| `detector` | Rust (lib) | Flow metrics, rule engine, event emission |
| `executor` | Rust | State machine, order placement, exit logic |
| `research/` | Python | Labeling, ML training, evaluation |
| Event log | JSONL | Shared ground truth; append-only |

The critical discipline is: **the rule fires first, the event log captures everything, and execution is just one consumer of that log.** This means you can replay, retune, and research without ever rerunning the executor.
