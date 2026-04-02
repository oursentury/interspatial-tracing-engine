import pandas as pd
import polars as pl
import json
import argparse
import numpy as np
from pathlib import Path

def load_events(event_log_path: str):
    """Load JSONL event log."""
    events = []
    with open(event_log_path, 'r') as f:
        for line in f:
            events.append(json.loads(line))
    return pd.DataFrame(events)

def calculate_forward_returns(events_df, prices_df, horizons_ms=[5000, 15000, 30000]):
    """
    Merge events with price data and calculate forward returns for each horizon.
    """
    # prices_df should have 'timestamp_ms' and 'mid_price'
    events_pl = pl.from_pandas(events_df).sort("timestamp_ms")
    prices_pl = pl.from_pandas(prices_df).sort("timestamp_ms")

    # We want to look forward, so for each event timestamp, find the price at timestamp + horizon
    for horizon in horizons_ms:
        # Create a shifted price df where timestamps are shifted BACKWARDS by the horizon
        # so that when we join with events, we are getting the future price
        shifted_prices = prices_pl.with_columns(
            pl.col("timestamp_ms").sub(horizon).alias("event_timestamp")
        ).select(["event_timestamp", "mid_price"]).rename({"mid_price": f"price_{horizon}ms"})

        # Merge using join_asof
        events_pl = events_pl.join_asof(
            shifted_prices,
            left_on="timestamp_ms",
            right_on="event_timestamp",
            strategy="forward"
        )

        # Calculate return in bps
        events_pl = events_pl.with_columns(
            ((pl.col(f"price_{horizon}ms") - pl.col("mid_price")) / pl.col("mid_price") * 10000).alias(f"fwd_return_{horizon}ms_bps")
        )

    return events_pl.to_pandas()

def calculate_excursions(events_df, prices_df, window_ms=60000):
    """
    Calculate Max Favorable Excursion (MFE) and Max Adverse Excursion (MAE)
    within a fixed window after the event.
    """
    mfe_list = []
    mae_list = []

    prices_df = prices_df.set_index("timestamp_ms")

    for _, event in events_df.iterrows():
        t_start = event["timestamp_ms"]
        t_end = t_start + window_ms
        direction = event["direction"]
        entry_price = event["mid_price"]

        window = prices_df.loc[t_start:t_end]
        if window.empty:
            mfe_list.append(np.nan)
            mae_list.append(np.nan)
            continue

        prices = window["mid_price"].values

        if direction == 1: # Long
            mfe = (prices.max() - entry_price) / entry_price * 10000
            mae = (entry_price - prices.min()) / entry_price * 10000
        else: # Short
            mfe = (entry_price - prices.min()) / entry_price * 10000
            mae = (prices.max() - entry_price) / entry_price * 10000

        mfe_list.append(mfe)
        mae_list.append(mae)

    events_df["fwd_max_favorable_bps"] = mfe_list
    events_df["fwd_max_adverse_bps"] = mae_list
    return events_df

def label_event(row) -> str:
    """
    Label an event based on forward returns and excursions.
    """
    mfe = row["fwd_max_favorable_bps"]
    mae = row["fwd_max_adverse_bps"]
    # Using 15s return as the primary indicator
    fwd_return = row.get("fwd_return_15000ms_bps", 0)

    if pd.isna(mfe) or pd.isna(mae):
        return "neutral"

    if mfe > 2 * mae and mfe > 5: # Some minimum threshold for 'good'
        return "good"
    elif mae > 2 * mfe and mae > 5:
        return "bad"
    else:
        return "neutral"

def main():
    parser = argparse.ArgumentParser(description="Label candidate events for research.")
    parser.add_argument("--events", type=str, required=True, help="Path to events.jsonl")
    parser.add_argument("--prices", type=str, required=True, help="Path to price history (CSV/Parquet)")
    parser.add_argument("--output", type=str, required=True, help="Path to save labeled events")
    args = parser.parse_args()

    print(f"Loading events from {args.events}...")
    events_df = load_events(args.events)

    print(f"Loading prices from {args.prices}...")
    if args.prices.endswith(".parquet"):
        prices_df = pd.read_parquet(args.prices)
    else:
        prices_df = pd.read_csv(args.prices)

    print("Calculating forward returns...")
    events_df = calculate_forward_returns(events_df, prices_df)

    print("Calculating excursions...")
    events_df = calculate_excursions(events_df, prices_df)

    print("Labeling events...")
    events_df["label"] = events_df.apply(label_event, axis=1)

    print(f"Saving labeled events to {args.output}...")
    events_df.to_json(args.output, orient="records", lines=True)

if __name__ == "__main__":
    main()
