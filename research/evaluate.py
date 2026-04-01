import pandas as pd
import argparse
import json

def main():
    parser = argparse.ArgumentParser(description="Evaluate strategy performance.")
    parser.add_argument("--events", type=str, required=True, help="Path to events.jsonl")
    args = parser.parse_args()

    print(f"Loading events from {args.events}...")
    events = []
    with open(args.events, 'r') as f:
        for line in f:
            events.append(json.loads(line))

    df = pd.DataFrame(events)

    # Strategy metrics calculation logic
    print("Strategy Performance Metrics:")
    print("-" * 30)
    print(f"Total events detected: {len(df)}")

    if 'traded' in df.columns and df['traded'].any():
        trades = df[df['traded']]
        wins = trades[trades['pnl_bps'] > 0]
        losses = trades[trades['pnl_bps'] <= 0]

        win_rate = len(wins) / len(trades)
        total_profit = wins['pnl_bps'].sum()
        total_loss = abs(losses['pnl_bps'].sum())
        profit_factor = total_profit / total_loss if total_loss > 0 else float('inf')

        # Simple Max Drawdown calculation on trade-by-trade PnL
        cumulative_pnl = trades['pnl_bps'].cumsum()
        peak = cumulative_pnl.expanding(min_periods=1).max()
        drawdown = (cumulative_pnl - peak).min()

        # Avg Duration placeholder
        if 'entry_time_ms' in trades.columns and 'exit_time_ms' in trades.columns:
            avg_duration_ms = (trades['exit_time_ms'] - trades['entry_time_ms']).mean()
            print(f"Average Trade Duration (ms): {avg_duration_ms:.2f}")

        print(f"Win Rate: {win_rate:.2%}")
        print(f"Profit Factor: {profit_factor:.2f}")
        print(f"Max Drawdown (bps): {drawdown:.2f}")

    if 'label' in df.columns:
        print(f"Label Distribution:\n{df['label'].value_counts(normalize=True)}")

if __name__ == "__main__":
    main()
