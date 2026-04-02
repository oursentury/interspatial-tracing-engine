import pandas as pd
import argparse
import json
import numpy as np

def main():
    parser = argparse.ArgumentParser(description="Evaluate strategy performance.")
    parser.add_argument("--events", type=str, required=True, help="Path to events.jsonl (must be labeled)")
    args = parser.parse_args()

    print(f"Loading events from {args.events}...")
    events = []
    with open(args.events, 'r') as f:
        for line in f:
            events.append(json.loads(line))

    df = pd.DataFrame(events)

    if df.empty:
        print("No events found.")
        return

    print("\nStrategy Performance Metrics:")
    print("-" * 30)
    print(f"Total events detected: {len(df)}")

    # 1. Base Rate Analysis
    if 'label' in df.columns:
        counts = df['label'].value_counts()
        print("\nLabel Distribution:")
        for label, count in counts.items():
            print(f"  {label:8}: {count:4} ({count/len(df):.2%})")

    # 2. Traded PnL Analysis
    if 'traded' in df.columns and df['traded'].any():
        trades = df[df['traded']]
        print(f"\nExecution Analysis ({len(trades)} trades):")

        wins = trades[trades['pnl_bps'] > 0]
        losses = trades[trades['pnl_bps'] <= 0]

        win_rate = len(wins) / len(trades)
        total_profit = wins['pnl_bps'].sum()
        total_loss = abs(losses['pnl_bps'].sum())
        profit_factor = total_profit / total_loss if total_loss > 0 else float('inf')

        avg_pnl = trades['pnl_bps'].mean()
        std_pnl = trades['pnl_bps'].std()
        sharpe = (avg_pnl / std_pnl) * np.sqrt(len(trades)) if std_pnl > 0 else 0

        # Simple Max Drawdown calculation
        cumulative_pnl = trades['pnl_bps'].cumsum()
        peak = cumulative_pnl.expanding(min_periods=1).max()
        drawdown = (cumulative_pnl - peak).min()

        print(f"  Win Rate:       {win_rate:.2%}")
        print(f"  Profit Factor:  {profit_factor:.2f}")
        print(f"  Avg PnL (bps):  {avg_pnl:.2f}")
        print(f"  Max DD (bps):   {drawdown:.2f}")
        print(f"  Event Sharpe:   {sharpe:.2f}")

        if 'entry_time_ms' in trades.columns and 'exit_time_ms' in trades.columns:
            durations = (trades['exit_time_ms'] - trades['entry_time_ms']) / 1000
            print(f"  Avg Duration:   {durations.mean():.2f}s")

    # 3. Predictor potential (if ML score exists)
    if 'ml_score' in df.columns and df['ml_score'].notna().any():
        print("\nML Filter Analysis:")
        # Placeholder for correlation or AUC if labels exist
        pass

if __name__ == "__main__":
    main()
