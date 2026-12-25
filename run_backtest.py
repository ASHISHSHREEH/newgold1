"""
Backtest the live long bot: same markets, settings, limits and lots as run_live.py
(all from live_settings.py), with spread and overnight costs (see backtest_engine.py).

Run:
    .venv\\Scripts\\python run_backtest.py                        # H1, full history
    .venv\\Scripts\\python run_backtest.py --timeframe M15        # the bars the live bot uses
    .venv\\Scripts\\python run_backtest.py --start 2023-01-01 --end 2024-01-01 --equity 500000

Needs pull_history.py and then build_catalog_multi.py, for the same timeframe.
R is the result of a trade divided by what it risked at its first stop.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

import backtest_engine
from live_settings import LONG_PARAMS, SYMBOLS
from price_history import TIMEFRAMES
from strategy.ema_cross import EMACross, EMACrossConfig


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--timeframe", choices=TIMEFRAMES, default="H1")
    ap.add_argument("--start", default=None)
    ap.add_argument("--end", default=None)
    ap.add_argument("--equity", type=float, default=backtest_engine.START_EQUITY, help="yen")
    ap.add_argument("--catalog", type=Path, default=backtest_engine.CATALOG_PATH)
    ap.add_argument("--out", help="write every trade to this CSV file")
    args = ap.parse_args()

    data = backtest_engine.load(SYMBOLS, args.timeframe, args.catalog)
    config = EMACrossConfig(**LONG_PARAMS, sizing=backtest_engine.sizing(SYMBOLS))
    bot = backtest_engine.run(
        EMACross, config, data, args.timeframe, args.start, args.end, args.equity
    )
    if args.timeframe != "M15":
        print("NOTE: the live bot trades M15 bars. This run says little about its results.\n")
    if not bot.trades:
        print("No trades")
        return

    trades = pd.DataFrame(bot.trades)
    rows = {"ALL": bot.trades}
    rows |= {f"{sym}": g.to_dict("records") for sym, g in trades.groupby("symbol")}
    rows |= {f"{year}": g.to_dict("records") for year, g in trades.groupby(trades["closed"].dt.year)}
    print(pd.DataFrame({name: backtest_engine.summary(t) for name, t in rows.items()}).T.to_string())
    print(f"\nExits: {trades['reason'].value_counts().to_dict()}")
    print(f"Signals skipped because the smallest lot was too risky: {bot.unaffordable}")
    print(f"Account: {args.equity:,.0f} -> {trades['balance'].iloc[-1]:,.0f} yen "
          f"(lowest {trades['balance'].min():,.0f})")
    if args.out:
        trades.to_csv(args.out, index=False)
        print(f"Trades written to {args.out}")


if __name__ == "__main__":
    main()
