"""
Backtest the live short bot: same markets, settings and limits as run_live_short.py
(from live_settings.py), with spread and overnight costs (see backtest_engine.py).
Lots are fixed here and results are in R, so the daily loss limit is off.

Run:
    .venv\\Scripts\\python run_backtest_short.py
    .venv\\Scripts\\python run_backtest_short.py --start 2022-01-01 --end 2023-01-01

Needs pull_history.py and then build_catalog_multi.py. To compare detectors, exits and
markets, use run_edge_hunt.py and run_exit_variants.py.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

import backtest_engine
from live_settings import SHORT_PARAMS, SYMBOLS
from strategy.multi_short import MultiShortConfig, MultiShortEMA


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default=None)
    ap.add_argument("--end", default=None)
    ap.add_argument("--catalog", type=Path, default=backtest_engine.CATALOG_PATH)
    args = ap.parse_args()

    data = backtest_engine.load(SYMBOLS, "H1", args.catalog)
    config = MultiShortConfig(**{**SHORT_PARAMS, "daily_loss_pct": 0.0})
    bot = backtest_engine.run(MultiShortEMA, config, data, "H1", args.start, args.end)
    if not bot.trades:
        print("No trades")
        return
    trades = pd.DataFrame(bot.trades)
    rows = {"ALL": bot.trades}
    rows |= {f"{year}": g.to_dict("records") for year, g in trades.groupby(trades["closed"].dt.year)}
    print(pd.DataFrame({name: backtest_engine.summary(t) for name, t in rows.items()}).T.to_string())


if __name__ == "__main__":
    main()
