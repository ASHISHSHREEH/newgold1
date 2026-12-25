"""
Backtest the live short bot: same market, settings and limits as run_live_short.py
(from live_settings.py), with spread and overnight costs (see backtest_engine.py).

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
from live_settings import SHORT_INSTRUMENT_ID, SHORT_PARAMS
from strategy.multi_short import MultiShortConfig, MultiShortEMA


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default=None)
    ap.add_argument("--end", default=None)
    ap.add_argument("--catalog", type=Path, default=backtest_engine.CATALOG_PATH)
    args = ap.parse_args()

    symbol = SHORT_INSTRUMENT_ID.split(".")[0]
    data = backtest_engine.load([symbol], "H1", args.catalog)
    bot = backtest_engine.run(
        MultiShortEMA, MultiShortConfig(**SHORT_PARAMS), data, "H1", args.start, args.end
    )
    if not bot.trades:
        print("No trades")
        return
    trades = pd.DataFrame(bot.trades)
    rows = {"ALL": bot.trades}
    rows |= {f"{year}": g.to_dict("records") for year, g in trades.groupby(trades["closed"].dt.year)}
    print(pd.DataFrame({name: backtest_engine.summary(t) for name, t in rows.items()}).T.to_string())


if __name__ == "__main__":
    main()
