"""
Edge-hunt harness for the short strategy (MultiShortEMA).

Goal: hunt for a DURABLE short edge. Loads each instrument's H1 bars ONCE from
catalog_multi, then runs a configurable grid of (detector x exit-mode x regime x
donchian/sl/tp) configs across a set of named time windows, computing
scale-invariant stats (win%, payoff, profit factor, expectancy, drawdown,
losing streak). Writes results to JSON and prints a ranked summary.

All results are in R (profit divided by the risk at the first stop) after spread and
overnight costs; see backtest_engine.py. Trying many configs always turns up good
looking ones by luck, so judge a config by its result over all years.

Run (examples):
    .venv\\Scripts\\python run_edge_hunt.py --windows years --detectors S4 --exit pure
    .venv\\Scripts\\python run_edge_hunt.py --windows bear,bull --detectors S1,S4 \
        --exit pure --regime none,below,slope50 --out out_stageB.json
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd

import backtest_engine
from adapters.mt5.instrument import SYMBOL_SPECS
from strategy.multi_short import MultiShortConfig, MultiShortEMA

ALL_SYMS = list(SYMBOL_SPECS)  # GOLD, #USNDAQ100, #USSPX500, WTI, BITCOIN, #Japan225

# Curated risk-off ("bear") and risk-on ("bull/holdout") windows. These are
# well-known regime phases; selection bias is acknowledged -- the "years" preset
# below is the unbiased view (every calendar year, no cherry-picking).
# MT5 has no real H1 bars before September 2015, so 2008 and 2011 cannot be tested.
BEAR_WINDOWS = {
    "CHINA_2015":  ("2015-10-01", "2016-02-11"),
    "Q4_2018":     ("2018-10-01", "2018-12-26"),
    "COVID_2020":  ("2020-02-19", "2020-04-01"),
    "BEAR_2022":   ("2022-01-01", "2023-01-01"),
}
BULL_WINDOWS = {
    "BULL_2017":   ("2017-01-01", "2018-01-01"),
    "BULL_2019":   ("2019-01-01", "2020-01-01"),
    "BULL_2021":   ("2021-01-01", "2022-01-01"),
    "BULL_2023":   ("2023-01-01", "2024-01-01"),
    "BULL_2024":   ("2024-01-01", "2025-01-01"),
}

EXIT_MODES = {
    "pure":     dict(breakeven_r=1e9, trail_sl=False, exit_on_regime_flip=False),
    "flip":     dict(breakeven_r=1e9, trail_sl=False, exit_on_regime_flip=True),
    "baseline": dict(breakeven_r=1.0, trail_sl=True,  exit_on_regime_flip=True),
}


def _parse_regime(tok: str) -> tuple[int, bool]:
    """'none'->(0,F) 'below'->(0,T) 'slope50'->(50,F) 'belowslope50'->(50,T)."""
    below = tok.startswith("below")
    rest = tok[len("below"):] if below else tok
    slope = 0
    if rest.startswith("slope"):
        slope = int(rest[len("slope"):])
    elif rest in ("none", ""):
        slope = 0
    return slope, below


_data: dict[str, pd.DataFrame] = {}  # per worker process


def _load_data(syms: list[str], catalog: Path) -> None:
    _data.update(backtest_engine.load(syms, "H1", catalog))


def run_one(sym: str, window: tuple[str, str], detector: str, exit_kwargs: dict,
            slope: int, below: bool, donchian: int, sl: float, tp: float) -> dict:
    config = MultiShortConfig(
        instruments=(f"{sym}.FXPRO",), oms_type="HEDGING",
        fast_ema_period=20, slow_ema_period=50, atr_period=14, warmup_bars=200,
        sl_atr_mult=sl, tp_atr_mult=tp, detectors=(detector,), pullback_atr=0.25,
        donchian_period=donchian, regime_slope_bars=slope, regime_require_below_slow=below,
        **exit_kwargs,
    )
    return backtest_engine.summary(
        backtest_engine.run(MultiShortEMA, config, _data, "H1", *window).trades
    )


def build_windows(presets: list[str]) -> dict:
    w: dict[str, tuple[str, str]] = {}
    for p in presets:
        if p == "bear":
            w.update(BEAR_WINDOWS)
        elif p == "bull":
            w.update(BULL_WINDOWS)
        elif p == "full":
            w["FULL"] = ("2015-01-01", "2027-01-01")
        elif p == "years":
            for y in range(2016, 2027):
                w[f"Y{y}"] = (f"{y}-01-01", f"{y + 1}-01-01")
    return w


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--windows", default="years")
    ap.add_argument("--instruments", default=",".join(ALL_SYMS))
    ap.add_argument("--detectors", default="S4")
    ap.add_argument("--exit", default="pure")
    ap.add_argument("--regime", default="none")
    ap.add_argument("--donchian", default="20")
    ap.add_argument("--sl", default="1.5")
    ap.add_argument("--tp", default="3.0")
    ap.add_argument("--min-trades", type=int, default=10,
                    help="hide cells with fewer trades from the ranked view")
    ap.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 1))
    ap.add_argument("--catalog", type=Path, default=backtest_engine.CATALOG_PATH)
    ap.add_argument("--out", default="edge_hunt_out.json")
    args = ap.parse_args()

    windows = build_windows(args.windows.split(","))
    syms = [s for s in args.instruments.split(",") if s in SYMBOL_SPECS]
    detectors = args.detectors.split(",")
    exits = args.exit.split(",")
    regimes = args.regime.split(",")
    donchians = [int(x) for x in args.donchian.split(",")]
    sls = [float(x) for x in args.sl.split(",")]
    tps = [float(x) for x in args.tp.split(",")]

    grid = list(itertools.product(detectors, exits, regimes, donchians, sls, tps))
    print(f"instruments={syms}\nwindows={list(windows)}\n{len(grid)} configs per instrument and window\n")

    cells = list(itertools.product(syms, windows.items(), grid))
    with ProcessPoolExecutor(args.workers, initializer=_load_data, initargs=(syms, args.catalog)) as pool:
        jobs = [
            pool.submit(run_one, sym, window, det, EXIT_MODES[ex], *_parse_regime(reg), dc, sl, tp)
            for sym, (_, window), (det, ex, reg, dc, sl, tp) in cells
        ]
        results = [
            dict(sym=sym, window=name, det=det, exit=ex, regime=reg, donchian=dc, sl=sl, tp=tp,
                 **job.result())
            for (sym, (name, _), (det, ex, reg, dc, sl, tp)), job in zip(cells, jobs)
        ]
    Path(args.out).write_text(json.dumps(results, indent=2))

    df = pd.DataFrame(results)
    df = df[df["trades"] >= args.min_trades]
    if df.empty:
        print("No config made enough trades")
        return
    print(df.sort_values("avg_R", ascending=False).head(60).to_string(index=False))

    config_cols = ["sym", "det", "exit", "regime", "donchian", "sl", "tp"]
    df["total_R"] = df["avg_R"] * df["trades"]
    per_config = df.groupby(config_cols).agg(
        windows=("window", "size"),
        positive=("avg_R", lambda s: f"{(s > 0).mean():.0%}"),
        trades=("trades", "sum"),
        total_R=("total_R", "sum"),
    )
    per_config["avg_R"] = (per_config.pop("total_R") / per_config["trades"]).round(3)
    print("\nOver all windows, per config:")
    print(per_config.sort_values("avg_R", ascending=False).head(40).reset_index().to_string(index=False))
    print(f"\nwrote {len(results)} rows -> {args.out}")


if __name__ == "__main__":
    main()
