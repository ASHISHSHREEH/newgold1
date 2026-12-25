"""
Exit-logic diagnostic: test exit variants on the diagnostic cells and measure
avg win size vs avg loss size to confirm/refute the "winners cut, losers run"
hypothesis (50% win rate but still losing).

Cells (instrument, detector) are chosen as:
  - #USNDAQ100 S1, #USSPX500 S1  : the "high win% but losing" pathology
  - BITCOIN S4                   : the one robust positive edge (must not break)
  - BITCOIN S1

Variants (exit logic only; entries identical):
  V0 baseline     : breakeven_r=1.0, trail=on,  regime_exit=on   (current)
  V1 bracket+flip : breakeven_r=inf, trail=off, regime_exit=on   (let 1:2 run)
  V2 bracket only : breakeven_r=inf, trail=off, regime_exit=off  (pure 1:2 bracket)
  V3 late-BE      : breakeven_r=2.0, trail=on,  regime_exit=on
  V4 BE no-trail  : breakeven_r=1.0, trail=off, regime_exit=on

Run:
    .venv\\Scripts\\python run_exit_variants.py --start 2022-01-01 --end 2023-01-01
"""

from __future__ import annotations

import argparse
from pathlib import Path

import backtest_engine
from strategy.multi_short import MultiShortConfig, MultiShortEMA

CELLS = [("#USNDAQ100", "S1"), ("#USSPX500", "S1"), ("BITCOIN", "S4"), ("BITCOIN", "S1")]

VARIANTS = {
    "V0 baseline":     dict(breakeven_r=1.0,  trail_sl=True,  exit_on_regime_flip=True),
    "V1 bracket+flip": dict(breakeven_r=1e9,  trail_sl=False, exit_on_regime_flip=True),
    "V2 bracket only": dict(breakeven_r=1e9,  trail_sl=False, exit_on_regime_flip=False),
    "V3 late-BE":      dict(breakeven_r=2.0,  trail_sl=True,  exit_on_regime_flip=True),
    "V4 BE no-trail":  dict(breakeven_r=1.0,  trail_sl=False, exit_on_regime_flip=True),
}


def run(sym: str, detector: str, data, exit_kwargs: dict, start: str, end: str) -> dict:
    config = MultiShortConfig(
        instruments=(f"{sym}.FXPRO",), oms_type="HEDGING",
        fast_ema_period=20, slow_ema_period=50, atr_period=14, warmup_bars=200,
        sl_atr_mult=1.5, tp_atr_mult=3.0, detectors=(detector,),
        pullback_atr=0.25, donchian_period=20, **exit_kwargs,
    )
    trades = backtest_engine.run(MultiShortEMA, config, data, "H1", start, end).trades
    r = [t["r"] for t in trades]
    wins, losses = [x for x in r if x > 0], [x for x in r if x < 0]
    return dict(
        backtest_engine.summary(trades),
        avg_win=sum(wins) / len(wins) if wins else 0.0,
        avg_loss=sum(losses) / len(losses) if losses else 0.0,
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2022-01-01")
    ap.add_argument("--end", default="2023-01-01")
    ap.add_argument("--catalog", type=Path, default=backtest_engine.CATALOG_PATH)
    args = ap.parse_args()

    data = backtest_engine.load(dict(CELLS), "H1", args.catalog)
    print(f"EXIT-LOGIC diagnostic  ({args.start} .. {args.end}), in R after costs")
    for sym, det in CELLS:
        print(f"\n{sym}  detector={det}")
        print(f"  {'variant':<16}{'trades':>7}{'win%':>7}{'avg_win':>9}{'avg_loss':>10}{'avg_R':>8}{'t':>6}")
        for name, kw in VARIANTS.items():
            r = run(sym, det, data, kw, args.start, args.end)
            print(f"  {name:<16}{r['trades']:>7}{r['win%']:>6.1f}%{r['avg_win']:>9.2f}"
                  f"{r['avg_loss']:>10.2f}{r['avg_R']:>8.3f}{r['t']:>6.1f}")


if __name__ == "__main__":
    main()
