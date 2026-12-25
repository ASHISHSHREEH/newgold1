"""
Pull price history for all 6 live instruments from MT5 into data_<timeframe>/<symbol>.csv.

The files hold exactly what MT5 returned: broker time, faults included.
build_catalog_multi.py cleans them; this script only reports what it will find.
Read-only on MT5 (copy_rates), safe to run while the live bot is running.

Run:
    .venv\\Scripts\\python pull_history.py                  # H1
    .venv\\Scripts\\python pull_history.py --timeframe M15  # the bars the live bot uses
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import MetaTrader5 as mt5
import pandas as pd

from live_settings import SYMBOLS
from price_history import TIMEFRAMES, check, clean

_ROOT = Path(__file__).resolve().parent
_ENV = _ROOT / ".env"
if _ENV.exists():
    for _line in _ENV.read_text(encoding="utf-8").splitlines():
        _line = _line.strip()
        if _line and not _line.startswith("#") and "=" in _line:
            _k, _, _v = _line.partition("=")
            if _v:
                os.environ.setdefault(_k.strip(), _v.strip())

MAX_BARS = 400_000


def _safe(sym: str) -> str:
    return sym.replace("#", "")


def _copy_rates(sym: str, mt5_timeframe: int):
    """Closed bars only (position 0 is still forming), as far back as MT5 has them."""
    count = MAX_BARS
    while count >= 1000:
        # MT5 returns nothing at all when asked for more than the terminal's
        # "Max bars in chart" setting allows, so ask for less until it answers.
        rates = mt5.copy_rates_from_pos(sym, mt5_timeframe, 1, count)
        if rates is not None and len(rates) > 0:
            return rates
        count //= 2
    return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--timeframe", choices=TIMEFRAMES, default="H1")
    timeframe = ap.parse_args().timeframe
    mt5_timeframe = getattr(mt5, f"TIMEFRAME_{timeframe}")
    out_dir = _ROOT / f"data_{timeframe.lower()}"

    kw: dict = {}
    if os.environ.get("MT5_TERMINAL_PATH"):
        kw["path"] = os.environ["MT5_TERMINAL_PATH"]
    if os.environ.get("MT5_LOGIN"):
        kw["login"] = int(os.environ["MT5_LOGIN"])
    if os.environ.get("MT5_PASSWORD"):
        kw["password"] = os.environ["MT5_PASSWORD"]
    if os.environ.get("MT5_SERVER"):
        kw["server"] = os.environ["MT5_SERVER"]
    if not mt5.initialize(**kw):
        raise RuntimeError(f"mt5.initialize() failed: {mt5.last_error()}")

    out_dir.mkdir(exist_ok=True)
    try:
        for sym in SYMBOLS:
            if not mt5.symbol_select(sym, True):
                print(f"{sym:<12} SELECT FAILED: {mt5.last_error()}")
                continue
            rates = _copy_rates(sym, mt5_timeframe)
            if rates is None or len(rates) == 0:
                print(f"{sym:<12} NO DATA: {mt5.last_error()}")
                continue
            df = pd.DataFrame(rates)
            df["time"] = pd.to_datetime(df["time"], unit="s", utc=True)
            df = df.rename(columns={"tick_volume": "volume"})
            df = df[["time", "open", "high", "low", "close", "volume"]]
            out = out_dir / f"{_safe(sym)}_{timeframe.lower()}.csv"
            df.to_csv(out, index=False)
            print(f"{sym:<12} {len(df):>7,} bars  "
                  f"{df['time'].iloc[0]:%Y-%m-%d} .. {df['time'].iloc[-1]:%Y-%m-%d}  -> {out.name}")
            try:
                cleaned, note = clean(df, timeframe)
                check(cleaned, timeframe)
                print(f"{'':<12} after cleaning: {note}")
            except ValueError as exc:
                print(f"{'':<12} NOT USABLE: {exc}")
    finally:
        mt5.shutdown()


if __name__ == "__main__":
    main()
