"""
Clean the files from pull_history.py and build catalog_multi/, which all backtests use.

Bars are checked and written in UTC. A symbol that fails the check is left out.

Run:
    .venv\\Scripts\\python build_catalog_multi.py                  # H1
    .venv\\Scripts\\python build_catalog_multi.py --timeframe M15
"""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

import pandas as pd

from nautilus_trader.persistence.catalog import ParquetDataCatalog
from nautilus_trader.persistence.wranglers_v2 import BarDataWranglerV2

from adapters.mt5.instrument import (
    SYMBOL_SPECS,
    build_cfd_instrument,
    build_gold_instrument,
)
from price_history import TIMEFRAMES, check, clean

_ROOT = Path(__file__).resolve().parent
CATALOG_PATH = _ROOT / "catalog_multi"


def _safe(sym: str) -> str:
    return sym.replace("#", "")


def _bar_type(sym: str, timeframe: str) -> str:
    return f"{sym}.FXPRO-{TIMEFRAMES[timeframe][1]}-LAST-EXTERNAL"


def build(timeframe: str, data_dir: Path, catalog_path: Path) -> list[str]:
    """Replace this timeframe's bars in the catalog. Returns the symbols that failed."""
    catalog_path.mkdir(parents=True, exist_ok=True)
    catalog = ParquetDataCatalog(str(catalog_path))
    failed = []
    for sym, spec in SYMBOL_SPECS.items():
        bar_type = _bar_type(sym, timeframe)
        # Bars from an earlier build may still hold the faults this one removes.
        shutil.rmtree(catalog_path / "data" / "bar" / bar_type, ignore_errors=True)
        csv = data_dir / f"{_safe(sym)}_{timeframe.lower()}.csv"
        if not csv.exists():
            print(f"{sym:<12} SKIPPED: no {csv.name}, run pull_history.py first")
            failed.append(sym)
            continue
        try:
            df, note = clean(pd.read_csv(csv), timeframe)
            check(df, timeframe)
        except ValueError as exc:
            print(f"{sym:<12} REFUSED: {exc}")
            failed.append(sym)
            continue

        is_gold = spec["kind"] == "currency_pair"
        instrument = build_gold_instrument() if is_gold else build_cfd_instrument(sym)
        wrangler = BarDataWranglerV2(
            bar_type=bar_type,
            price_precision=spec["price_precision"],
            size_precision=spec["size_precision"],
        )
        catalog.write_data([instrument])
        catalog.write_data(wrangler.from_pandas(df.rename(columns={"time": "ts_event"})))
        written = len(catalog.bars(bar_types=[bar_type]))
        if written != len(df):
            raise RuntimeError(f"{sym}: wrote {len(df)} bars but read back {written}")
        print(f"{sym:<12} {note}")
    return failed


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--timeframe", choices=TIMEFRAMES, default="H1")
    timeframe = ap.parse_args().timeframe
    if build(timeframe, _ROOT / f"data_{timeframe.lower()}", CATALOG_PATH):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
