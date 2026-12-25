"""
Try the live bot on the demo account without waiting hours for a signal.

This is run_live.py with M1 bars and EMA(3,8) on GOLD only, 0.01 lot: it opens and
closes a trade every few minutes. It has its own magic number and its own records in
data/test/, so it does not touch the trades or the history of the live bot.

Run:
    .venv\\Scripts\\python run_live_test.py              # Ctrl+C closes its trades
    .venv\\Scripts\\python run_live_test.py --keep-open  # Ctrl+C leaves them open; start
                                                       # it again to see them picked up
"""

from __future__ import annotations

import sys
from pathlib import Path

import msgspec

import monitor_actor
import run_live
from live_settings import LONG_PARAMS

SYMBOLS = ("GOLD",)
BAR_SPEC = "1-MINUTE-LAST-EXTERNAL"
MAGIC = 20003


def main() -> None:
    keep_open = "--keep-open" in sys.argv
    LONG_PARAMS.update(
        instruments=("GOLD.FXPRO",),
        external_order_claims=["GOLD.FXPRO"],
        bar_spec=BAR_SPEC,
        fast_ema_period=3,
        slow_ema_period=8,
        risk_pct=0.0,  # fixed 0.01 lot from trade_sizes
        manage_stop=not keep_open,
        close_on_stop=not keep_open,
    )
    run_live.SYMBOLS = SYMBOLS
    run_live.BAR_SPEC = BAR_SPEC
    run_live.DATA_CONFIG = msgspec.structs.replace(run_live.DATA_CONFIG, symbols=SYMBOLS)
    run_live.EXEC_CONFIG = msgspec.structs.replace(run_live.EXEC_CONFIG, symbols=SYMBOLS, magic=MAGIC)

    data_dir = Path(__file__).parent / "data" / "test"
    data_dir.mkdir(parents=True, exist_ok=True)
    monitor_actor._DATA_DIR = data_dir
    monitor_actor._BARS_DIR = data_dir / "bars"

    run_live.main()


if __name__ == "__main__":
    main()
