"""
Live trading node — EMA crossover on 6 instruments via FxPro MT5.

Instruments  : GOLD, NAS100, SP500, OIL, BTCUSD, JPN225
Bar timeframe: M15
Position caps: max 2 per instrument, max 10 total

Prerequisites
-------------
1. Run check_symbols.py to verify the exact FxPro symbol names and update
   SYMBOL_SPECS in adapters/mt5/instrument.py if any differ.
2. MetaTrader5 terminal open and logged into FxPro demo, Algo Trading enabled.
3. .venv activated.

Run:
    .venv\\Scripts\\python run_live.py

Markets, risk and strategy settings are in live_settings.py.

Stop with Ctrl+C. While CLOSE_ON_STOP is True, all open positions are closed on
shutdown. Trades left open by a crash are picked up again at the next start.
"""

from __future__ import annotations

import os
import signal
import threading
from dataclasses import asdict
from pathlib import Path

import MetaTrader5 as mt5
from nautilus_trader.common.config import LoggingConfig
from nautilus_trader.live.config import LiveDataEngineConfig, LiveExecEngineConfig, TradingNodeConfig
from nautilus_trader.live.node import TradingNode
from nautilus_trader.trading.config import ImportableStrategyConfig

from adapters.mt5.config import MT5DataClientConfig
from adapters.mt5.exec_config import MT5ExecClientConfig
from adapters.mt5.factories import MT5DataClientFactory, MT5ExecClientFactory
from adapters.mt5.instrument import PRICE_PRECISIONS, SIZE_PRECISIONS, build_all_instruments
from live_settings import BAR_SPEC, LONG_PARAMS, SYMBOLS
import single_instance
from monitor_actor import MonitorActor, MonitorActorConfig
from strategy.risk_sizing import probe_symbol_sizing

# ── Credentials ──────────────────────────────────────────────────────────────
_env_file = Path(__file__).parent / ".env"
if _env_file.exists():
    for _line in _env_file.read_text(encoding="utf-8").splitlines():
        _line = _line.strip()
        if _line and not _line.startswith("#") and "=" in _line:
            _k, _, _v = _line.partition("=")
            if _v:
                os.environ.setdefault(_k.strip(), _v.strip())

_MT5_LOGIN    = int(os.environ["MT5_LOGIN"]) if os.environ.get("MT5_LOGIN") else None
_MT5_PASSWORD = os.environ.get("MT5_PASSWORD") or None
_MT5_SERVER   = os.environ.get("MT5_SERVER") or None
_MT5_TERMINAL = os.environ.get("MT5_TERMINAL_PATH") or None

# This bot's MT5 "magic number": it only manages positions carrying it.
MAGIC = 20001

STARTUP_DEADLINE_SECS = 120.0

# ── Client configs ────────────────────────────────────────────────────────────
_MT5_COMMON = dict(
    terminal_path=_MT5_TERMINAL,
    login=_MT5_LOGIN,
    password=_MT5_PASSWORD,
    server=_MT5_SERVER,
    symbols=SYMBOLS,
    price_precisions=PRICE_PRECISIONS,
    size_precisions=SIZE_PRECISIONS,
)

DATA_CONFIG = MT5DataClientConfig(poll_interval_secs=0.25, **_MT5_COMMON)
EXEC_CONFIG = MT5ExecClientConfig(poll_interval_secs=1.0, magic=MAGIC, **_MT5_COMMON)

def probe_sizing() -> dict[str, dict]:
    """Read lot limits and yen-per-price-move from MT5, before the node connects."""
    kwargs = {"path": _MT5_TERMINAL, "login": _MT5_LOGIN,
              "password": _MT5_PASSWORD, "server": _MT5_SERVER}
    if not mt5.initialize(**{k: v for k, v in kwargs.items() if v is not None}):
        raise SystemExit(f"Cannot connect to MT5: {mt5.last_error()}")
    try:
        sizing = {}
        for sym in SYMBOLS:
            spec = probe_symbol_sizing(sym)
            if spec is None:
                print(f"[sizing] no data for {sym}: it will not be traded this session")
            else:
                sizing[f"{sym}.FXPRO"] = asdict(spec)
        return sizing
    finally:
        mt5.shutdown()


# ── Node ──────────────────────────────────────────────────────────────────────
def build_node_config(sizing: dict[str, dict]) -> TradingNodeConfig:
    return TradingNodeConfig(
        trader_id="TRADER-001",
        logging=LoggingConfig(log_level="INFO"),
        data_engine=LiveDataEngineConfig(time_bars_timestamp_on_close=True),
        exec_engine=LiveExecEngineConfig(
            reconciliation=True,  # pick up trades that are already open in MT5
            # Nautilus would call an order rejected after about 15 s without a reply,
            # although it may still fill. The MT5 client settles that itself.
            inflight_check_interval_ms=0,
        ),
        data_clients={"MT5": DATA_CONFIG},
        exec_clients={"MT5": EXEC_CONFIG},
        strategies=[
            ImportableStrategyConfig(
                strategy_path="strategy.ema_cross:EMACross",
                config_path="strategy.ema_cross:EMACrossConfig",
                config={**LONG_PARAMS, "sizing": sizing},
            )
        ],
        timeout_connection=30.0,
        timeout_reconciliation=10.0,
        timeout_portfolio=10.0,
        timeout_disconnection=10.0,
    )


def _install_shutdown_handlers() -> None:
    """Route stop signals to KeyboardInterrupt so node.run()'s graceful
    shutdown (which closes all open positions) runs.

    On Windows, Nautilus does NOT set up asyncio signal handling (see
    nautilus_trader/system/kernel.py: `if platform.system() != "Windows"`),
    so the node relies on this. The watchdog sends CTRL_BREAK_EVENT (-> SIGBREAK)
    for a requested/graceful restart; SIGINT keeps manual Ctrl+C working.
    """
    def _request_shutdown(_signum, _frame):
        raise KeyboardInterrupt

    for _name in ("SIGINT", "SIGBREAK", "SIGTERM"):
        _sig = getattr(signal, _name, None)
        if _sig is not None:
            try:
                signal.signal(_sig, _request_shutdown)
            except (ValueError, OSError):
                pass  # not supported on this platform / not main thread


def _exit_if_not_trading(node: TradingNode) -> None:
    """Nautilus keeps idling if startup fails (no MT5 connection, unreadable
    positions). Exit instead, so the watchdog starts the bot again."""
    if not node.trader.is_running:
        print("ERROR: the node did not start trading in time. Exiting.", flush=True)
        os._exit(1)


def main() -> None:
    single_instance.claim(EXEC_CONFIG.magic)
    _install_shutdown_handlers()

    node = TradingNode(config=build_node_config(probe_sizing()))
    node.add_data_client_factory("MT5", MT5DataClientFactory)
    node.add_exec_client_factory("MT5", MT5ExecClientFactory)

    for instrument in build_all_instruments():
        node.cache.add_instrument(instrument)

    node.build()

    monitor = MonitorActor(MonitorActorConfig(
        component_id="MonitorActor-001",
        instruments=tuple(f"{sym}.FXPRO" for sym in SYMBOLS),
        bar_spec=BAR_SPEC,
        venue="MT5",
    ))
    node.trader.add_actor(monitor)

    startup_check = threading.Timer(STARTUP_DEADLINE_SECS, _exit_if_not_trading, (node,))
    startup_check.daemon = True
    startup_check.start()

    try:
        node.run()
    except KeyboardInterrupt:
        print("\nStopping trading node...")
    finally:
        startup_check.cancel()
        node.stop()
        node.dispose()


if __name__ == "__main__":
    main()
