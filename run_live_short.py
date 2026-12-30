"""
Live trading node - SHORT S4 on the markets of live_settings.SYMBOLS via FxPro MT5.

S4 (Donchian lower-band breakdown) on H1 bars, with a pure 1:2 bracket exit (no
breakeven, no trail, no regime-flip exit). It loses in the clean backtest on every
market (docs/short_findings.md, section 9): run it on demo only, to collect trades.

Position sizing: at startup this reads the account equity and each market's yen per
price move from MT5, then sizes each trade to lose SHORT_RISK_PCT of the equity at its
1.5*ATR stop. A trade is SKIPPED, with a line in the log, if the smallest lot would lose
more, and a market that MT5 gives no data for is not traded this session.

SEPARATE from run_live.py (the live long-only system), and made to run alongside it on
the same demo account and terminal (watchdog.py --short starts both):
  - distinct trader_id ("SHORT-001") so internal state / client order ids don't
    collide with the long node ("TRADER-001");
  - HEDGING OMS, so a short coexists with any long on the same symbol;
  - its own magic number (20002), so neither bot touches the other's trades;
  - a short left open by a crash is picked up again at the next start, so it still
    counts as the one open sell of its market;
  - NO MonitorActor attached, so it does NOT write to data/trading_mt5.db or
    data/live_state.json. The dashboard reads its trades from MT5 instead.

Prerequisites: MT5 terminal open + logged into FxPro demo, Algo Trading enabled,
.venv active.

Run:
    .venv\\Scripts\\python run_live_short.py
    .venv\\Scripts\\python run_live_short.py --probe   # show sizing probe, do not trade

Stop with Ctrl+C - the strategy closes its open positions on shutdown.
"""

from __future__ import annotations

import os
import signal
import sys
import threading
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
import single_instance
from live_settings import SHORT_PARAMS, SHORT_RISK_PCT, SYMBOLS
from strategy.risk_sizing import probe_symbol_sizing

# -- Credentials (same .env as run_live.py) ------------------------------------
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

STARTUP_DEADLINE_SECS = 120.0

# -- Client configs --------------------------------------------------------------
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
EXEC_CONFIG = MT5ExecClientConfig(poll_interval_secs=1.0, magic=20002, **_MT5_COMMON)

def _mt5_kwargs() -> dict:
    kw: dict = {}
    if _MT5_TERMINAL:
        kw["path"] = _MT5_TERMINAL
    if _MT5_LOGIN is not None:
        kw["login"] = _MT5_LOGIN
    if _MT5_PASSWORD:
        kw["password"] = _MT5_PASSWORD
    if _MT5_SERVER:
        kw["server"] = _MT5_SERVER
    return kw


def resolve_sizing() -> dict:
    """
    Read the equity and each market's lot limits and yen per price move from MT5, and
    return the strategy's sizing settings. Exits if MT5 cannot be read: without sizes the
    risk of a trade is unknown (the watchdog starts the bot again).

    Opens and closes its own short-lived MT5 connection; runs BEFORE the node's
    exec worker connects, so there is no cross-thread mt5 use. Does not affect the
    separate long-bot process (mt5.shutdown only closes this process's handle).
    """
    if not mt5.initialize(**_mt5_kwargs()):
        raise SystemExit(f"Cannot connect to MT5: {mt5.last_error()}")
    try:
        acct = mt5.account_info()
        if acct is None:
            raise SystemExit(f"Cannot read the account from MT5: {mt5.last_error()}")
        risk_jpy = float(acct.equity) * SHORT_RISK_PCT
        print(f"[sizing] equity={acct.equity:.0f} {acct.currency}  "
              f"risk/trade={risk_jpy:.0f} JPY ({SHORT_RISK_PCT:.1%})")
        specs = {}
        for sym in SYMBOLS:
            spec = probe_symbol_sizing(sym)
            if spec is None:
                print(f"[sizing] no data for {sym}: it will not be sold this session")
                continue
            specs[f"{sym}.FXPRO"] = spec
            # The widest stop that the smallest lot can afford.
            stop = risk_jpy / (spec.volume_min * spec.jpy_per_price_per_lot)
            print(f"[sizing] {sym}: sells if the stop is at most {stop:.2f} away "
                  f"(smallest lot {spec.volume_min})")
        return dict(
            use_risk_sizing=True,
            risk_jpy_per_trade=risk_jpy,
            jpy_per_price_per_lot={k: v.jpy_per_price_per_lot for k, v in specs.items()},
            volume_min={k: v.volume_min for k, v in specs.items()},
            volume_step={k: v.volume_step for k, v in specs.items()},
            volume_max={k: v.volume_max for k, v in specs.items()},
        )
    finally:
        mt5.shutdown()


def build_node_config(sizing_kwargs: dict) -> TradingNodeConfig:
    params = dict(SHORT_PARAMS)
    params.update(sizing_kwargs)
    return TradingNodeConfig(
        trader_id="SHORT-001",   # distinct from the long node's TRADER-001
        logging=LoggingConfig(log_level="INFO"),
        data_engine=LiveDataEngineConfig(time_bars_timestamp_on_close=True),
        exec_engine=LiveExecEngineConfig(
            reconciliation=True,  # pick up shorts that are already open in MT5
            inflight_check_interval_ms=0,
        ),
        data_clients={"MT5": DATA_CONFIG},
        exec_clients={"MT5": EXEC_CONFIG},
        strategies=[
            ImportableStrategyConfig(
                strategy_path="strategy.multi_short:MultiShortEMA",
                config_path="strategy.multi_short:MultiShortConfig",
                config=params,
            )
        ],
        timeout_connection=30.0,
        timeout_reconciliation=10.0,
        timeout_portfolio=10.0,
        timeout_disconnection=10.0,
    )


def _install_shutdown_handlers() -> None:
    """Route stop signals to KeyboardInterrupt so node.run()'s graceful shutdown
    (which closes open positions) runs. Mirrors run_live.py; Nautilus skips
    asyncio signal setup on Windows."""
    def _request_shutdown(_signum, _frame):
        raise KeyboardInterrupt

    for _name in ("SIGINT", "SIGBREAK", "SIGTERM"):
        _sig = getattr(signal, _name, None)
        if _sig is not None:
            try:
                signal.signal(_sig, _request_shutdown)
            except (ValueError, OSError):
                pass


def _exit_if_not_trading(node: TradingNode) -> None:
    """Exit if startup failed, so the watchdog starts the bot again. Mirrors run_live.py."""
    if not node.trader.is_running:
        print("ERROR: the node did not start trading in time. Exiting.", flush=True)
        os._exit(1)


def main() -> None:
    probe_only = "--probe" in sys.argv

    sizing = resolve_sizing()
    if probe_only:
        return

    single_instance.claim(EXEC_CONFIG.magic)
    _install_shutdown_handlers()

    node = TradingNode(config=build_node_config(sizing))
    node.add_data_client_factory("MT5", MT5DataClientFactory)
    node.add_exec_client_factory("MT5", MT5ExecClientFactory)

    for instrument in build_all_instruments():
        node.cache.add_instrument(instrument)

    node.build()

    # NOTE: intentionally NO MonitorActor here (keeps the long system's
    # dashboard DB/state untouched). This node runs headless via logs.

    startup_check = threading.Timer(STARTUP_DEADLINE_SECS, _exit_if_not_trading, (node,))
    startup_check.daemon = True
    startup_check.start()

    try:
        node.run()
    except KeyboardInterrupt:
        print("\nStopping short trading node...")
    finally:
        startup_check.cancel()
        node.stop()
        node.dispose()


if __name__ == "__main__":
    main()
