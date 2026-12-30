"""
Run a live strategy on cleaned history, with the conditions it meets at the broker.

  - Stops and targets are real orders, as in MT5: they fill inside the bar at their
    price, or at the open after a gap. When one bar reaches both, the nearer one to the
    open is taken first.
  - Buys pay the spread: every bar is played with a bid and an ask price.
  - Overnight financing is charged for each calendar day held.
  - Lots, position limits and the daily loss limit use an account in yen that grows and
    shrinks with the trades.

SPREADS and FINANCING are ESTIMATES. Compare them with MT5 (right click a symbol,
Specification) before trusting a small edge: costs decide whether such an edge exists.

Not simulated: slippage beyond gaps, a spread that widens at night or on news, margin
limits, refused orders, and the USDJPY rate of the time (today's rate is used).
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

import pandas as pd
from nautilus_trader.backtest.engine import BacktestEngine, BacktestEngineConfig
from nautilus_trader.common.config import LoggingConfig
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.data import BarType
from nautilus_trader.model.enums import AccountType, OmsType, OrderSide
from nautilus_trader.model.identifiers import InstrumentId, Venue
from nautilus_trader.model.objects import Money
from nautilus_trader.persistence.catalog import ParquetDataCatalog
from nautilus_trader.persistence.wranglers import BarDataWrangler
from nautilus_trader.risk.config import RiskEngineConfig

from adapters.broker_time import utc_to_broker
from adapters.live_state import ACCOUNT_KEY, write_state
from adapters.mt5.instrument import build_all_instruments
from price_history import TIMEFRAMES, check
from strategy.ema_cross import EMACross
from strategy.multi_short import MultiShortEMA

CATALOG_PATH = Path(__file__).parent / "catalog_multi"

# Bid/ask spread as a share of the price.
SPREADS = {
    "GOLD": 1.0e-4, "#USNDAQ100": 0.8e-4, "#USSPX500": 1.5e-4,
    "WTI": 6.0e-4, "BITCOIN": 5.0e-4, "#Japan225": 1.4e-4,
}
# Cost of holding for a year as a share of the price: (long, short).
FINANCING = {
    "GOLD": (0.06, 0.0), "#USNDAQ100": (0.065, 0.0), "#USSPX500": (0.065, 0.0),
    "WTI": (0.06, 0.0), "BITCOIN": (0.20, 0.20), "#Japan225": (0.04, 0.0),
}
# Yen per 1.0 price move per lot, probed on FxPro on 2026-10-19 (USDJPY about 158).
YEN_PER_PRICE_PER_LOT = {
    "GOLD": 15809.0, "#USNDAQ100": 158.0, "#USSPX500": 158.0,
    "WTI": 158091.0, "BITCOIN": 158.0, "#Japan225": 158.0,
}
START_EQUITY = 100_000.0  # yen


def sizing(symbols: Iterable[str]) -> dict[str, dict]:
    """The `sizing` config entry that run_live.py reads from MT5."""
    return {
        f"{sym}.FXPRO": dict(
            symbol=sym, jpy_per_price_per_lot=YEN_PER_PRICE_PER_LOT[sym],
            volume_min=0.01, volume_max=100.0, volume_step=0.01, digits=2,
        )
        for sym in symbols
    }


def load(symbols: Iterable[str], timeframe: str, catalog_path: Path = CATALOG_PATH) -> dict[str, pd.DataFrame]:
    """Checked bars per symbol, indexed by open time in UTC."""
    catalog = ParquetDataCatalog(str(catalog_path))
    data = {}
    for sym in symbols:
        bars = catalog.bars(bar_types=[f"{sym}.FXPRO-{TIMEFRAMES[timeframe][1]}-LAST-EXTERNAL"])
        if not bars:
            raise SystemExit(
                f"No {timeframe} bars for {sym}: run pull_history.py and build_catalog_multi.py "
                f"with --timeframe {timeframe} first"
            )
        df = pd.DataFrame(
            [(b.ts_event, b.open, b.high, b.low, b.close, b.volume) for b in bars],
            columns=["time", "open", "high", "low", "close", "volume"],
        ).astype({c: float for c in ("open", "high", "low", "close", "volume")})
        df["time"] = pd.to_datetime(df["time"], utc=True)
        try:
            check(df, timeframe)
        except ValueError as exc:
            raise SystemExit(f"{sym}: {exc}. Rebuild the catalog with build_catalog_multi.py") from None
        data[sym] = df.set_index("time")
    return data


class _BrokerMixin:
    """
    What MT5 does for the live strategy: hold its stop and target as orders, and keep
    the account. Put this before the strategy class.
    """

    def prepare(self, first_trade: dict[InstrumentId, pd.Timestamp], start_equity: float) -> None:
        self._first_trade = {iid: ts.value for iid, ts in first_trade.items()}
        self._balance = start_equity
        self._day = None
        self._day_start_equity = start_equity
        self._last_price: dict[InstrumentId, float] = {}
        self._levels: dict = {}       # position id → {"SL": order, "TP": order}
        self._level_ids: set = set()  # client order ids of all stops and targets
        self._initial_risk: dict = {}
        self.trades: list[dict] = []
        self.unaffordable = 0         # signals skipped because the smallest lot was too big

    # -- Account --------------------------------------------------------------

    def _open_profit(self) -> float:
        total = 0.0
        for pos in self.cache.positions_open(strategy_id=self.id):
            price = self._last_price.get(pos.instrument_id, pos.avg_px_open)
            total += (
                (price - pos.avg_px_open) * float(pos.signed_qty)
                * YEN_PER_PRICE_PER_LOT[pos.instrument_id.symbol.value]
            )
        return total

    def on_bar(self, bar) -> None:
        self._last_price[bar.bar_type.instrument_id] = float(bar.close)
        equity = self._balance + self._open_profit()
        day = utc_to_broker(bar.ts_event / 1e9) // 86400
        if day != self._day:
            self._day, self._day_start_equity = day, equity
        write_state(self.cache, ACCOUNT_KEY,
                    {"equity": equity, "day_start": self._day_start_equity,
                     "day_pnl": equity - self._day_start_equity})
        super().on_bar(bar)
        for pos in self.cache.positions_open(
            instrument_id=bar.bar_type.instrument_id, strategy_id=self.id
        ):
            self._sync_levels(pos)

    def _warming_up(self, bar) -> bool:
        return bar.ts_event < self._first_trade[bar.bar_type.instrument_id]

    # -- Stop and target orders -----------------------------------------------

    def _sync_levels(self, pos) -> None:
        pid = pos.id
        if pid in self._pending_close or pid not in self._pos_sl:
            return
        instrument = self.cache.instrument(pos.instrument_id)
        side = OrderSide.SELL if pos.is_long else OrderSide.BUY
        orders = self._levels.setdefault(pid, {})
        for kind, level in (("SL", self._pos_sl[pid]), ("TP", self._pos_tp[pid])):
            if abs(level) > 1e17:
                continue  # this level is switched off
            price = instrument.make_price(level)
            order = orders.get(kind)
            if order is None:
                create = self.order_factory.stop_market if kind == "SL" else self.order_factory.limit
                price_arg = {"trigger_price" if kind == "SL" else "price": price}
                order = orders[kind] = create(
                    pos.instrument_id, side, pos.quantity, reduce_only=True, **price_arg
                )
                self._level_ids.add(order.client_order_id)
                self.submit_order(order, position_id=pid)
            elif order.is_open and kind == "SL" and order.trigger_price != price:
                self.modify_order(order, trigger_price=price)

    def _on_order_refused(self, event) -> None:
        if event.client_order_id not in self._level_ids:
            super()._on_order_refused(event)

    # -- Trades ---------------------------------------------------------------

    def on_position_opened(self, event) -> None:
        super().on_position_opened(event)
        pid = event.position_id
        self._initial_risk[pid] = self._pos_risk.get(pid, 0.0)
        self._sync_levels(self.cache.position(pid))

    def on_position_closed(self, event) -> None:
        super().on_position_closed(event)
        pid = event.position_id
        levels = self._levels.pop(pid, {})
        for order in levels.values():
            if order.is_open:
                self.cancel_order(order)
        reason = next(
            (k for k, o in levels.items() if o.client_order_id == event.closing_order_id), "SIGNAL"
        )
        sym = event.instrument_id.symbol.value
        is_long = event.entry == OrderSide.BUY
        move = (event.avg_px_close - event.avg_px_open) * (1 if is_long else -1)
        opened, closed = (utc_to_broker(ts / 1e9) // 86400 for ts in (event.ts_opened, event.ts_closed))
        financing = event.avg_px_open * FINANCING[sym][0 if is_long else 1] / 365 * (closed - opened)
        lots = float(event.peak_qty)
        yen = (move - financing) * lots * YEN_PER_PRICE_PER_LOT[sym]
        self._balance += yen
        risk = self._initial_risk.pop(pid)
        self.trades.append({
            "symbol": sym,
            "opened": pd.Timestamp(event.ts_opened, tz="UTC"),
            "closed": pd.Timestamp(event.ts_closed, tz="UTC"),
            "side": "BUY" if is_long else "SELL",
            "lots": lots,
            "entry": event.avg_px_open,
            "exit": event.avg_px_close,
            "reason": reason,
            "r": (move - financing) / risk if risk > 0 else float("nan"),
            "yen": yen,
            "balance": self._balance,
        })


class _LongBacktest(_BrokerMixin, EMACross):
    def _open_long(self, bar, iid) -> None:
        if not self._warming_up(bar):
            super()._open_long(bar, iid)

    def _quantity_for(self, iid, atr):
        quantity = super()._quantity_for(iid, atr)
        self.unaffordable += quantity is None
        return quantity


class _ShortBacktest(_BrokerMixin, MultiShortEMA):
    def _open_short(self, bar, iid, atr, detector) -> None:
        if not self._warming_up(bar):
            super()._open_short(bar, iid, atr, detector)


_BACKTEST_CLASS = {EMACross: _LongBacktest, MultiShortEMA: _ShortBacktest}


def run(
    strategy: type,
    config,
    data: dict[str, pd.DataFrame],
    timeframe: str,
    start: str | None = None,
    end: str | None = None,
    start_equity: float = START_EQUITY,
):
    """
    Backtest one strategy. Its config is changed only where a backtest needs it.

    Trading starts at `start`; config.warmup_bars bars before it only feed the indicators.
    Returns the strategy, with .trades (list of dicts) and .unaffordable.
    """
    minutes, spec = TIMEFRAMES[timeframe]
    config = type(config)(**{
        **{f: getattr(config, f) for f in config.__struct_fields__},
        "bar_spec": f"{spec}-BID-EXTERNAL",  # MT5 bars are bid prices
        "manage_stop": False,
        "external_order_claims": None,
    })
    engine = BacktestEngine(config=BacktestEngineConfig(
        logging=LoggingConfig(log_level="ERROR"),
        risk_engine=RiskEngineConfig(bypass=True),
        run_analysis=False,
    ))
    engine.add_venue(
        venue=Venue("FXPRO"),
        oms_type=OmsType.HEDGING,
        account_type=AccountType.MARGIN,
        starting_balances=[Money(1_000_000_000, USD)],  # unused: the mixin keeps the account
        base_currency=None,
        reject_stop_orders=False,
        bar_adaptive_high_low_ordering=True,
    )
    instruments = {i.id.symbol.value: i for i in build_all_instruments()}
    delay = pd.Timedelta(minutes=minutes)
    first_trade = {}
    ask_bars, bid_bars = [], []
    for iid in config.instruments:
        sym = InstrumentId.from_str(iid).symbol.value
        df = data[sym]
        begin = int(df.index.searchsorted(pd.Timestamp(start, tz="UTC"))) if start else 0
        begin = max(begin, config.warmup_bars)
        stop = int(df.index.searchsorted(pd.Timestamp(end, tz="UTC"))) if end else len(df)
        if begin >= stop:
            continue
        first_trade[InstrumentId.from_str(iid)] = df.index[begin]
        df = df.iloc[begin - config.warmup_bars:stop].copy()
        df["volume"] = 1e6  # no limit on how much a bar can fill
        engine.add_instrument(instruments[sym])
        ask = df.copy()
        ask[["open", "high", "low", "close"]] *= 1 + SPREADS[sym]
        for prices, kind, bars in ((ask, "ASK", ask_bars), (df, "BID", bid_bars)):
            wrangler = BarDataWrangler(BarType.from_str(f"{iid}-{spec}-{kind}-EXTERNAL"), instruments[sym])
            # A bar is stamped with its open but only known at its close.
            bars += wrangler.process(prices, ts_init_delta=int(delay.value))
    bot = _BACKTEST_CLASS[strategy](config=config)
    bot.prepare(first_trade, start_equity)
    if not bid_bars:
        engine.dispose()
        return bot
    engine.add_data(ask_bars, sort=False)
    engine.add_data(bid_bars, sort=False)
    engine.sort_data()  # stable, so each ask bar stays ahead of its bid bar
    engine.add_strategy(bot)
    engine.run()
    engine.dispose()
    return bot


def summary(trades: list[dict]) -> dict:
    """Trades, win rate, average result per trade in R after costs, and how sure it is."""
    if not trades:
        return {"trades": 0, "win%": 0.0, "avg_R": 0.0, "t": 0.0, "PF": 0.0, "maxDD_R": 0.0}
    r = pd.DataFrame(trades).sort_values("closed")["r"].dropna()
    curve = r.cumsum()
    losses = -r[r < 0].sum()
    spread = r.std()
    return {
        "trades": len(r),
        "win%": round(100 * float((r > 0).mean()), 1),
        "avg_R": round(float(r.mean()), 3),
        "t": round(float(r.mean() / spread * len(r) ** 0.5), 1) if len(r) > 1 and spread > 0 else 0.0,
        "PF": round(float(r[r > 0].sum() / losses), 2) if losses > 0 else float("inf"),
        "maxDD_R": round(float((curve.cummax().clip(lower=0) - curve).max()), 1),
    }
