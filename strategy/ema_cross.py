"""
EMA crossover strategy — multiple instruments, position limits per instrument and globally.

Entry:  fast EMA crosses above slow EMA (golden cross) → market BUY.
Exit:   fast EMA crosses below slow EMA (death cross)  → close all longs for that instrument.

SL/TP (decided bar by bar, and mirrored to the broker when trading live):
  - Initial SL = entry - sl_atr_mult * ATR
  - Initial TP = entry + tp_atr_mult * ATR  (default 4.0 → 2:1 ratio with sl=2.0)
  - Once profit >= breakeven_r * initial_risk → SL moves to entry (breakeven, no loss possible)
  - After breakeven, SL trails at (close - initial_risk) whenever that is higher than current SL
  - The broker holds the same levels, so they work between bars and if the bot stops
  - Levels changed by hand or on the dashboard are taken over, not overwritten

Limits
------
max_per_instrument : max open positions per symbol (default 2)
max_total          : max total open positions across all symbols (default 10)
risk_pct           : lots are sized so the stop loses this share of equity (0 = fixed lots)
groups             : instruments that move together share max_per_group
daily_loss_pct     : no new trades once the day's loss, open trades included, reaches this
"""

from __future__ import annotations

from datetime import timedelta

from nautilus_trader.indicators.averages import ExponentialMovingAverage
from nautilus_trader.indicators.volatility import AverageTrueRange
from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.events import PositionClosed, PositionOpened
from nautilus_trader.model.identifiers import InstrumentId, PositionId
from nautilus_trader.model.objects import Quantity
from nautilus_trader.model.position import Position
from nautilus_trader.trading.config import StrategyConfig
from nautilus_trader.trading.strategy import Strategy

from adapters.live_state import ACCOUNT_KEY, MODIFY_SLTP_ENDPOINT, position_key, read_state
from strategy.order_safety import OrderSafetyMixin
from strategy.risk_sizing import SymbolSizing, lot_for_risk

try:
    import monitor_shared as _mon
    _MONITOR = True
except ImportError:
    _MONITOR = False


class EMACrossConfig(StrategyConfig, frozen=True):
    # Instrument IDs as strings, e.g. ["GOLD.FXPRO", "NAS100.FXPRO"]
    instruments: tuple[str, ...] = ("GOLD.FXPRO",)
    # Bar spec shared across all instruments: "1-HOUR-LAST-EXTERNAL"
    bar_spec: str = "1-HOUR-LAST-EXTERNAL"
    fast_ema_period: int = 20
    slow_ema_period: int = 50
    atr_period: int = 14
    # Lot size per instrument, e.g. {"GOLD.FXPRO": "0.01"}
    trade_sizes: dict[str, str] = {}
    warmup_bars: int = 200
    max_per_instrument: int = 2
    max_total: int = 10
    enter_on_trend: bool = False
    # ATR multiples for SL and TP (0.0 = disabled)
    sl_atr_mult: float = 2.0
    tp_atr_mult: float = 4.0   # 2:1 risk-reward with sl=2.0
    # Move SL to entry (breakeven) once profit reaches this multiple of initial risk
    breakeven_r: float = 1.0
    # After breakeven, trail SL at (close - initial_risk) whenever that is higher
    trail_sl: bool = True
    # A refused close is retried after this many seconds; the wait doubles on each
    # further refusal, up to close_retry_max_secs.
    close_retry_secs: float = 5.0
    close_retry_max_secs: float = 300.0
    # False leaves trades open on shutdown, to be adopted at the next start.
    close_on_stop: bool = True
    # Risk-based lots (live only): needs a sizing entry per instrument, with the
    # keyword arguments of risk_sizing.SymbolSizing. 0.0 = use trade_sizes.
    risk_pct: float = 0.0
    sizing: dict[str, dict] = {}
    # Instrument → group name; each group shares max_per_group open positions.
    groups: dict[str, str] = {}
    max_per_group: int = 2
    # Stop opening trades for the day at this loss, as a share of equity. 0.0 = off.
    daily_loss_pct: float = 0.0


class EMACross(OrderSafetyMixin, Strategy):
    def __init__(self, config: EMACrossConfig | None = None) -> None:
        super().__init__(config or EMACrossConfig())

        self._instrument_ids: list[InstrumentId] = [
            InstrumentId.from_str(s) for s in self.config.instruments
        ]

        # Per-instrument indicator state
        self._fast_emas: dict[InstrumentId, ExponentialMovingAverage] = {}
        self._slow_emas: dict[InstrumentId, ExponentialMovingAverage] = {}
        self._atrs: dict[InstrumentId, AverageTrueRange] = {}
        self._fast_prev: dict[InstrumentId, float] = {}
        self._slow_prev: dict[InstrumentId, float] = {}
        self._warmup_done: dict[InstrumentId, bool] = {}
        self._trade_sizes: dict[InstrumentId, Quantity] = {}

        # Per-position trailing-stop state
        self._pos_entry: dict[PositionId, float] = {}
        self._pos_sl: dict[PositionId, float] = {}
        self._pos_tp: dict[PositionId, float] = {}
        self._pos_risk: dict[PositionId, float] = {}  # initial SL distance in price
        # Max favorable / adverse excursion in price points over the trade's life
        # (captured for future ML training, written to the trades DB on close).
        self._pos_mfe: dict[PositionId, float] = {}
        self._pos_mae: dict[PositionId, float] = {}
        self._init_order_safety()
        # Broker-side (sl, tp): last levels seen before, and requested by, our last change.
        self._broker_levels: dict[PositionId, tuple] = {}
        self._requested_levels: dict[PositionId, tuple] = {}
        self._sizing = {
            InstrumentId.from_str(k): SymbolSizing(**v) for k, v in self.config.sizing.items()
        }

        for iid in self._instrument_ids:
            self._fast_emas[iid] = ExponentialMovingAverage(self.config.fast_ema_period)
            self._slow_emas[iid] = ExponentialMovingAverage(self.config.slow_ema_period)
            self._atrs[iid] = AverageTrueRange(self.config.atr_period)
            self._fast_prev[iid] = 0.0
            self._slow_prev[iid] = 0.0
            self._warmup_done[iid] = False
            size_str = self.config.trade_sizes.get(str(iid), "0.01")
            self._trade_sizes[iid] = Quantity.from_str(size_str)

    # -------------------------------------------------------------------------
    # Lifecycle
    # -------------------------------------------------------------------------

    def on_start(self) -> None:
        for iid in self._instrument_ids:
            bar_type = BarType.from_str(f"{iid}-{self.config.bar_spec}")

            self.register_indicator_for_bars(bar_type, self._fast_emas[iid])
            self.register_indicator_for_bars(bar_type, self._slow_emas[iid])
            self.register_indicator_for_bars(bar_type, self._atrs[iid])
            self.subscribe_bars(bar_type)

            hours_back = int(self.config.warmup_bars * 1.5)
            warmup_start = self.clock.utc_now() - timedelta(hours=hours_back)

            def _make_cb(bound_iid: InstrumentId = iid):
                def _cb(req_id) -> None:
                    self._on_warmup_done(bound_iid)
                return _cb

            self.request_bars(
                bar_type,
                start=warmup_start,
                limit=self.config.warmup_bars,
                callback=_make_cb(),
            )

    def on_market_exit(self) -> None:
        # Only runs with manage_stop=True: Nautilus closes every position itself and
        # re-sends any refused close before it lets the strategy stop.
        for pos in self.cache.positions_open(strategy_id=self.id):
            self._cancel_close_retry(pos.id)
            if pos.id not in self._pending_close:
                self._mark_closing(pos.id, "SHUTDOWN")

    def on_stop(self) -> None:
        if not self.config.close_on_stop:
            return
        if self.config.manage_stop:
            for pos in self.cache.positions_open(strategy_id=self.id):
                self._log.error(
                    f"STILL OPEN AT SHUTDOWN {pos.id} ({pos.instrument_id}) -- "
                    f"close it in MT5 or restart the bot to manage it"
                )
            return
        for iid in self._instrument_ids:
            self._close_all(iid, "SHUTDOWN")
            self.cancel_all_orders(iid)

    # -------------------------------------------------------------------------
    # Position events — set up and tear down trailing-stop state
    # -------------------------------------------------------------------------

    def on_position_opened(self, event: PositionOpened) -> None:
        iid = event.instrument_id
        if iid not in self._atrs:
            return
        atr = self._atrs[iid].value
        if atr <= 0:
            return

        entry = event.avg_px_open
        risk = self.config.sl_atr_mult * atr if self.config.sl_atr_mult > 0 else 0.0
        pid = event.position_id

        self._pos_entry[pid] = entry
        self._pos_sl[pid] = (entry - risk) if risk > 0 else -1e18
        self._pos_tp[pid] = (entry + self.config.tp_atr_mult * atr) if self.config.tp_atr_mult > 0 else 1e18
        self._pos_risk[pid] = risk
        self._pos_mfe[pid] = 0.0
        self._pos_mae[pid] = 0.0

        # The broker got levels based on the signal bar; move them to the real fill.
        # Its stop can be wider than the order asked, if the broker refused that one.
        state = read_state(self.cache, position_key(pid))
        self._broker_levels[pid] = (
            (state["sl"], state["tp"]) if state
            else self._entry_order_levels(event.opening_order_id)
        )
        self._request_broker_levels(iid, pid)

        if _MONITOR:
            sl_val = self._pos_sl[pid] if self._pos_sl[pid] > -1e17 else None
            tp_val = self._pos_tp[pid] if self._pos_tp[pid] < 1e17 else None
            _mon.update_pos_sltp(str(pid), sl_val, tp_val)
            # Entry-time indicator snapshot — the feature vector for ML training.
            _mon.record_entry_features(str(pid), {
                "fast_ema": self._fast_emas[iid].value,
                "slow_ema": self._slow_emas[iid].value,
                "atr": atr,
            })

        self._log.info(
            f"TRACK {pid}  entry={entry:.2f}"
            f"  sl={self._pos_sl[pid]:.2f}"
            f"  tp={self._pos_tp[pid]:.2f}"
            f"  risk={risk:.2f}"
        )

    def on_position_closed(self, event: PositionClosed) -> None:
        pid = event.position_id
        self._forget_close(pid)
        self._pos_entry.pop(pid, None)
        self._pos_sl.pop(pid, None)
        self._pos_tp.pop(pid, None)
        self._pos_risk.pop(pid, None)
        self._pos_mfe.pop(pid, None)
        self._pos_mae.pop(pid, None)
        self._broker_levels.pop(pid, None)
        self._requested_levels.pop(pid, None)

    # -------------------------------------------------------------------------
    # Positions from before a restart
    # -------------------------------------------------------------------------

    def _adopt_positions(self, iid: InstrumentId) -> None:
        """Rebuild stop management for trades that were already open in MT5."""
        for pos in self.cache.positions_open(instrument_id=iid, strategy_id=self.id):
            pid = pos.id
            if pid in self._pos_sl or pid in self._pending_close:
                continue
            entry = pos.avg_px_open
            state = read_state(self.cache, position_key(pid)) or {}
            sl, tp = state.get("sl"), state.get("tp")
            # The target never moves, so it still tells the original risk.
            if tp and self.config.tp_atr_mult > 0:
                risk = (tp - entry) * self.config.sl_atr_mult / self.config.tp_atr_mult
            elif sl and sl < entry:
                risk = entry - sl
            else:
                risk = self.config.sl_atr_mult * self._atrs[iid].value
            risk = max(risk, 0.0)

            self._pos_entry[pid] = entry
            self._pos_risk[pid] = risk
            self._pos_sl[pid] = sl or (entry - risk if risk > 0 else -1e18)
            self._pos_tp[pid] = tp or 1e18
            # MFE/MAE before the restart are unknown, so they are not tracked.
            self._broker_levels[pid] = (sl, tp)
            self._request_broker_levels(iid, pid)
            self._publish_levels(pid)
            self._log.info(
                f"ADOPTED {pid}  entry={entry:.2f}  sl={self._pos_sl[pid]:.2f}"
                f"  tp={self._pos_tp[pid]:.2f}  risk={risk:.2f}"
            )
            if self._fast_emas[iid].value < self._slow_emas[iid].value:
                self._log.info(f"{pid}: the exit cross happened while the bot was down")
                self._submit_close(pos, "EMA")

    # -------------------------------------------------------------------------
    # Broker-side SL/TP
    # -------------------------------------------------------------------------

    def _entry_order_levels(self, client_order_id) -> tuple:
        order = self.cache.order(client_order_id)
        levels = dict(t.split(":", 1) for t in (order.tags or ()) if ":" in t) if order else {}
        return tuple(float(levels[k]) if k in levels else None for k in ("SL", "TP"))

    def _own_levels(self, iid: InstrumentId, pid: PositionId) -> tuple:
        instrument = self.cache.instrument(iid)
        prec = instrument.price_precision if instrument else 2
        sl, tp = self._pos_sl[pid], self._pos_tp[pid]
        return (
            round(sl, prec) if sl > -1e17 else None,
            round(tp, prec) if tp < 1e17 else None,
        )

    def _request_broker_levels(self, iid: InstrumentId, pid: PositionId) -> None:
        levels = self._own_levels(iid, pid)
        self._requested_levels[pid] = levels
        if levels == self._broker_levels.get(pid):
            return
        if MODIFY_SLTP_ENDPOINT in self.msgbus.endpoints():  # not in backtests
            self.msgbus.send(
                MODIFY_SLTP_ENDPOINT,
                {"ticket": int(pid.value), "sl": levels[0], "tp": levels[1]},
            )

    def _take_over_manual_levels(self, iid: InstrumentId, pid: PositionId) -> None:
        """If someone else changed the levels at the broker, use theirs."""
        state = read_state(self.cache, position_key(pid))
        if state is None:
            return
        broker = (state["sl"], state["tp"])
        if broker not in (self._requested_levels.get(pid), self._broker_levels.get(pid)):
            self._log.info(f"SL/TP of {pid} changed outside the bot: {broker}")
            self._pos_sl[pid] = broker[0] if broker[0] else -1e18
            self._pos_tp[pid] = broker[1] if broker[1] else 1e18
            self._publish_levels(pid)
        # Anything else is our last request, or a refused one that is sent again below.
        self._broker_levels[pid] = broker

    def _publish_levels(self, pid: PositionId) -> None:
        if _MONITOR:
            sl, tp = self._pos_sl[pid], self._pos_tp[pid]
            _mon.update_pos_sltp(
                str(pid), sl if sl > -1e17 else None, tp if tp < 1e17 else None
            )

    # -------------------------------------------------------------------------
    # Warmup callback
    # -------------------------------------------------------------------------

    def _on_warmup_done(self, iid: InstrumentId) -> None:
        fast = self._fast_emas[iid]
        slow = self._slow_emas[iid]
        if fast.initialized and slow.initialized:
            self._fast_prev[iid] = fast.value
            self._slow_prev[iid] = slow.value
        self._warmup_done[iid] = True
        sym = iid.symbol.value
        atr_val = self._atrs[iid].value if self._atrs[iid].initialized else 0.0
        if _MONITOR and fast.initialized and slow.initialized:
            _mon.update_symbol_signal(sym, {
                "fast_ema": fast.value,
                "slow_ema": slow.value,
                "atr": atr_val,
                "trend": "BULL" if fast.value > slow.value else "BEAR",
                "warmup_done": True,
            })
            _mon.push_activity(
                "WARMUP",
                f"Warmup ready ({sym}) · Fast EMA {fast.value:.2f} vs Slow {slow.value:.2f} · ATR {atr_val:.2f}",
                symbol=sym,
            )
        self._log.info(
            f"Warmup done {iid} -- fast={fast.value:.2f}"
            f"  slow={slow.value:.2f}  atr={self._atrs[iid].value:.2f}"
        )
        self._adopt_positions(iid)
        if self.config.enter_on_trend and fast.value > slow.value:
            self._log.info(f"enter_on_trend: fast > slow for {iid}, faking golden cross")
            self._fast_prev[iid] = slow.value - 0.01
            self._slow_prev[iid] = slow.value

    # -------------------------------------------------------------------------
    # Bar handler
    # -------------------------------------------------------------------------

    def on_bar(self, bar: Bar) -> None:
        iid = bar.bar_type.instrument_id

        if not self._warmup_done.get(iid, False):
            return

        fast = self._fast_emas[iid]
        slow = self._slow_emas[iid]
        if not (fast.initialized and slow.initialized):
            return

        # Manage SL/TP and trailing stops for all open positions first
        self._manage_positions(bar, iid)

        fast_val = fast.value
        slow_val = slow.value
        fast_prev = self._fast_prev[iid]
        slow_prev = self._slow_prev[iid]
        sym = iid.symbol.value
        atr_val = self._atrs[iid].value if self._atrs[iid].initialized else 0.0

        if _MONITOR:
            _mon.update_symbol_signal(sym, {
                "fast_ema": fast_val,
                "slow_ema": slow_val,
                "atr": atr_val,
                "trend": "BULL" if fast_val > slow_val else "BEAR",
                "warmup_done": True,
                "last_bar_close": float(bar.close),
            })
            # Per-bar events are intentionally NOT pushed to the activity feed:
            # with 6 instruments on M15 they flood the maxlen ring buffer and evict
            # the TRADE/SIGNAL/TRAIL events the feed exists to show. The live scanner
            # still gets fresh indicators via update_symbol_signal above.

        self._log.info(
            f"BAR {iid} close={bar.close}"
            f"  fast={fast_val:.2f}  slow={slow_val:.2f}"
        )

        if fast_prev <= slow_prev and fast_val > slow_val:
            if self._is_late(bar):
                self._log.info(f"SKIP {iid}: the cross is on an old bar, received late")
            else:
                self._open_long(bar, iid)
        elif fast_prev >= slow_prev and fast_val < slow_val:
            self._close_all(iid)

        self._fast_prev[iid] = fast_val
        self._slow_prev[iid] = slow_val

    # -------------------------------------------------------------------------
    # Helpers
    # -------------------------------------------------------------------------

    def _is_late(self, bar: Bar) -> bool:
        """True for a bar missed during a disconnect and delivered afterwards."""
        interval_ns = bar.bar_type.spec.timedelta.total_seconds() * 1e9
        return self.clock.timestamp_ns() - bar.ts_event > 2 * interval_ns  # ts_event = bar open

    def _mark_closing(self, pid: PositionId, reason: str) -> None:
        self._pending_close.add(pid)
        if _MONITOR:
            _mon.record_close_reason(str(pid), reason)

    def _submit_close(self, pos: Position, reason: str) -> None:
        """Close a position; if the close is refused it is retried until it works."""
        self._mark_closing(pos.id, reason)
        self.close_position(pos)

    # -------------------------------------------------------------------------
    # Trailing-stop / SL-TP manager (called every bar)
    # -------------------------------------------------------------------------

    def _manage_positions(self, bar: Bar, iid: InstrumentId) -> None:
        low = float(bar.low)
        high = float(bar.high)
        close = float(bar.close)

        for pos in list(self.cache.positions_open(instrument_id=iid, strategy_id=self.id)):
            pid = pos.id
            # Skip if already closing (submitted but fill not yet confirmed)
            if pid in self._pending_close:
                continue
            if pid not in self._pos_sl:
                continue

            self._take_over_manual_levels(iid, pid)
            sl = self._pos_sl[pid]
            tp = self._pos_tp[pid]
            entry = self._pos_entry[pid]
            risk = self._pos_risk[pid]

            # ── Track MAE/MFE (long-only: favorable = high-entry, adverse = entry-low) ──
            fav = high - entry
            adv = entry - low
            if pid in self._pos_mfe:  # not for trades adopted after a restart
                self._pos_mfe[pid] = max(fav, self._pos_mfe[pid])
                self._pos_mae[pid] = max(adv, self._pos_mae[pid])
                if _MONITOR:
                    _mon.update_excursion(str(pid), self._pos_mae[pid], self._pos_mfe[pid])

            # ── TP hit ──────────────────────────────────────────────────────
            if high >= tp:
                self._submit_close(pos, "TP")
                self._log.info(f"TP HIT {pid}  tp={tp:.2f}  high={high:.2f}")
                continue

            # ── SL hit ──────────────────────────────────────────────────────
            if low <= sl:
                self._submit_close(pos, "SL")
                self._log.info(f"SL HIT {pid}  sl={sl:.2f}  low={low:.2f}")
                continue

            # ── Move to breakeven once profit >= breakeven_r × risk ─────────
            if risk > 0 and sl < entry:
                profit = close - entry
                if profit >= self.config.breakeven_r * risk:
                    self._pos_sl[pid] = entry
                    if _MONITOR:
                        _mon.update_pos_sltp(str(pid), entry, tp if tp < 1e17 else None)
                        _mon.push_activity(
                            "TRAIL",
                            f"SL moved to Breakeven on {iid.symbol.value} (#{pid}) @ {entry:.2f}",
                            symbol=iid.symbol.value,
                        )
                    self._log.info(
                        f"SL → BREAKEVEN {pid}"
                        f"  entry={entry:.2f}  profit={profit:.2f}"
                    )

            # ── Trail after breakeven ────────────────────────────────────────
            if self.config.trail_sl and risk > 0 and self._pos_sl[pid] >= entry:
                trail = close - risk
                if trail > self._pos_sl[pid]:
                    self._pos_sl[pid] = trail
                    if _MONITOR:
                        _mon.update_pos_sltp(str(pid), trail, tp if tp < 1e17 else None)
                        _mon.push_activity(
                            "TRAIL",
                            f"Trailing SL raised on {iid.symbol.value} (#{pid}) → {trail:.2f}",
                            symbol=iid.symbol.value,
                        )
                    self._log.info(
                        f"SL TRAIL {pid}  sl={trail:.2f}  close={close:.2f}"
                    )

            self._request_broker_levels(iid, pid)

    # -------------------------------------------------------------------------
    # Order helpers
    # -------------------------------------------------------------------------

    def _daily_loss_reached(self) -> bool:
        if self.config.daily_loss_pct <= 0:
            return False
        account = read_state(self.cache, ACCOUNT_KEY)
        if account is None:
            return True  # the limit cannot be checked, so do not add risk
        start_equity = account["equity"] - account["day_pnl"]
        return account["day_pnl"] <= -self.config.daily_loss_pct * start_equity

    def _quantity_for(self, iid: InstrumentId, atr: float) -> Quantity | None:
        """Lots for a new trade, or None to skip it."""
        if self.config.risk_pct <= 0:
            return self._trade_sizes[iid]
        account = read_state(self.cache, ACCOUNT_KEY)
        spec = self._sizing.get(iid)
        if account is None or spec is None:
            self._log.error(f"SKIP {iid}: cannot size the trade (account or symbol data missing)")
            return None
        budget = account["equity"] * self.config.risk_pct
        lots = lot_for_risk(budget, self.config.sl_atr_mult * atr, spec)
        if lots <= 0:
            self._log.info(f"SKIP {iid}: the smallest lot risks more than {budget:.0f}")
            return None
        instrument = self.cache.instrument(iid)
        return Quantity(lots, instrument.size_precision if instrument else 2)

    def _open_long(self, bar: Bar, iid: InstrumentId) -> None:
        per_instrument = self._exposure(iid)
        if per_instrument >= self.config.max_per_instrument:
            self._log.info(
                f"SKIP {iid}: already at max_per_instrument={self.config.max_per_instrument}"
            )
            return

        total = sum(self._exposure(i) for i in self._instrument_ids)
        if total >= self.config.max_total:
            self._log.info(
                f"SKIP {iid}: total positions={total} >= max_total={self.config.max_total}"
            )
            return

        group = self.config.groups.get(str(iid))
        if group is not None:
            in_group = sum(
                self._exposure(i)
                for i in self._instrument_ids
                if self.config.groups.get(str(i)) == group
            )
            if in_group >= self.config.max_per_group:
                self._log.info(f"SKIP {iid}: {in_group} open in group '{group}'")
                return

        if self._daily_loss_reached():
            self._log.warning(f"SKIP {iid}: daily loss limit reached")
            return

        atr = self._atrs[iid].value
        quantity = self._quantity_for(iid, atr)
        if quantity is None:
            return
        close = float(bar.close)
        sl_approx = close - self.config.sl_atr_mult * atr
        tp_approx = close + self.config.tp_atr_mult * atr

        # Use instrument price precision so MT5 doesn't reject the SL/TP values.
        instrument = self.cache.instrument(iid)
        prec = instrument.price_precision if instrument else 2

        tags: list[str] = []
        if self.config.sl_atr_mult > 0:
            tags.append(f"SL:{sl_approx:.{prec}f}")
        if self.config.tp_atr_mult > 0:
            tags.append(f"TP:{tp_approx:.{prec}f}")

        order = self.order_factory.market(
            instrument_id=iid,
            order_side=OrderSide.BUY,
            quantity=quantity,
            tags=tags or None,
        )
        self.submit_order(order)
        if _MONITOR:
            _mon.push_activity(
                "SIGNAL",
                f"Submitted BUY {iid.symbol.value} ({quantity} lots) @ {bar.close} · SL {sl_approx:.{prec}f} · TP {tp_approx:.{prec}f}",
                symbol=iid.symbol.value,
            )
        self._log.info(
            f"LONG  {iid}  bar={bar.close}"
            f"  fast={self._fast_emas[iid].value:.2f}"
            f"  slow={self._slow_emas[iid].value:.2f}"
            f"  atr={atr:.2f}"
            f"  sl={sl_approx:.{prec}f}  tp={tp_approx:.{prec}f}"
            f"  [pos: {per_instrument+1}/{self.config.max_per_instrument}"
            f"  total: {total+1}/{self.config.max_total}]"
        )

    def _close_all(self, iid: InstrumentId, reason: str = "EMA") -> None:
        for pos in self.cache.positions_open(instrument_id=iid, strategy_id=self.id):
            # Skip a close that is in flight, but bring a waiting retry forward.
            if pos.id in self._pending_close and not self._cancel_close_retry(pos.id):
                continue
            self._submit_close(pos, reason)
            self._log.info(
                f"CLOSE {iid}  pos={pos.id}"
                f"  fast={self._fast_emas[iid].value:.2f}"
                f"  slow={self._slow_emas[iid].value:.2f}"
            )
