"""
Order handling shared by the live strategies: refused closes are retried until the
position is really closed, position limits count orders that are still on their way, and
a bot that lost too much today opens nothing new.
"""

from __future__ import annotations

from datetime import timedelta

from nautilus_trader.model.events import OrderCanceled, OrderDenied, OrderRejected
from nautilus_trader.model.identifiers import InstrumentId, PositionId

from adapters.live_state import ACCOUNT_KEY, read_state

try:
    import monitor_shared as _mon
    _MONITOR = True
except ImportError:
    _MONITOR = False


class OrderSafetyMixin:
    """
    Put this before Strategy in the base classes.

    The strategy's config needs close_retry_secs, close_retry_max_secs, daily_loss_pct,
    groups and max_per_group, and the strategy needs _instrument_ids. The strategy
    adds a position to _pending_close when it decides to close it, and calls
    _forget_close when the position is closed.
    """

    def _init_order_safety(self) -> None:
        # Positions the strategy has decided to close, from the first close order
        # until the position is confirmed closed. Prevents double-closes; a refused
        # close stays in here while its retry timer runs.
        self._pending_close: set[PositionId] = set()
        self._close_refusals: dict[PositionId, int] = {}

    def on_order_rejected(self, event: OrderRejected) -> None:
        self._on_order_refused(event)

    def on_order_denied(self, event: OrderDenied) -> None:
        self._on_order_refused(event)

    def on_order_canceled(self, event: OrderCanceled) -> None:
        self._on_order_refused(event)  # the close filled only partly

    def _on_order_refused(self, event: OrderRejected | OrderDenied | OrderCanceled) -> None:
        # Only closing orders are submitted against an existing position ID.
        pid = self.cache.position_id(event.client_order_id)
        if pid is None or pid not in self._pending_close:
            return
        if self.is_exiting():
            return  # the market exit re-sends refused closes itself

        refusals = self._close_refusals.get(pid, 0) + 1
        self._close_refusals[pid] = refusals
        delay = min(
            self.config.close_retry_secs * 2 ** min(refusals - 1, 30),
            self.config.close_retry_max_secs,
        )
        self.clock.set_time_alert(
            name=self._close_retry_name(pid),
            alert_time=self.clock.utc_now() + timedelta(seconds=delay),
            callback=lambda _event: self._retry_close(pid),
            override=True,
        )
        symbol = event.instrument_id.symbol.value
        reason = getattr(event, "reason", "only partly filled")
        msg = f"Close refused for {symbol} (#{pid}): {reason}"
        self.log.error(f"{msg} -- refusal {refusals}, retrying in {delay:.0f}s")
        if _MONITOR:
            _mon.push_activity(
                "TRADE", f"{msg} · retrying in {delay:.0f}s", symbol=symbol, level="ERROR"
            )

    def _retry_close(self, pid: PositionId) -> None:
        if self.is_exiting():
            return
        pos = self.cache.position(pid)
        if pos is None or pos.is_closed:
            return
        self.log.info(f"RETRY CLOSE {pid}")
        self.close_position(pos)

    @staticmethod
    def _close_retry_name(pid: PositionId) -> str:
        return f"CLOSE_RETRY:{pid}"

    def _cancel_close_retry(self, pid: PositionId) -> bool:
        """Cancel a waiting retry; returns whether there was one."""
        name = self._close_retry_name(pid)
        if name not in self.clock.timer_names:
            return False
        self.clock.cancel_timer(name)
        return True

    def _forget_close(self, pid: PositionId) -> None:
        self._pending_close.discard(pid)
        self._close_refusals.pop(pid, None)
        self._cancel_close_retry(pid)

    def _daily_loss_reached(self) -> bool:
        """Whether this bot's own trades lost their share of the account today."""
        if self.config.daily_loss_pct <= 0:
            return False
        account = read_state(self.cache, ACCOUNT_KEY)
        if account is None:
            return True  # the limit cannot be checked, so do not add risk
        return account["day_pnl"] <= -self.config.daily_loss_pct * account["day_start"]

    def _group_full(self, iid: InstrumentId) -> bool:
        """Whether the markets that move together with this one hold their shared limit."""
        group = self.config.groups.get(str(iid))
        if group is None:
            return False
        in_group = sum(
            self._exposure(i)
            for i in self._instrument_ids
            if self.config.groups.get(str(i)) == group
        )
        if in_group < self.config.max_per_group:
            return False
        self.log.info(f"SKIP {iid}: {in_group} open in group '{group}'")
        return True

    def _exposure(self, iid: InstrumentId) -> int:
        """Open positions plus entry orders that have not filled or failed yet.

        orders_open() alone misses orders still on their way to MT5, so two signals
        on the same bar could both pass a limit.
        """
        cache = self.cache
        unfinished = cache.client_order_ids(
            instrument_id=iid, strategy_id=self.id
        ) - cache.client_order_ids_closed(instrument_id=iid, strategy_id=self.id)
        pending = sum(not cache.order(order_id).is_reduce_only for order_id in unfinished)
        return pending + len(cache.positions_open(instrument_id=iid, strategy_id=self.id))
