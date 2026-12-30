"""
MT5ExecutionClient — LiveExecutionClient backed by MetaTrader5 package.

Threading model
---------------
All mt5.* calls live in a single daemon worker thread.  The event loop
submits work via _req_queue (asyncio.Future is resolved back on the loop).

Order flow (market orders)
--------------------------
1. _submit_order queues ("submit", command, close ticket, future)
2. Worker calls mt5.order_send(), confirms what really filled, and resolves the
   future with an OrderResult. An unclear reply (timeout, lost connection) is
   checked against the account before the order is called rejected.
3. Event loop generates OrderAccepted, one OrderFilled per fill, and OrderCanceled
   for any part that did not fill.
   venue_position_id = PositionId(str(mt5 position ticket))

Position watch
--------------
Once per poll the worker compares the account with what it has reported. A trade
closed by the broker (SL/TP), the dashboard or by hand is reported with its real
closing deal, and a late fill is reported as a new position. Only positions with
this client's magic number are considered.

Closing positions
-----------------
close_position(pos) from the strategy creates a SELL MARKET order.
In HEDGING mode Nautilus sets position.id = the venue_position_id passed to
generate_order_filled, so command.position_id.value is the MT5 ticket directly.
The worker passes it as position= in order_send.
"""

import asyncio
import math
import queue
import threading
import time
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any

import MetaTrader5 as mt5

from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.common.enums import LogColor
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import (
    CancelAllOrders,
    CancelOrder,
    GenerateFillReports,
    GenerateOrderStatusReport,
    GenerateOrderStatusReports,
    GeneratePositionStatusReports,
    ModifyOrder,
    SubmitOrder,
)
from nautilus_trader.execution.reports import (
    FillReport,
    OrderStatusReport,
    PositionStatusReport,
)
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.enums import (
    AccountType,
    LiquiditySide,
    OmsType,
    OrderSide,
    OrderStatus,
    OrderType,
    PositionSide,
    TimeInForce,
)
from nautilus_trader.model.identifiers import (
    AccountId,
    ClientId,
    ClientOrderId,
    InstrumentId,
    PositionId,
    TradeId,
    VenueOrderId,
    Venue,
)
from nautilus_trader.model.objects import AccountBalance, Currency, Money, Price, Quantity

from adapters.live_state import (
    ACCOUNT_KEY,
    EXECUTION_COST_TOPIC,
    MODIFY_SLTP_ENDPOINT,
    POSITION_STATES_TOPIC,
    position_key,
    read_state,
    write_state,
)
from adapters.broker_time import broker_ms_to_utc_ns, utc_to_broker
from adapters.mt5.exec_config import MT5ExecClientConfig

# How long to look for a fill after an unclear reply before calling it rejected.
_CONFIRM_SECS = 10.0

# FxPro refuses a stop that is too close to the price (10016), but reports a minimum
# distance of 0, so it cannot be checked beforehand. A refused entry is sent again with
# the stop this many times as far away, and with fewer lots so the loss stays the same.
_WIDER_STOPS = (1.25, 1.5, 2.0)

# Replies that leave open whether the order was executed.
_UNCLEAR_RETCODES = frozenset({
    10008,  # PLACED: accepted, fill not reported yet
    10011,  # ERROR: request processing error
    10012,  # TIMEOUT
    10028,  # LOCKED: request locked for processing
    10031,  # CONNECTION: no connection with the trade server
})


@dataclass(frozen=True)
class Fill:
    trade_id: int
    price: float
    volume: float


@dataclass(frozen=True)
class OrderResult:
    """What an order really did. No fills means it was rejected."""

    fills: list[Fill] = field(default_factory=list)
    order_ticket: int = 0
    position_ticket: int = 0
    error: str = ""
    quote: tuple[float, float] | None = None  # bid and ask just before the order was sent
    deal_reason: int | None = None            # set if the closing deal was looked up in MT5
    retcode: int | None = None                # MT5's reply to an order that was refused
    levels: tuple = (None, None)              # SL and TP the order was sent with


class MT5ExecutionClient(LiveExecutionClient):
    """Live execution client for MetaTrader5 (FxPro demo/live)."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client_id: ClientId,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: InstrumentProvider,
        config: MT5ExecClientConfig,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=client_id,
            venue=Venue("FXPRO"),
            oms_type=OmsType.HEDGING,
            account_type=AccountType.MARGIN,
            base_currency=None,  # multi-currency (JPY account, USD instruments)
            instrument_provider=instrument_provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=config,
        )
        self._config = config
        self._stop_event = threading.Event()
        self._req_queue: queue.Queue = queue.Queue()
        self._worker: threading.Thread | None = None
        self._ready = threading.Event()
        self._poll_interval = config.poll_interval_secs
        # Worker-thread state for the position watch.
        self._known: dict[int, float] | None = None  # ticket → volume; None before first look
        self._reported_deals: set[int] = set()       # closing deals already turned into fills
        self._bot_levels: dict[int, tuple] = {}      # ticket → SL/TP this bot set last
        self._opened_here: dict[int, bool] = {}      # ticket → opened with this magic number
        self._next_reconnect = 0.0
        self._next_account_check = 0.0

    # -------------------------------------------------------------------------
    # Lifecycle
    # -------------------------------------------------------------------------

    async def _connect(self) -> None:
        self._stop_event.clear()
        self._ready.clear()
        self._worker = threading.Thread(
            target=self._run_worker,
            name="mt5-exec-worker",
            daemon=True,
        )
        self._worker.start()
        await self._loop.run_in_executor(None, self._ready.wait, 10.0)

        # account_id issuer must match the client_id value ("MT5").
        self._set_account_id(AccountId("MT5-001"))

        if not self._ready.is_set() or not self._worker.is_alive():
            # Fail the connection: trading blind is worse than not starting.
            raise RuntimeError(
                "MT5 exec worker failed to start within 10 seconds — "
                "check that the MetaTrader5 terminal is running and Algo Trading is enabled"
            )
        self._msgbus.register(endpoint=MODIFY_SLTP_ENDPOINT, handler=self._on_modify_sltp)
        self._log.info("MT5 execution client connected", LogColor.GREEN)
        # Report initial account state
        fut: asyncio.Future = self._loop.create_future()
        self._req_queue.put_nowait(("account", fut))
        try:
            state = await asyncio.wait_for(fut, timeout=10.0)
        except asyncio.TimeoutError:
            self._log.warning("Initial account query timed out -- using zero-balance placeholder")
            from nautilus_trader.model.currencies import JPY
            self.generate_account_state(
                balances=[AccountBalance(total=Money(0, JPY), locked=Money(0, JPY), free=Money(0, JPY))],
                margins=[],
                reported=False,
                ts_event=self._clock.timestamp_ns(),
            )
            return
        if state:
            balances, ts = state
            self.generate_account_state(
                balances=balances,
                margins=[],
                reported=True,
                ts_event=ts,
            )

    async def _disconnect(self) -> None:
        self._stop_event.set()
        self._req_queue.put_nowait(None)  # wake the worker
        if MODIFY_SLTP_ENDPOINT in self._msgbus.endpoints():
            self._msgbus.deregister(endpoint=MODIFY_SLTP_ENDPOINT, handler=self._on_modify_sltp)
        if self._worker is not None:
            self._worker.join(timeout=10.0)
            self._worker = None

    # -------------------------------------------------------------------------
    # Order commands
    # -------------------------------------------------------------------------

    async def _submit_order(self, command: SubmitOrder) -> None:
        # In HEDGING mode Nautilus sets position.id = venue_position_id from the
        # opening fill, so command.position_id.value is already the MT5 ticket.
        mt5_close_ticket: int | None = None
        if command.position_id is not None:
            try:
                mt5_close_ticket = int(command.position_id.value)
            except (ValueError, TypeError):
                pass

        def reject(reason: str) -> None:
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.order.client_order_id,
                reason=reason,
                ts_event=self._clock.timestamp_ns(),
            )

        if self._worker is None or not self._worker.is_alive():
            reject("MT5 exec worker is not running")
            return

        fut: asyncio.Future = self._loop.create_future()
        self._req_queue.put_nowait(("submit", command, mt5_close_ticket, fut))
        while True:
            try:
                # No reply is not a rejection: the order may still fill. Keep waiting.
                result: OrderResult = await asyncio.wait_for(asyncio.shield(fut), timeout=30.0)
                break
            except asyncio.TimeoutError:
                self._log.error(
                    f"No reply from MT5 yet for {command.order.client_order_id} — still waiting"
                )
            except Exception as exc:
                reject(str(exc))
                return

        if not result.fills:
            reject(result.error)
            return

        venue_order_id = VenueOrderId(str(result.order_ticket))
        self.generate_order_accepted(
            strategy_id=command.strategy_id,
            instrument_id=command.instrument_id,
            client_order_id=command.order.client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

        if mt5_close_ticket is None:
            # The strategy reads this when the fill arrives: the stop may be wider than it asked.
            sl, tp = result.levels
            write_state(self._cache, position_key(result.position_ticket),
                        {"sl": sl, "tp": tp, "profit": 0.0, "set_by_bot": True})

        symbol = command.order.instrument_id.symbol.value
        price_prec = self._config.price_precisions.get(symbol, 2)
        size_prec = self._config.size_precisions.get(symbol, 2)

        for fill in result.fills:
            self.generate_order_filled(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.order.client_order_id,
                venue_order_id=venue_order_id,
                venue_position_id=PositionId(str(result.position_ticket)),
                trade_id=TradeId(str(fill.trade_id)),
                order_side=command.order.side,
                order_type=command.order.order_type,
                last_qty=Quantity(fill.volume, size_prec),
                last_px=Price(fill.price, price_prec),
                quote_currency=USD,
                commission=Money(0, USD),
                liquidity_side=LiquiditySide.TAKER,
                ts_event=self._clock.timestamp_ns(),
            )

        filled = round(sum(fill.volume for fill in result.fills), size_prec)
        if filled < float(command.order.quantity):
            self._log.warning(
                f"{command.order.client_order_id} filled {filled} of {command.order.quantity} lots"
            )
            self.generate_order_canceled(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.order.client_order_id,
                venue_order_id=venue_order_id,
                ts_event=self._clock.timestamp_ns(),
            )

        # Refresh account state after each fill
        self._req_queue.put_nowait(("account_async",))

        # Last, so that a problem here can never hide a fill from the bot.
        self._publish_order_cost(command.order.side, mt5_close_ticket is None, result)

    # -------------------------------------------------------------------------
    # Trading costs (recorded by the monitor)
    # -------------------------------------------------------------------------

    def _publish_order_cost(self, side: OrderSide, is_entry: bool, result: OrderResult) -> None:
        price = sum(f.price * f.volume for f in result.fills) / sum(f.volume for f in result.fills)
        ticket = result.position_ticket
        if result.deal_reason in (None, mt5.DEAL_REASON_EXPERT):
            bid, ask = result.quote
            expected = ask if side == OrderSide.BUY else bid
            self._publish_cost(ticket, is_entry, side, price, expected, ask - bid)
        else:
            self._publish_broker_exit_cost(ticket, side, price, result.deal_reason)

    def _publish_broker_exit_cost(
        self, ticket: int, side: OrderSide, price: float, reason: int
    ) -> None:
        """Compare a fill of the broker's own SL or TP with the level it was set at."""
        name = {mt5.DEAL_REASON_SL: "sl", mt5.DEAL_REASON_TP: "tp"}.get(reason)
        level = (read_state(self._cache, position_key(ticket)) or {}).get(name)
        if level:  # nothing was expected of a close by hand
            self._publish_cost(ticket, False, side, price, level, None)

    def _publish_cost(
        self, ticket: int, is_entry: bool, side: OrderSide,
        price: float, expected: float, spread: float | None,
    ) -> None:
        slippage = price - expected if side == OrderSide.BUY else expected - price
        self._msgbus.publish(EXECUTION_COST_TOPIC, {
            "ticket": str(ticket),
            "leg": "entry" if is_entry else "exit",
            "spread": round(spread, 5) if spread is not None else None,
            "slippage": round(slippage, 5),
        })

    async def _cancel_order(self, command: CancelOrder) -> None:
        # MT5 market orders fill immediately; no open orders to cancel for this strategy
        self._log.warning(
            f"cancel_order called for {command.client_order_id} — "
            "market orders on MT5 fill immediately, nothing to cancel"
        )

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        pass  # no pending orders to cancel

    async def _modify_order(self, command: ModifyOrder) -> None:
        raise NotImplementedError("ModifyOrder not supported for MT5 market orders")

    # -------------------------------------------------------------------------
    # Broker-side SL/TP modification
    # -------------------------------------------------------------------------

    def _on_modify_sltp(self, msg: dict) -> None:
        """Handler for MODIFY_SLTP_ENDPOINT, so strategies can move a broker stop."""
        self.create_task(self.modify_position_sltp(msg["ticket"], msg["sl"], msg["tp"]))

    async def modify_position_sltp(
        self, position_ticket: int, sl: float | None, tp: float | None
    ) -> bool:
        """
        Update the venue-side SL/TP of an existing MT5 position (TRADE_ACTION_SLTP).

        A level passed as None is left as it is. Returns True on success. A 10016
        (INVALID_STOPS) rejection is treated as benign - the requested stop is inside
        the broker's freeze distance - so the caller should keep the previous stop and
        retry later.
        Proven against FxPro demo in tests/test_sltp_modify.py.
        """
        fut: asyncio.Future = self._loop.create_future()
        self._req_queue.put_nowait(("modify_sltp", int(position_ticket), sl, tp, fut))
        try:
            done, retcode, comment = await asyncio.wait_for(fut, timeout=30.0)
        except asyncio.TimeoutError:
            self._log.error(f"modify_position_sltp({position_ticket}) timed out")
            return False
        if done:
            return True
        if retcode == mt5.TRADE_RETCODE_INVALID_STOPS:
            self._log.info(
                f"modify_position_sltp({position_ticket}) rejected 10016 "
                f"INVALID_STOPS (stop too close) - keeping prior stop: {comment}"
            )
        else:
            self._log.warning(
                f"modify_position_sltp({position_ticket}) failed: "
                f"retcode {retcode} - {comment}"
            )
        return False

    # -------------------------------------------------------------------------
    # Reconciliation (called at startup by the exec engine)
    # -------------------------------------------------------------------------

    async def generate_order_status_report(
        self, command: GenerateOrderStatusReport
    ) -> OrderStatusReport | None:
        return None

    async def generate_order_status_reports(
        self, command: GenerateOrderStatusReports
    ) -> list[OrderStatusReport]:
        return []

    async def generate_fill_reports(
        self, command: GenerateFillReports
    ) -> list[FillReport]:
        return []

    async def generate_position_status_reports(
        self, command: GeneratePositionStatusReports
    ) -> list[PositionStatusReport]:
        fut: asyncio.Future = self._loop.create_future()
        self._req_queue.put_nowait(("positions", fut))
        # Raises if MT5 cannot be read; the node must not start as if it were flat.
        positions = await asyncio.wait_for(fut, timeout=30.0)
        reports = [self._position_report(p) for p in positions]
        if command.instrument_id is not None:
            reports = [r for r in reports if r.instrument_id == command.instrument_id]
        return reports

    def _instrument_id(self, symbol: str) -> InstrumentId:
        return InstrumentId.from_str(f"{symbol}.FXPRO")

    def _position_report(self, p: Any) -> PositionStatusReport:
        return PositionStatusReport(
            account_id=self.account_id,
            instrument_id=self._instrument_id(p.symbol),
            position_side=(
                PositionSide.LONG if p.type == mt5.POSITION_TYPE_BUY else PositionSide.SHORT
            ),
            quantity=Quantity(p.volume, self._config.size_precisions.get(p.symbol, 2)),
            report_id=UUID4(),
            ts_last=broker_ms_to_utc_ns(p.time_msc),
            ts_init=self._clock.timestamp_ns(),
            venue_position_id=PositionId(str(p.ticket)),
            avg_px_open=Decimal(str(p.price_open)),
        )

    # -------------------------------------------------------------------------
    # Position watch — event loop side
    # -------------------------------------------------------------------------

    def _publish_position_states(self, states: dict[int, dict]) -> None:
        for ticket, state in states.items():
            write_state(self._cache, position_key(ticket), state)
        self._msgbus.publish(POSITION_STATES_TOPIC, states)

    def _report_late_position(self, p: Any) -> None:
        if self._cache.position(PositionId(str(p.ticket))) is not None:
            return
        self._log.warning(f"Position {p.ticket} ({p.symbol}) filled late — now tracked")
        self._send_position_status_report(self._position_report(p))

    def _report_external_close(self, deal: Any) -> None:
        """Turn a closing deal this client did not send into a fill."""
        position_id = PositionId(str(deal.position_id))
        position = self._cache.position(position_id)
        if position is None or position.is_closed:
            return
        self._log.warning(
            f"Position {position_id} ({deal.symbol}): {deal.volume} lots closed outside "
            f"the bot at {deal.price}"
        )
        side = OrderSide.SELL if position.is_long else OrderSide.BUY
        quantity = Quantity(deal.volume, self._config.size_precisions.get(deal.symbol, 2))
        ts = broker_ms_to_utc_ns(deal.time_msc)
        self._send_order_status_report(
            OrderStatusReport(
                account_id=self.account_id,
                instrument_id=position.instrument_id,
                venue_order_id=VenueOrderId(f"D{deal.ticket}"),
                venue_position_id=position_id,
                order_side=side,
                order_type=OrderType.MARKET,
                time_in_force=TimeInForce.IOC,
                order_status=OrderStatus.FILLED,
                quantity=quantity,
                filled_qty=quantity,
                avg_px=Decimal(str(deal.price)),
                reduce_only=True,
                report_id=UUID4(),
                ts_accepted=ts,
                ts_last=ts,
                ts_init=self._clock.timestamp_ns(),
            )
        )
        self._req_queue.put_nowait(("account_async",))
        self._publish_broker_exit_cost(deal.position_id, side, deal.price, deal.reason)

    # -------------------------------------------------------------------------
    # Worker thread — the ONLY place mt5.* may be called
    # -------------------------------------------------------------------------

    def _init_kwargs(self) -> dict:
        init_kwargs: dict = {}
        if self._config.terminal_path:
            init_kwargs["path"] = self._config.terminal_path
        if self._config.login is not None:
            init_kwargs["login"] = self._config.login
        if self._config.password:
            init_kwargs["password"] = self._config.password
        if self._config.server:
            init_kwargs["server"] = self._config.server
        return init_kwargs

    def _run_worker(self) -> None:
        if not mt5.initialize(**self._init_kwargs()):
            self._log.error(f"mt5.initialize() failed: {mt5.last_error()}")
            return

        self._log.info("MT5 exec worker started")
        self._ready.set()

        next_poll = 0.0
        while not self._stop_event.is_set():
            try:
                # Orders are sent as soon as they are queued; the timeout only paces
                # the position watch.
                item = self._req_queue.get(timeout=max(0.0, next_poll - time.monotonic()))
            except queue.Empty:
                item = None
            try:
                if item is not None:
                    self._handle_request(item)
                if time.monotonic() >= next_poll:
                    next_poll = time.monotonic() + self._poll_interval
                    self._watch_positions()
            except Exception as exc:
                self._log.error(f"MT5 exec worker error (continuing): {exc}")

        mt5.shutdown()
        self._log.info("MT5 exec worker stopped")

    def _handle_request(self, item: tuple) -> None:
        kind = item[0]
        if kind == "account_async":
            # Fire-and-forget account refresh after a fill
            state = self._query_account_state()
            if state:
                self._loop.call_soon_threadsafe(self._deferred_account_state, *state)
            return

        fut = item[-1]
        result, error = None, None
        try:
            if kind == "submit":
                result = self._send_order(item[1], item[2])
            elif kind == "account":
                result = self._query_account_state()
            elif kind == "positions":
                result = self._take_positions()
            elif kind == "modify_sltp":
                result = self._send_sltp(*item[1:4])
        except Exception as exc:
            error = exc
        self._loop.call_soon_threadsafe(_resolve_future, fut, result, error)

    # -- Position watch -------------------------------------------------------

    def _own_positions(self) -> dict[int, Any] | None:
        """This bot's open positions by ticket, or None if MT5 could not be read."""
        positions = mt5.positions_get()
        if positions is None:
            if time.monotonic() >= self._next_reconnect:
                self._next_reconnect = time.monotonic() + 10.0
                self._log.warning(f"MT5 not readable ({mt5.last_error()}) — reconnecting")
                mt5.initialize(**self._init_kwargs())
            return None
        return {
            p.ticket: p
            for p in positions
            if p.magic == self._config.magic and p.symbol in self._config.symbols
        }

    def _new_closing_deals(self, ticket: int) -> list[Any]:
        """Closing deals of a position that have not been reported yet, oldest first."""
        deals = mt5.history_deals_get(position=ticket) or ()
        new = [
            d for d in deals
            if d.entry != mt5.DEAL_ENTRY_IN and d.ticket not in self._reported_deals
        ]
        return sorted(new, key=lambda d: d.time_msc)

    def _take_positions(self) -> list[Any]:
        """Startup: adopt the bot's open positions as the starting point."""
        own = None
        for _ in range(5):
            own = self._own_positions()
            if own is not None:
                break
            time.sleep(1.0)
        if own is None:
            raise RuntimeError(f"Cannot read open positions from MT5: {mt5.last_error()}")
        for ticket in own:
            self._reported_deals.update(d.ticket for d in self._new_closing_deals(ticket))
        self._known = {ticket: p.volume for ticket, p in own.items()}

        others = [p for p in mt5.positions_get() or () if p.ticket not in own]
        if others:
            self._log.warning(
                f"Ignoring {len(others)} open position(s) this bot did not open "
                f"(magic number is not {self._config.magic})"
            )
        self._publish_states(own)
        return list(own.values())

    def _publish_states(self, own: dict[int, Any]) -> None:
        states = {
            ticket: {
                "sl": p.sl or None,
                "tp": p.tp or None,
                "profit": round(p.profit + p.swap, 2),
                "set_by_bot": _levels(p.sl, p.tp) == self._bot_levels.get(ticket),
            }
            for ticket, p in own.items()
        }
        if states:
            self._loop.call_soon_threadsafe(self._publish_position_states, states)

        if time.monotonic() >= self._next_account_check:
            account = self._account_day(own)
            if account is not None:
                self._next_account_check = time.monotonic() + 10.0
                self._loop.call_soon_threadsafe(write_state, self._cache, ACCOUNT_KEY, account)

    def _account_day(self, own: dict[int, Any]) -> dict | None:
        """The account now and at broker midnight, and the result of this bot's trades
        today including open ones. Other bots on the account do not count in it."""
        info = mt5.account_info()
        now = int(utc_to_broker(time.time()))
        deals = mt5.history_deals_get(now // 86400 * 86400, now + 86400)
        if info is None or deals is None:
            return None
        trades = [d for d in deals if d.type in (mt5.DEAL_TYPE_BUY, mt5.DEAL_TYPE_SELL)]
        own_closed = sum(_deal_result(d) for d in trades if self._is_own_trade(d.position_id))
        own_open = sum(p.profit + p.swap for p in own.values())
        return {
            "equity": info.equity,
            "day_start": round(info.balance - sum(_deal_result(d) for d in trades), 2),
            "day_pnl": round(own_closed + own_open, 2),
        }

    def _is_own_trade(self, ticket: int) -> bool:
        """Whether this bot opened the trade; yes while MT5 cannot tell, to stay careful.
        A closing deal does not show it: one from the dashboard has no magic number."""
        if ticket not in self._opened_here:
            deals = mt5.history_deals_get(position=ticket)
            opening = [d for d in deals or () if d.entry == mt5.DEAL_ENTRY_IN]
            if not opening:
                return True
            self._opened_here[ticket] = opening[0].magic == self._config.magic
        return self._opened_here[ticket]

    def _watch_positions(self) -> None:
        own = self._own_positions()
        if own is None:
            return
        if self._known is None:
            # Nothing adopted yet: _take_positions runs during startup reconciliation.
            # Without reconciliation, positions from before the start stay unmanaged.
            self._take_positions()
            return

        for ticket, volume in list(self._known.items()):
            now = own[ticket].volume if ticket in own else 0.0
            if now >= volume - 1e-9:
                continue
            # Trust only real closing deals: right after a reconnect MT5 can return
            # an empty list, and history can lag. Look again on the next poll.
            for deal in self._new_closing_deals(ticket):
                self._reported_deals.add(deal.ticket)
                volume -= deal.volume
                self._loop.call_soon_threadsafe(self._report_external_close, deal)
            self._set_known(ticket, volume)

        for ticket, p in own.items():
            if ticket not in self._known:
                self._known[ticket] = p.volume
                self._loop.call_soon_threadsafe(self._report_late_position, p)

        self._publish_states(own)

    def _set_known(self, ticket: int, volume: float) -> None:
        if volume > 1e-9:
            self._known[ticket] = volume
        else:
            self._known.pop(ticket, None)

    # -- Orders ---------------------------------------------------------------

    def _send_order(self, command: SubmitOrder, close_ticket: int | None) -> OrderResult:
        order = command.order
        symbol = order.instrument_id.symbol.value
        is_buy = order.side == OrderSide.BUY

        if self._known is None:
            self._take_positions()

        tick = mt5.symbol_info_tick(symbol)
        if tick is None:
            return OrderResult(error=f"no price for {symbol}: {mt5.last_error()}")

        request: dict[str, Any] = {
            "action": mt5.TRADE_ACTION_DEAL,
            "symbol": symbol,
            "volume": float(order.quantity),
            "type": mt5.ORDER_TYPE_BUY if is_buy else mt5.ORDER_TYPE_SELL,
            "price": tick.ask if is_buy else tick.bid,
            "deviation": 50,  # 50 points = 0.50 USD; prevents timeout on small price moves
            "magic": self._config.magic,
            "comment": str(order.client_order_id)[:31],  # MT5 comment max 31 chars
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": mt5.ORDER_FILLING_IOC,
        }
        for tag in order.tags or ():
            if tag.startswith("SL:"):
                request["sl"] = round(float(tag[3:]), 5)
            elif tag.startswith("TP:"):
                request["tp"] = round(float(tag[3:]), 5)
        if close_ticket is not None:
            request["position"] = close_ticket  # hedging: close exactly this position

        result = self._execute(request, order, close_ticket)
        if (
            result.retcode == mt5.TRADE_RETCODE_INVALID_STOPS
            and close_ticket is None
            and "sl" in request
        ):
            result, tick = self._retry_with_wider_stop(request, order, result, tick)
        return replace(
            result, quote=(tick.bid, tick.ask), levels=(request.get("sl"), request.get("tp"))
        )

    def _retry_with_wider_stop(
        self, request: dict[str, Any], order: Any, refused: OrderResult, tick: Any
    ) -> tuple[OrderResult, Any]:
        """Send a refused entry again with a wider stop and no more money at risk.

        Changes request to what was sent last. Returns the result and the quote it had.
        """
        symbol = request["symbol"]
        is_buy = order.side == OrderSide.BUY

        def closing_price(quote: Any) -> float:  # MT5 measures stops from this side
            return quote.bid if is_buy else quote.ask

        price = closing_price(tick)
        distance = price - request["sl"] if is_buy else request["sl"] - price
        detail = f"SL {request['sl']} is {distance:.5g} from the price {price}"
        info = mt5.symbol_info(symbol)
        if distance <= 0 or info is None:
            return replace(refused, error=f"{refused.error} ({detail})"), tick

        lots = request["volume"]
        for factor in _WIDER_STOPS:
            steps = math.floor(lots / factor / info.volume_step + 1e-9)
            volume = round(steps * info.volume_step, 8)
            if volume < info.volume_min:
                error = f"{refused.error} ({detail}; a wider stop needs less than the smallest lot)"
                return replace(refused, error=error), tick
            new_tick = mt5.symbol_info_tick(symbol)
            if new_tick is None:
                break
            tick = new_tick
            price = closing_price(tick)
            stop = price - distance * factor if is_buy else price + distance * factor
            request.update(
                sl=round(stop, info.digits), volume=volume, price=tick.ask if is_buy else tick.bid
            )
            self._log.warning(
                f"{order.client_order_id}: {refused.error} ({detail}) — "
                f"trying SL {request['sl']} with {volume} lots"
            )
            result = self._execute(request, order, None)
            if result.retcode != mt5.TRADE_RETCODE_INVALID_STOPS:
                return result, tick
        error = f"{refused.error} ({detail}; wider stops were refused too)"
        return replace(refused, error=error), tick

    def _execute(
        self, request: dict[str, Any], order: Any, close_ticket: int | None
    ) -> OrderResult:
        """Send the request and find out what it really did."""
        symbol = request["symbol"]
        is_buy = order.side == OrderSide.BUY

        reply = mt5.order_send(request)
        if reply is None:
            retcode, error = None, f"order_send returned None: {mt5.last_error()}"
        else:
            retcode, error = reply.retcode, f"MT5 retcode {reply.retcode}: {reply.comment}"
        executed = retcode in (mt5.TRADE_RETCODE_DONE, mt5.TRADE_RETCODE_DONE_PARTIAL)
        unclear = retcode is None or retcode in _UNCLEAR_RETCODES

        if executed and reply.deal and reply.price > 0 and reply.volume > 0:
            fills = [Fill(reply.deal, reply.price, reply.volume)]
            if close_ticket is None:
                # On a hedging account the position ticket is the opening order's ticket.
                self._known[reply.order] = reply.volume
                return OrderResult(fills, reply.order, reply.order)
            self._reported_deals.add(reply.deal)
            self._set_known(close_ticket, self._known.get(close_ticket, 0.0) - reply.volume)
            return OrderResult(fills, reply.order, close_ticket)

        maybe_filled = unclear or executed
        if maybe_filled:
            self._log.warning(f"{order.client_order_id}: {error} — checking the account")
        elif close_ticket is None or mt5.positions_get(ticket=close_ticket):
            return OrderResult(error=error, retcode=retcode)
        # A refused close of a position that is gone was closed by someone else,
        # usually the broker's own stop, so look for that closing deal as well.
        deadline = time.monotonic() + (_CONFIRM_SECS if maybe_filled else 1.0)
        while True:
            if close_ticket is None:
                found = self._find_new_position(symbol, is_buy)
            else:
                found = self._find_close(close_ticket)
            if found is not None:
                return found
            if time.monotonic() >= deadline:
                return OrderResult(error=error)
            time.sleep(0.2)

    def _find_new_position(self, symbol: str, is_buy: bool) -> OrderResult | None:
        """The position opened by the order just sent. Orders are sent one at a time,
        so an unknown position of ours on this side can only be that one."""
        side = mt5.POSITION_TYPE_BUY if is_buy else mt5.POSITION_TYPE_SELL
        for ticket, p in (self._own_positions() or {}).items():
            if ticket not in self._known and p.symbol == symbol and p.type == side:
                self._known[ticket] = p.volume
                return OrderResult([Fill(ticket, p.price_open, p.volume)], ticket, ticket)
        return None

    def _find_close(self, ticket: int) -> OrderResult | None:
        deals = self._new_closing_deals(ticket)
        if not deals:
            return None
        self._reported_deals.update(d.ticket for d in deals)
        volume = sum(d.volume for d in deals)
        self._set_known(ticket, self._known.get(ticket, 0.0) - volume)
        return OrderResult(
            [Fill(d.ticket, d.price, d.volume) for d in deals],
            deals[-1].order or ticket,
            ticket,
            deal_reason=deals[-1].reason,
        )

    def _send_sltp(self, position_ticket: int, sl: float | None, tp: float | None) -> tuple:
        """
        Modify an open position's SL/TP at the venue via TRADE_ACTION_SLTP.
        Worker-thread only (the one place mt5.* may be called).

        Returns (done: bool, retcode: int, comment: str) so the event-loop side
        can distinguish a benign 10016 INVALID_STOPS from a real failure.
        """
        positions = mt5.positions_get(ticket=position_ticket)
        if not positions:
            return (False, -1, f"position {position_ticket} not found")
        pos = positions[0]
        request: dict[str, Any] = {
            "action": mt5.TRADE_ACTION_SLTP,
            "symbol": pos.symbol,
            "position": position_ticket,
            # A level left out of the request would be removed, so always send both.
            "sl": round(sl, 5) if sl is not None else pos.sl,
            "tp": round(tp, 5) if tp is not None else pos.tp,
        }

        result = mt5.order_send(request)
        if result is None:
            return (False, -1, f"order_send(SLTP) returned None: {mt5.last_error()}")
        done = result.retcode in (mt5.TRADE_RETCODE_DONE, mt5.TRADE_RETCODE_NO_CHANGES)
        if done:
            self._bot_levels[position_ticket] = _levels(request["sl"], request["tp"])
        return (done, result.retcode, result.comment)

    def _query_account_state(self) -> tuple | None:
        info = mt5.account_info()
        if info is None:
            return None
        from nautilus_trader.model.currencies import JPY
        ts = self._clock.timestamp_ns()
        jpy_bal = Money(info.balance, JPY)
        jpy_locked = Money(info.margin, JPY)
        # Use balance - margin for free so total - locked == free always holds.
        # (MT5's margin_free includes unrealized P&L which breaks Nautilus validation.)
        jpy_free = Money(info.balance - info.margin, JPY)
        balances = [AccountBalance(total=jpy_bal, locked=jpy_locked, free=jpy_free)]
        return (balances, ts)

    def _deferred_account_state(self, balances, ts) -> None:
        """Called on the event loop thread to publish updated account state."""
        self.generate_account_state(balances=balances, margins=[], reported=True, ts_event=ts)


def _deal_result(deal: Any) -> float:
    return deal.profit + deal.swap + deal.commission


def _levels(sl: float | None, tp: float | None) -> tuple:
    return round(sl or 0.0, 5), round(tp or 0.0, 5)


def _resolve_future(fut: asyncio.Future, result: Any, exc: Exception | None) -> None:
    if fut.done():
        return
    if exc is not None:
        fut.set_exception(exc)
    else:
        fut.set_result(result)
