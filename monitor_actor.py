"""
MonitorActor — writes trade history to SQLite and current state to live_state.json.

Attaches to the NautilusTrader event loop via node.trader.add_actor(MonitorActor(...)).
Subscribes directly on the message bus for position events (topic "events.position.*")
so it works independently of the strategy's on_position_* callbacks.

Data dir (relative to this file): data/
  data/trading_mt5.db   — SQLite, tables: sessions, trades, trade_costs, stop_moves
  data/live_state.json  — refreshed on every bar
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from nautilus_trader.common.actor import Actor
from nautilus_trader.common.config import ActorConfig
from nautilus_trader.model.data import Bar, BarType, QuoteTick
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.events import PositionClosed, PositionOpened
from nautilus_trader.model.identifiers import InstrumentId, Venue

import monitor_shared
from adapters.live_state import (
    ACCOUNT_KEY,
    EXECUTION_COST_TOPIC,
    POSITION_STATES_TOPIC,
    position_key,
    read_state,
)
from adapters.broker_time import broker_to_utc
from adapters.mt5.instrument import PRICE_PRECISIONS

_DATA_DIR = Path(__file__).parent / "data"
_DB_NAME = "trading_mt5.db"
_STATE_NAME = "live_state.json"
_PID_NAME = "bot.pid"
_BARS_DIR = _DATA_DIR / "bars"


def _replace_file(source: Path, target: Path) -> None:
    """Rename over target. Windows refuses that while another program, such as the
    dashboard, is reading target, which takes milliseconds, so try again a few times."""
    for _ in range(5):
        try:
            source.replace(target)
            return
        except PermissionError:
            time.sleep(0.01)
    source.replace(target)


class MonitorActorConfig(ActorConfig, frozen=True):
    instruments: tuple[str, ...] = ()
    bar_spec: str = "15-MINUTE-LAST-EXTERNAL"
    venue: str = "MT5"
    # Archive every received bar to Parquet (data/bars/) for future ML feature
    # engineering. Bars are buffered and flushed every `bar_flush_every` bars
    # (and on stop) — row-by-row Parquet appends are inefficient.
    bar_archive: bool = True
    bar_flush_every: int = 24


class MonitorActor(Actor):
    def __init__(self, config: MonitorActorConfig) -> None:
        super().__init__(config)
        self._iids = [InstrumentId.from_str(s) for s in config.instruments]
        self._venue = Venue(config.venue)
        self._bar_spec = config.bar_spec
        self._session_id: int | None = None
        self._lock = threading.Lock()
        self._last_prices: dict[str, float] = {}
        self._live_quotes: dict[str, dict] = {}
        self._last_state_write_ts: float = 0.0
        self._bar_buffer: list[dict] = []
        self._bar_file_counter = 0
        self._last_levels: dict[str, tuple] = {}  # ticket → SL/TP in the last stop_moves row

    # ── Lifecycle ──────────────────────────────────────────────────────────────

    def on_start(self) -> None:
        _DATA_DIR.mkdir(parents=True, exist_ok=True)
        try:
            import os
            (_DATA_DIR / _PID_NAME).write_text(str(os.getpid()), encoding="utf-8")
        except Exception:
            pass
        self._init_db()
        self._session_id = self._new_session()
        self._backfill_closed_trades()

        # Subscribe to all position events published by any strategy
        self._msgbus.subscribe(
            topic="events.position.*",
            handler=self._handle_position_event,
        )
        self._msgbus.subscribe(topic=EXECUTION_COST_TOPIC, handler=self._on_execution_cost)
        self._msgbus.subscribe(topic=POSITION_STATES_TOPIC, handler=self._on_position_states)

        # Subscribe to bars and live quote ticks so live_state.json streams real-time prices & scanner data
        for iid in self._iids:
            bar_type = BarType.from_str(f"{iid}-{self._bar_spec}")
            self.subscribe_bars(bar_type)
            self.subscribe_quote_ticks(iid)

        monitor_shared.push_activity(
            "SYSTEM",
            f"MonitorActor started (Session #{self._session_id}) · Subscribed to {len(self._iids)} instruments",
        )

        # Write immediately so the dashboard shows real data from the first request,
        # not zeros (live_state.json would otherwise stay absent until the first bar
        # which arrives up to 15 minutes after startup).
        self._write_live_state()

        self._log.info(f"MonitorActor started  session_id={self._session_id}")

    def on_stop(self) -> None:
        # Nautilus stops actors before strategies, so the strategy's shutdown closes
        # fill after this point. Position events stay subscribed until on_dispose.
        for iid in self._iids:
            try:
                self.unsubscribe_quote_ticks(iid)
            except Exception:
                pass
        if self.config.bar_archive:
            self._flush_bars()
        monitor_shared.push_activity("SYSTEM", f"MonitorActor stopped (Session #{self._session_id})")
        self._close_session()
        try:
            (_DATA_DIR / _PID_NAME).unlink(missing_ok=True)
        except Exception:
            pass
        self._log.info("MonitorActor stopped")

    def on_dispose(self) -> None:
        self._msgbus.unsubscribe(
            topic="events.position.*",
            handler=self._handle_position_event,
        )
        self._msgbus.unsubscribe(topic=EXECUTION_COST_TOPIC, handler=self._on_execution_cost)
        self._msgbus.unsubscribe(topic=POSITION_STATES_TOPIC, handler=self._on_position_states)

    # ── Position event dispatcher (msgbus handler) ─────────────────────────────

    def _handle_position_event(self, event) -> None:
        if isinstance(event, PositionOpened):
            self._on_position_opened(event)
        elif isinstance(event, PositionClosed):
            self._on_position_closed(event)

    # ── Position open ──────────────────────────────────────────────────────────

    def _on_position_opened(self, event: PositionOpened) -> None:
        pid = str(event.position_id)
        symbol = event.instrument_id.symbol.value
        direction = "BUY" if event.entry == OrderSide.BUY else "SELL"
        open_time = _ts_to_iso(event.ts_event)
        entry = event.avg_px_open
        lot_size = float(event.quantity)
        sltp = monitor_shared.get_pos_sltp(pid)
        feats = monitor_shared.pop_entry_features(pid)

        self._db_exec(
            "INSERT OR IGNORE INTO trades "
            "(ticket, symbol, direction, open_time, entry_price, lot_size, sl, tp, "
            " fast_ema, slow_ema, atr_entry) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (pid, symbol, direction, open_time, entry,
             lot_size, sltp.get("sl"), sltp.get("tp"),
             feats.get("fast_ema"), feats.get("slow_ema"), feats.get("atr")),
        )
        self._log.info(f"MONITOR opened  {pid}  {symbol}  {direction}  entry={entry}")
        monitor_shared.push_activity(
            "TRADE",
            f"Opened {direction} {symbol} ({lot_size} lots) @ {entry} (#{pid})",
            symbol=symbol,
        )
        self._write_live_state()

    # ── Position close ─────────────────────────────────────────────────────────

    def _on_position_closed(self, event: PositionClosed) -> None:
        pid = str(event.position_id)
        close_time = _ts_to_iso(event.ts_event)
        exit_price = event.avg_px_close
        # Read the live (trailed) SL/TP levels BEFORE removing them — needed to
        # reconcile the close reason against where the position actually closed.
        sltp = monitor_shared.get_pos_sltp(pid)
        reason = monitor_shared.pop_close_reason(pid)
        reason = self._reconcile_reason(reason, exit_price, sltp)
        monitor_shared.remove_pos_sltp(pid)
        exc = monitor_shared.pop_excursion(pid)
        duration_ns = getattr(event, "duration_ns", None)
        duration_sec = (duration_ns / 1_000_000_000) if duration_ns else None

        # Only MT5 knows the profit in account currency. If its history lags, the
        # column stays empty and is filled from MT5 later.
        profit: float | None = None
        rr: float | None = None
        if pid.isdigit():
            try:
                import MetaTrader5 as mt5
                deals = mt5.history_deals_get(position=int(pid))
                if deals:
                    out_deals = [d for d in deals if getattr(d, "entry", -1) in (1, 2, 3)]
                    if out_deals:
                        if reason == "CLOSED":  # not closed by the strategy
                            reason = _broker_reason(mt5, out_deals[-1])
                        profit = round(sum(float(d.profit) + float(d.swap) + float(d.commission) for d in out_deals), 2)
            except Exception:
                pass
        row = self._db_query(
            "SELECT sl, entry_price, direction, lot_size FROM trades WHERE ticket=?", (pid,)
        )
        if row:
            rr = _calc_rr(row[0]["direction"], event.avg_px_open, exit_price, row[0]["sl"])

        self._db_exec(
            "UPDATE trades SET close_time=?, exit_price=?, profit=?, exit_reason=?, rr_ratio=?, "
            "mae=?, mfe=?, duration_sec=? WHERE ticket=?",
            (close_time, exit_price, profit, reason, rr,
             exc.get("mae"), exc.get("mfe"), duration_sec, pid),
        )
        sym_closed = event.instrument_id.symbol.value if hasattr(event, "instrument_id") else ""
        pnl_str = f"{'+' if (profit or 0) >= 0 else ''}{profit:.2f}" if profit is not None else "—"
        monitor_shared.push_activity(
            "TRADE",
            f"Closed {sym_closed} (#{pid}) via {reason} · P&L {pnl_str}" + (f" ({rr:+.2f}R)" if rr is not None else ""),
            symbol=sym_closed,
        )
        self._log.info(
            f"MONITOR closed  {pid}  reason={reason}  profit={profit}  rr={rr}"
        )
        self._write_live_state()

    # ── Trading costs and stop moves (reported by the MT5 execution client) ────

    def _on_execution_cost(self, msg: dict) -> None:
        leg = "entry" if msg["leg"] == "entry" else "exit"
        self._db_exec(
            f"INSERT INTO trade_costs (ticket, spread_{leg}, slippage_{leg}) VALUES (?,?,?) "
            f"ON CONFLICT(ticket) DO UPDATE SET "
            f"spread_{leg}=excluded.spread_{leg}, slippage_{leg}=excluded.slippage_{leg}",
            (msg["ticket"], msg["spread"], msg["slippage"]),
        )

    def _on_position_states(self, states: dict[int, dict]) -> None:
        """Save the broker's SL/TP of each open trade whenever they changed, whoever did it."""
        for ticket, state in states.items():
            pid = str(ticket)
            levels = (state["sl"], state["tp"])
            if pid not in self._last_levels:  # new trade, or the bot was restarted
                rows = self._db_query(
                    "SELECT sl, tp FROM stop_moves WHERE ticket=? ORDER BY id DESC LIMIT 1", (pid,)
                )
                self._last_levels[pid] = (rows[0]["sl"], rows[0]["tp"]) if rows else None
            last = self._last_levels[pid]
            if levels == last:
                continue
            source = "start" if last is None else "bot" if state["set_by_bot"] else "other"
            self._db_exec(
                "INSERT INTO stop_moves (ticket, moved_at, sl, tp, source) VALUES (?,?,?,?,?)",
                (pid, datetime.now(timezone.utc).isoformat(), *levels, source),
            )
            self._last_levels[pid] = levels

    # ── Backfill closes this process never saw ─────────────────────────────────

    def _backfill_closed_trades(self) -> None:
        """Complete trades that closed while the bot was down, from MT5 deal history.

        Tickets MT5 has no history for (e.g. from an earlier demo account) are left
        as they are.
        """
        rows = self._db_query(
            "SELECT ticket, direction, open_time, entry_price, sl FROM trades "
            "WHERE close_time IS NULL OR profit IS NULL"
        )
        filled = 0
        try:
            import MetaTrader5 as mt5
            for row in rows:
                if row["ticket"].isdigit() and self._backfill_trade(mt5, row):
                    filled += 1
        except Exception as exc:
            self._log.error(f"Trade backfill failed: {exc}")
        if rows:
            self._log.info(f"Backfilled {filled} of {len(rows)} incomplete trades")

    def _backfill_trade(self, mt5, row: dict) -> bool:
        ticket = int(row["ticket"])
        # None is a failed query; a non-empty result means the trade is still open.
        still_open = mt5.positions_get(ticket=ticket)
        if still_open is None or len(still_open) > 0:
            return False
        deals = mt5.history_deals_get(position=ticket) or ()
        ins = [d for d in deals if d.entry == mt5.DEAL_ENTRY_IN]
        outs = [d for d in deals if d.entry != mt5.DEAL_ENTRY_IN]
        if not ins or not outs:
            return False

        last = max(outs, key=lambda d: d.time_msc)
        volume = sum(d.volume for d in outs)
        exit_price = round(sum(d.price * d.volume for d in outs) / volume, 5)
        profit = round(sum(d.profit + d.swap + d.commission for d in outs), 2)
        opened = broker_to_utc(min(d.time_msc for d in ins) / 1000)
        closed = broker_to_utc(last.time_msc / 1000)
        duration_sec = closed - opened
        close_time = datetime.fromtimestamp(closed, tz=timezone.utc)
        reason = _broker_reason(mt5, last)
        self._db_exec(
            "UPDATE trades SET close_time=?, exit_price=?, profit=?, "
            "exit_reason=COALESCE(exit_reason, ?), rr_ratio=?, duration_sec=? WHERE ticket=?",
            (close_time.isoformat(), exit_price, profit, reason,
             _calc_rr(row["direction"], row["entry_price"], exit_price, row["sl"]),
             duration_sec, row["ticket"]),
        )
        return True

    # ── Close-reason reconciliation ────────────────────────────────────────────

    @staticmethod
    def _reconcile_reason(reason: str, exit_price, sltp: dict) -> str:
        """Correct a price-level close reason using the actual exit price.

        The strategy records "TP"/"SL" from its *internal* levels at the moment
        it submits the close — but the position may already have been closed at
        the venue by a broker-side SL/TP sitting at slightly different prices
        (the strategy's trailing stop is not mirrored to the broker). That makes
        the strategy's guess unreliable: e.g. it logs "SL" after its trail check
        fires, while the venue actually closed the position at its TP.

        The exit price is ground truth. For a price-level exit, attribute it to
        whichever of SL/TP the fill landed closest to. Event-driven reasons
        (EMA crossover, SHUTDOWN, CLOSED) are not price levels and are trusted.
        """
        if reason not in ("TP", "SL"):
            return reason
        sl = sltp.get("sl")
        tp = sltp.get("tp")
        if exit_price is None or sl is None or tp is None:
            return reason
        return "TP" if abs(exit_price - tp) <= abs(exit_price - sl) else "SL"

    # ── Bar & QuoteTick handlers — refresh live_state.json ─────────────────────

    def on_bar(self, bar: Bar) -> None:
        sym = bar.bar_type.instrument_id.symbol.value
        self._last_prices[sym] = float(bar.close)
        if self.config.bar_archive:
            self._buffer_bar(bar)
        self._write_live_state()

    def on_quote_tick(self, tick: QuoteTick) -> None:
        sym = tick.instrument_id.symbol.value
        bid = float(tick.bid_price)
        ask = float(tick.ask_price)
        prec = PRICE_PRECISIONS.get(sym, 2)
        self._last_prices[sym] = bid
        self._live_quotes[sym] = {
            "bid": round(bid, prec),
            "ask": round(ask, prec),
            "spread": round(ask - bid, prec),
            "ts": _ts_to_iso(tick.ts_event),
        }
        now_mono = time.monotonic()
        if now_mono - self._last_state_write_ts >= 2.0:
            self._write_live_state()

    # ── Bar archive → Parquet (data/bars/) ─────────────────────────────────────

    def _buffer_bar(self, bar: Bar) -> None:
        self._bar_buffer.append({
            "symbol":      bar.bar_type.instrument_id.symbol.value,
            "bar_type":    str(bar.bar_type),
            "ts_event":    _ts_to_iso(bar.ts_event),
            "ts_event_ns": int(bar.ts_event),
            "open":        float(bar.open),
            "high":        float(bar.high),
            "low":         float(bar.low),
            "close":       float(bar.close),
            "volume":      float(bar.volume),
            # Files without this column hold broker time (UTC+2/+3) labelled as UTC.
            "is_utc":      True,
        })
        if len(self._bar_buffer) >= self.config.bar_flush_every:
            self._flush_bars()

    def _flush_bars(self) -> None:
        """Write the buffered bars to a new Parquet part file and clear the buffer.

        Each flush is a separate file under data/bars/ (columnar formats don't
        append row-by-row); read them all back with pandas.read_parquet("data/bars").
        """
        if not self._bar_buffer:
            return
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq

            table = pa.Table.from_pylist(self._bar_buffer)
            _BARS_DIR.mkdir(parents=True, exist_ok=True)
            path = _BARS_DIR / f"bars_s{self._session_id or 0}_{self._bar_file_counter:05d}.parquet"
            pq.write_table(table, str(path))
            self._bar_file_counter += 1
            self._log.info(f"Archived {len(self._bar_buffer)} bars → {path.name}")
            self._bar_buffer.clear()
        except Exception as exc:
            self._log.error(f"Bar archive flush failed: {exc}")

    # ── Live state JSON ────────────────────────────────────────────────────────

    def _read_balance(self) -> float:
        try:
            acct = self.cache.account_for_venue(self._venue)
            if acct is None:
                self._log.warning("account_for_venue returned None — balance will be 0")
                return 0.0
            # balances_total() → dict[Currency, Money]; avoids hardcoding a currency import
            totals = acct.balances_total()
            if not totals:
                self._log.warning("No balances on account — balance will be 0")
                return 0.0
            total = next(iter(totals.values()))
            try:
                return float(total.as_double())
            except Exception:
                # Money.__str__ → "90_808 JPY" — strip currency symbol and underscores
                return float(str(total).split()[0].replace("_", ""))
        except Exception as exc:
            self._log.error(f"Balance read failed: {exc}")
            return 0.0

    def _write_live_state(self) -> None:
        balance = self._read_balance()

        open_pos = []
        for iid in self._iids:
            for pos in self.cache.positions_open(instrument_id=iid):
                sym = pos.instrument_id.symbol.value
                cur_price = self._last_prices.get(sym, pos.avg_px_open)
                # MT5's own figure, in account currency. None until MT5 reported it.
                upnl = (read_state(self.cache, position_key(pos.id)) or {}).get("profit")
                pid = str(pos.id)
                sltp = monitor_shared.get_pos_sltp(pid)
                prec = PRICE_PRECISIONS.get(sym, 2)
                open_pos.append({
                    "ticket":        pid,
                    "symbol":        sym,
                    "direction":     "BUY" if pos.entry == OrderSide.BUY else "SELL",
                    "entry_price":   round(float(pos.avg_px_open), 5),
                    "current_price": round(float(cur_price), 5),
                    "volume":        float(pos.quantity),
                    "profit":        upnl,
                    "sl":            round(sltp["sl"], prec) if sltp.get("sl") is not None else None,
                    "tp":            round(sltp["tp"], prec) if sltp.get("tp") is not None else None,
                })

        # Build live market scanner across all watched instruments
        signals = monitor_shared.get_all_symbol_signals()
        market_quotes: dict[str, dict] = {}
        for iid in self._iids:
            sym = iid.symbol.value
            prec = PRICE_PRECISIONS.get(sym, 2)
            q = self._live_quotes.get(sym, {})
            sig = signals.get(sym, {})
            last_px = q.get("bid") or self._last_prices.get(sym) or sig.get("last_bar_close")
            fast_v = sig.get("fast_ema")
            slow_v = sig.get("slow_ema")
            atr_v = sig.get("atr")
            market_quotes[sym] = {
                "symbol": sym,
                "bid": round(float(last_px), prec) if last_px is not None else None,
                "ask": q.get("ask"),
                "spread": q.get("spread"),
                "ts": q.get("ts") or sig.get("updated_at"),
                "fast_ema": round(float(fast_v), prec) if fast_v is not None else None,
                "slow_ema": round(float(slow_v), prec) if slow_v is not None else None,
                "ema_diff": round(float(fast_v - slow_v), prec) if (fast_v is not None and slow_v is not None) else None,
                "atr": round(float(atr_v), prec) if atr_v is not None else None,
                "trend": sig.get("trend", "WARMUP"),
                "warmup_done": bool(sig.get("warmup_done", False)),
            }

        self._last_state_write_ts = time.monotonic()
        account = read_state(self.cache, ACCOUNT_KEY) or {}
        state = {
            "balance":        round(balance, 2),
            "equity":         round(account.get("equity", balance), 2),
            "open_positions": open_pos,
            "market_quotes":  market_quotes,
            "activity_feed":  monitor_shared.get_activity_feed(50),
            "last_scan_time": datetime.now(timezone.utc).isoformat(),
            "mt5_connected":  True,
        }
        tmp = _DATA_DIR / (_STATE_NAME + ".tmp")
        try:
            tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
            _replace_file(tmp, _DATA_DIR / _STATE_NAME)
        except Exception as exc:
            self._log.error(f"live_state write failed: {exc}")

    # ── SQLite helpers ─────────────────────────────────────────────────────────

    def _db_path(self) -> str:
        return str(_DATA_DIR / _DB_NAME)

    def _open_db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path(), check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _init_db(self) -> None:
        conn = self._open_db()
        try:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS sessions (
                    id         INTEGER PRIMARY KEY AUTOINCREMENT,
                    start_time TEXT NOT NULL,
                    end_time   TEXT
                );
                CREATE TABLE IF NOT EXISTS trades (
                    id           INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticket       TEXT UNIQUE,
                    symbol       TEXT,
                    direction    TEXT,
                    open_time    TEXT,
                    close_time   TEXT,
                    entry_price  REAL,
                    exit_price   REAL,
                    lot_size     REAL,
                    profit       REAL,
                    exit_reason  TEXT,
                    rr_ratio     REAL,
                    sl           REAL,
                    tp           REAL,
                    fast_ema     REAL,
                    slow_ema     REAL,
                    atr_entry    REAL,
                    mae          REAL,
                    mfe          REAL,
                    duration_sec REAL
                );
                -- In price units. Slippage above 0 = a worse price than expected.
                -- The exit is empty if a person closed the trade or the bot was off.
                CREATE TABLE IF NOT EXISTS trade_costs (
                    ticket         TEXT PRIMARY KEY,
                    spread_entry   REAL,
                    slippage_entry REAL,
                    spread_exit    REAL,
                    slippage_exit  REAL
                );
                -- SL/TP as set at the broker: one row at the start of a trade and one
                -- per change. source: start, bot, other (dashboard or MT5 by hand)
                CREATE TABLE IF NOT EXISTS stop_moves (
                    id       INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticket   TEXT NOT NULL,
                    moved_at TEXT NOT NULL,
                    sl       REAL,
                    tp       REAL,
                    source   TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS stop_moves_ticket ON stop_moves (ticket);
            """)
            conn.commit()
        finally:
            conn.close()
        self._migrate_schema()

    def _migrate_schema(self) -> None:
        """Add any ML columns missing from a trades table created by an older
        build (CREATE TABLE IF NOT EXISTS won't add columns to an existing table)."""
        needed = {
            "fast_ema": "REAL", "slow_ema": "REAL", "atr_entry": "REAL",
            "mae": "REAL", "mfe": "REAL", "duration_sec": "REAL",
        }
        conn = self._open_db()
        try:
            existing = {r["name"] for r in conn.execute("PRAGMA table_info(trades)")}
            for col, typ in needed.items():
                if col not in existing:
                    conn.execute(f"ALTER TABLE trades ADD COLUMN {col} {typ}")
            conn.commit()
        except Exception as exc:
            self._log.error(f"Schema migration failed: {exc}")
        finally:
            conn.close()

    def _new_session(self) -> int:
        now = datetime.now(timezone.utc).isoformat()
        conn = self._open_db()
        try:
            cur = conn.execute(
                "INSERT INTO sessions (start_time) VALUES (?)", (now,)
            )
            conn.commit()
            return cur.lastrowid
        finally:
            conn.close()

    def _close_session(self) -> None:
        if self._session_id is None:
            return
        now = datetime.now(timezone.utc).isoformat()
        self._db_exec(
            "UPDATE sessions SET end_time=? WHERE id=?",
            (now, self._session_id),
        )

    def _db_exec(self, sql: str, params: tuple = ()) -> None:
        with self._lock:
            try:
                conn = self._open_db()
                try:
                    conn.execute(sql, params)
                    conn.commit()
                finally:
                    conn.close()
            except Exception as exc:
                self._log.error(f"DB write failed: {exc}")

    def _db_query(self, sql: str, params: tuple = ()) -> list[dict]:
        try:
            conn = self._open_db()
            try:
                return [dict(r) for r in conn.execute(sql, params).fetchall()]
            finally:
                conn.close()
        except Exception:
            return []


def _broker_reason(mt5, deal) -> str:
    """MT5 knows when its own stop or target fired, not why the bot sent a close."""
    return {mt5.DEAL_REASON_SL: "SL", mt5.DEAL_REASON_TP: "TP"}.get(deal.reason, "CLOSED")


def _calc_rr(direction, entry, exit_price, sl) -> float | None:
    if not entry or exit_price is None or sl is None or entry == sl:
        return None
    sign = -1.0 if (direction or "BUY").upper() == "SELL" else 1.0
    return round(sign * (float(exit_price) - float(entry)) / abs(entry - sl), 2)


def _ts_to_iso(ts_ns: int) -> str:
    return datetime.fromtimestamp(ts_ns / 1_000_000_000, tz=timezone.utc).isoformat()
