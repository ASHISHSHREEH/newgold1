"""
Human-Friendly Financial Dashboard for the NautilusTrader / MT5 Bot.

Reads:
  data/trading_mt5.db   — SQLite with sessions + trades tables
  data/live_state.json  — live balance, open positions (written by MonitorActor)

Run:
  .venv\\Scripts\\python dashboard.py          (opens on http://127.0.0.1:5000)
  PORT=8080 .venv\\Scripts\\python dashboard.py

Closing trades, changing SL/TP and restarting the bot need a password. Set
DASHBOARD_PASSWORD=... in .env (or the environment); without it they are refused.
"""
from __future__ import annotations

import csv
import functools
import hmac
import io
import json
import logging
import math
import os
import secrets
import socket
import sqlite3
import threading
import time
from calendar import month_name, monthcalendar
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

try:
    import MetaTrader5 as mt5
    _HAS_MT5 = True
except Exception:
    mt5 = None
    _HAS_MT5 = False

_mt5_lock = threading.Lock()
_mt5_initialized = False
_last_mt5_sync_ts = 0.0

from flask import (
    Flask,
    Response,
    jsonify,
    redirect,
    render_template_string,
    request,
    session,
    url_for,
)

from adapters.broker_time import broker_to_utc, utc_to_broker
from trade_costs import COST_COLUMNS, cost_r

_BASE      = Path(__file__).parent
DB_PATH    = _BASE / "data" / "trading_mt5.db"
STATE_PATH = _BASE / "data" / "live_state.json"
FLAG_PATH  = _BASE / "data" / "restart_request.flag"
PID_PATH   = _BASE / "data" / "bot.pid"


def _load_password() -> str:
    """DASHBOARD_PASSWORD from the environment, else from .env. Empty if unset."""
    if os.environ.get("DASHBOARD_PASSWORD"):
        return os.environ["DASHBOARD_PASSWORD"]
    env_file = _BASE / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            if key.strip() == "DASHBOARD_PASSWORD":
                return value.strip()
    return ""


# No default on purpose: without a password every trade action is refused.
DASHBOARD_PASSWORD = _load_password()

# TradingView symbol mapping + friendly display names + price decimal precision
TV_MAP = {
    "GOLD":       "OANDA:XAUUSD",
    "#USNDAQ100": "FOREXCOM:NSXUSD",
    "#USSPX500":  "FOREXCOM:SPXUSD",
    "WTI":        "TVC:USOIL",
    "BITCOIN":    "BINANCE:BTCUSDT",
    "#Japan225":  "TVC:NI225",
    "USDJPY":     "FX:USDJPY",
    "EURUSD":     "FX:EURUSD",
    "GBPUSD":     "FX:GBPUSD",
}

FRIENDLY_NAMES = {
    "GOLD":       "Gold (XAU/USD)",
    "#USNDAQ100": "Nasdaq 100",
    "#USSPX500":  "S&P 500",
    "#Japan225":  "Nikkei 225",
    "WTI":        "Crude Oil (WTI)",
    "BITCOIN":    "Bitcoin (BTC)",
    "USDJPY":     "USD / JPY",
    "EURUSD":     "EUR / USD",
    "GBPUSD":     "GBP / USD",
}

PRICE_DECIMALS = {
    "GOLD":       2,
    "#USNDAQ100": 2,
    "#USSPX500":  2,
    "#Japan225":  2,
    "WTI":        3,
    "BITCOIN":    2,
    "USDJPY":     3,
    "EURUSD":     5,
    "GBPUSD":     5,
}

app = Flask(__name__)
app.secret_key = secrets.token_bytes(32)  # new on each start, so a restart logs everyone out
app.config.update(
    SESSION_COOKIE_SAMESITE="Strict",  # other websites cannot send trade actions
    PERMANENT_SESSION_LIFETIME=timedelta(hours=12),
)
# Suppress routine 200 OK polling logs so watchdog console stays clean
logging.getLogger("werkzeug").setLevel(logging.WARNING)


# ── Login for trade actions ───────────────────────────────────────────────────

_MAX_LOGIN_FAILURES = 5
_LOGIN_LOCK_SECS = 60.0
_login_lock = threading.Lock()
_login_failures: dict[str, tuple[int, float]] = {}  # client IP → (failures, last failure time)


def _check_password(pwd: str) -> str | None:
    """Return None if the password is right, otherwise the error to show."""
    if not DASHBOARD_PASSWORD:
        return "Trade actions are off: set DASHBOARD_PASSWORD in .env and restart the dashboard"
    ip = request.remote_addr or ""
    with _login_lock:
        failures, last = _login_failures.get(ip, (0, 0.0))
        if time.monotonic() - last >= _LOGIN_LOCK_SECS:
            failures = 0
        if failures >= _MAX_LOGIN_FAILURES:
            return "Too many wrong passwords. Wait a minute and try again"
        if hmac.compare_digest(pwd.encode(), DASHBOARD_PASSWORD.encode()):
            _login_failures.pop(ip, None)
            return None
        _login_failures[ip] = (failures + 1, time.monotonic())
        return "Wrong password"


def _login_required(view):
    @functools.wraps(view)
    def wrapper(*args, **kwargs):
        if not session.get("logged_in"):
            return jsonify({"ok": False, "login_required": True, "error": "Login required"}), 401
        return view(*args, **kwargs)
    return wrapper


# ── DB helpers ────────────────────────────────────────────────────────────────

def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def _q(sql: str, params: tuple = ()) -> list[dict]:
    if not DB_PATH.exists():
        return []
    try:
        with _db() as conn:
            return [dict(r) for r in conn.execute(sql, params).fetchall()]
    except Exception:
        return []


def _qone(sql: str, params: tuple = ()) -> dict:
    rows = _q(sql, params)
    return rows[0] if rows else {}


# ── Time & formatting helpers ─────────────────────────────────────────────────

def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        s = str(ts).strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:
        return None


def _human_age(seconds: int | None) -> str:
    if seconds is None:
        return "Never"
    if seconds < 5:
        return "Just now"
    if seconds < 60:
        return f"{seconds}s ago"
    mins = seconds // 60
    if mins < 60:
        return f"{mins}m ago"
    hrs = mins // 60
    return f"{hrs}h {mins % 60}m ago"


def _format_duration(seconds: float | int | None) -> str:
    if seconds is None or seconds < 0:
        return "—"
    sec = int(seconds)
    if sec < 60:
        return f"{sec}s"
    mins = sec // 60
    if mins < 60:
        return f"{mins}m"
    hrs, rem_m = divmod(mins, 60)
    if hrs < 24:
        return f"{hrs}h {rem_m}m"
    days, rem_h = divmod(hrs, 24)
    return f"{days}d {rem_h}h"


def _fmt_price(val: float | None, sym: str = "") -> str:
    if val is None:
        return "—"
    dec = PRICE_DECIMALS.get(sym, 2)
    return f"{float(val):,.{dec}f}"


def _safe_int(val, default: int) -> int:
    """Parse an int from untrusted query input, falling back on anything non-numeric."""
    try:
        return int(val)
    except (ValueError, TypeError):
        return default


def _get_lan_ip() -> str:
    """Return the machine's primary local network IP for phone access over Wi-Fi."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"


def _calc_trade_risk_and_rr(t: dict) -> tuple[float | None, float | None]:
    """Return (initial_risk_points, true_realized_rr) for a trade row.

    MonitorActor previously stored rr_ratio = profit / risk_points, where
    profit was scaled by lot_size (e.g. 0.01 or 0.03), making rr_ratio 30x-100x
    too small. Computing from entry_price, exit_price, and initial sl gives the
    exact R-multiple.
    """
    try:
        entry = float(t["entry_price"]) if t.get("entry_price") is not None else None
        sl    = float(t["sl"]) if t.get("sl") not in (None, "", 0, 0.0) else None
        if entry is None or sl is None:
            return None, None
        risk_pts = abs(entry - sl)
        if risk_pts <= 1e-9:
            return None, None

        direction = (t.get("direction") or "BUY").upper()
        sign = 1.0 if direction == "BUY" else -1.0

        if t.get("exit_price") is not None:
            exit_p = float(t["exit_price"])
            move_pts = sign * (exit_p - entry)
            return risk_pts, round(move_pts / risk_pts, 2)

        if t.get("profit") is not None and t.get("lot_size") not in (None, 0, 0.0):
            lot = float(t["lot_size"])
            return risk_pts, round(float(t["profit"]) / (risk_pts * lot), 2)

        return risk_pts, None
    except Exception:
        return None, None


# ── Live state & direct MT5 bridge ────────────────────────────────────────────

def _ensure_mt5() -> bool:
    """Initialize the local MetaTrader5 IPC connection (caller must hold _mt5_lock)."""
    global _mt5_initialized
    if not _HAS_MT5:
        return False
    if _mt5_initialized:
        return True
    try:
        if mt5.initialize():
            _mt5_initialized = True
            return True
    except Exception:
        pass
    return False


def _sync_mt5_closed_trades(force: bool = False) -> None:
    """Reconcile SQLite trades table with MT5 deal history so closed P&L and calendar are 100% accurate."""
    global _last_mt5_sync_ts
    now_mono = time.monotonic()
    if not force and (now_mono - _last_mt5_sync_ts) < 10.0:
        return
    if not _HAS_MT5 or not DB_PATH.exists():
        return

    with _mt5_lock:
        if not _ensure_mt5():
            return
        try:
            deals = mt5.history_deals_get(datetime(2025, 1, 1), datetime.now() + timedelta(days=2))
        except Exception:
            deals = None

    if not deals:
        return

    _last_mt5_sync_ts = now_mono

    # Find initial deposit timestamp of the active MT5 account
    balance_deals = [d for d in deals if getattr(d, "type", -1) == 2 and getattr(d, "time", 0) > 0]
    acct_start_iso = None
    if balance_deals:
        earliest_dep_utc = min(broker_to_utc(int(d.time)) for d in balance_deals)
        acct_start_iso = datetime.fromtimestamp(earliest_dep_utc, tz=timezone.utc).isoformat()

    by_pos: dict[str, list] = {}
    for d in deals:
        pid = getattr(d, "position_id", 0)
        if pid and pid > 0:
            by_pos.setdefault(str(pid), []).append(d)

    try:
        with _db() as conn:
            # Archive any legacy rows from previous demo accounts so active calendar/stats are clean
            if acct_start_iso:
                stale_cnt = conn.execute(
                    "SELECT COUNT(*) FROM trades WHERE open_time < ?", (acct_start_iso,)
                ).fetchone()[0]
                if stale_cnt and int(stale_cnt) > 0:
                    conn.execute(
                        "CREATE TABLE IF NOT EXISTS trades_legacy_archive AS SELECT * FROM trades WHERE 0"
                    )
                    conn.execute(
                        "INSERT INTO trades_legacy_archive SELECT * FROM trades WHERE open_time < ?",
                        (acct_start_iso,),
                    )
                    conn.execute("DELETE FROM trades WHERE open_time < ?", (acct_start_iso,))

            existing_rows = {
                str(r["ticket"]): dict(r)
                for r in conn.execute("SELECT * FROM trades WHERE ticket IS NOT NULL").fetchall()
            }

            for ticket, pdeals in by_pos.items():
                in_deals  = [d for d in pdeals if getattr(d, "entry", -1) == 0]
                out_deals = [d for d in pdeals if getattr(d, "entry", -1) in (1, 2, 3)]
                if not out_deals:
                    continue

                net_profit = round(
                    sum(float(d.profit) + float(d.swap) + float(d.commission) for d in out_deals), 2
                )
                last_out = max(out_deals, key=lambda x: x.time)
                first_in = min(in_deals, key=lambda x: x.time) if in_deals else last_out

                close_utc_ts = broker_to_utc(int(last_out.time))
                open_utc_ts  = broker_to_utc(int(first_in.time))
                close_iso = datetime.fromtimestamp(close_utc_ts, tz=timezone.utc).isoformat()
                open_iso  = datetime.fromtimestamp(open_utc_ts, tz=timezone.utc).isoformat()

                exit_px  = float(last_out.price)
                entry_px = float(first_in.price)
                lot_sz   = float(first_in.volume or last_out.volume)
                sym      = str(last_out.symbol or first_in.symbol)
                if in_deals:
                    direction = "BUY" if getattr(first_in, "type", 0) == 0 else "SELL"
                else:
                    direction = "SELL" if getattr(last_out, "type", 1) == 0 else "BUY"
                dur_sec = round(max(0.0, float(close_utc_ts - open_utc_ts)), 1)

                cmt = str(getattr(last_out, "comment", "") or "").lower()
                d_reason = getattr(last_out, "reason", -1)
                if d_reason == 5 or "[tp" in cmt:
                    mt5_reason = "TP"
                elif d_reason == 4 or "[sl" in cmt:
                    mt5_reason = "SL"
                else:
                    mt5_reason = "EMA"

                ex = existing_rows.get(ticket)
                if ex is None:
                    conn.execute(
                        "INSERT INTO trades "
                        "(ticket, symbol, direction, open_time, close_time, entry_price, exit_price, "
                        " lot_size, profit, exit_reason, duration_sec) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (ticket, sym, direction, open_iso, close_iso, entry_px, exit_px,
                         lot_sz, net_profit, mt5_reason, dur_sec),
                    )
                else:
                    cur_profit = ex.get("profit")
                    cur_close  = ex.get("close_time")
                    if cur_close is None or cur_profit is None or abs(float(cur_profit) - net_profit) > 0.05:
                        final_reason = mt5_reason
                        # "EMA" is only a guess here, so keep any reason the bot recorded.
                        if mt5_reason == "EMA" and ex.get("exit_reason"):
                            final_reason = ex["exit_reason"]
                        _, true_rr = _calc_trade_risk_and_rr({
                            "entry_price": ex.get("entry_price") or entry_px,
                            "exit_price": exit_px,
                            "sl": ex.get("sl"),
                            "direction": ex.get("direction") or direction,
                        })
                        conn.execute(
                            "UPDATE trades SET "
                            "close_time = COALESCE(close_time, ?), "
                            "exit_price = ?, "
                            "profit = ?, "
                            "exit_reason = ?, "
                            "rr_ratio = COALESCE(?, rr_ratio), "
                            "duration_sec = COALESCE(duration_sec, ?) "
                            "WHERE ticket = ?",
                            (close_iso, exit_px, net_profit, final_reason, true_rr, dur_sec, ticket),
                        )
            conn.commit()
    except Exception:
        pass


def _fmt_cal_pnl(pnl: float | None) -> str:
    if pnl is None:
        return ""
    sign = "+" if pnl > 0 else ""
    if abs(pnl) >= 100:
        return f"{sign}{pnl:,.0f}"
    return f"{sign}{pnl:,.1f}"


def _build_calendar_data(year: int | None = None, month: int | None = None) -> dict:
    """Build local-timezone monthly calendar rows and summary stats."""
    now_local = datetime.now()
    today_str = now_local.date().isoformat()
    try:
        cal_year = int(year) if year is not None else now_local.year
        cal_month = int(month) if month is not None else now_local.month
        if not (1 <= cal_month <= 12):
            cal_year, cal_month = now_local.year, now_local.month
    except Exception:
        cal_year, cal_month = now_local.year, now_local.month

    prev_month = cal_month - 1 if cal_month > 1 else 12
    prev_year  = cal_year if cal_month > 1 else cal_year - 1
    next_month = cal_month + 1 if cal_month < 12 else 1
    next_year  = cal_year if cal_month < 12 else cal_year + 1

    pnl_by_day: dict[str, dict] = {}
    for r in _q(
        "SELECT date(close_time, 'localtime') AS trade_date, "
        "COALESCE(SUM(profit), 0) AS day_pnl, "
        "COUNT(*) AS day_cnt, "
        "SUM(CASE WHEN profit > 0 THEN 1 ELSE 0 END) AS day_wins, "
        "SUM(CASE WHEN profit < 0 THEN 1 ELSE 0 END) AS day_losses "
        "FROM trades WHERE close_time IS NOT NULL AND profit IS NOT NULL "
        "GROUP BY date(close_time, 'localtime')"
    ):
        td = r.get("trade_date")
        if td:
            pnl_by_day[td] = {
                "pnl": round(float(r["day_pnl"] or 0.0), 2),
                "cnt": int(r["day_cnt"] or 0),
                "wins": int(r["day_wins"] or 0),
                "losses": int(r["day_losses"] or 0),
            }

    cal_rows = []
    month_total_pnl = 0.0
    month_trading_days = 0
    month_win_days = 0
    month_loss_days = 0
    month_total_trades = 0

    for week in monthcalendar(cal_year, cal_month):
        row = []
        for d in week:
            if d == 0:
                row.append({
                    "day": "",
                    "date_str": "",
                    "pnl": None,
                    "pnl_fmt": "",
                    "cnt": 0,
                    "wins": 0,
                    "losses": 0,
                    "is_today": False,
                    "cls": "empty",
                })
            else:
                ds = f"{cal_year:04d}-{cal_month:02d}-{d:02d}"
                is_today = (ds == today_str)
                info = pnl_by_day.get(ds)
                pnl = info["pnl"] if info else None
                cnt = info["cnt"] if info else 0
                wins = info["wins"] if info else 0
                losses = info["losses"] if info else 0
                if pnl is not None:
                    month_total_pnl += pnl
                    month_trading_days += 1
                    month_total_trades += cnt
                    if pnl > 0:
                        month_win_days += 1
                    elif pnl < 0:
                        month_loss_days += 1
                base_cls = (
                    "profit" if pnl is not None and pnl > 0 else
                    "loss"   if pnl is not None and pnl < 0 else
                    "flat"   if pnl is not None else ""
                )
                cls_parts = [c for c in (base_cls, "today" if is_today else "", "clickable" if cnt > 0 else "") if c]
                row.append({
                    "day": d,
                    "date_str": ds,
                    "pnl": pnl,
                    "pnl_fmt": _fmt_cal_pnl(pnl),
                    "cnt": cnt,
                    "wins": wins,
                    "losses": losses,
                    "is_today": is_today,
                    "cls": " ".join(cls_parts),
                })
        cal_rows.append(row)

    return {
        "cal_rows": cal_rows,
        "cal_year": cal_year,
        "cal_month": cal_month,
        "cal_month_name": month_name[cal_month],
        "prev_year": prev_year,
        "prev_month": prev_month,
        "next_year": next_year,
        "next_month": next_month,
        "month_total_pnl": round(month_total_pnl, 2),
        "month_trading_days": month_trading_days,
        "month_win_days": month_win_days,
        "month_loss_days": month_loss_days,
        "month_total_trades": month_total_trades,
    }


def _is_pid_alive(pid: int) -> bool:
    """Return True if an OS process with the given PID is currently running."""
    if pid <= 0:
        return False
    if os.name == "nt":
        try:
            import ctypes
            PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
            STILL_ACTIVE = 259
            handle = ctypes.windll.kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
            if not handle:
                return False
            try:
                exit_code = ctypes.c_ulong()
                ok = ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code))
                return bool(ok and exit_code.value == STILL_ACTIVE)
            finally:
                ctypes.windll.kernel32.CloseHandle(handle)
        except Exception:
            return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _is_bot_alive(bot_scan_dt: datetime | None) -> bool:
    """Check whether run_live.py / MonitorActor is actually running right now."""
    if PID_PATH.exists():
        try:
            pid = int(PID_PATH.read_text(encoding="utf-8").strip())
            return _is_pid_alive(pid)
        except Exception:
            pass
    # Fallback when PID file wasn't created yet: live_state.json updated within last 20 minutes
    if bot_scan_dt is not None:
        age = (datetime.now(timezone.utc) - bot_scan_dt).total_seconds()
        if age <= 1200:
            return True
    try:
        if STATE_PATH.exists() and (time.time() - STATE_PATH.stat().st_mtime) <= 1200:
            return True
    except Exception:
        pass
    return False


def _live() -> dict:
    """Read live_state.json and enrich/override with ground-truth MT5 positions, account & ticks."""
    try:
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    except Exception:
        state = {
            "balance": 0.0,
            "equity": 0.0,
            "open_positions": [],
            "market_quotes": {},
            "activity_feed": [],
            "last_scan_time": None,
            "mt5_connected": False,
        }

    # Preserve the bot's own last scan/heartbeat timestamp separately from MT5 direct polling
    state["bot_last_scan_time"] = state.get("last_scan_time")

    # Index bot-tracked positions by ticket (for internal trailed SL / metadata)
    bot_pos_by_ticket: dict[str, dict] = {}
    for bp in state.get("open_positions") or []:
        t_id = str(bp.get("ticket") or "")
        if t_id:
            bot_pos_by_ticket[t_id] = bp

    # Query ground-truth account, all open positions, and live ticks directly from MT5
    with _mt5_lock:
        if _ensure_mt5():
            try:
                acct = mt5.account_info()
                if acct is not None:
                    state["balance"] = round(float(acct.balance), 2)
                    state["equity"] = round(float(acct.equity), 2)
                    state["mt5_connected"] = True

                raw_positions = mt5.positions_get()
                if raw_positions is not None:
                    merged_pos = []
                    for mp in raw_positions:
                        t_id = str(mp.ticket)
                        sym = str(mp.symbol)
                        dec = PRICE_DECIMALS.get(sym, 2)
                        direction = "BUY" if mp.type == 0 else "SELL"
                        bp = bot_pos_by_ticket.get(t_id, {})

                        broker_sl = round(float(mp.sl), dec) if mp.sl and mp.sl > 0 else None
                        broker_tp = round(float(mp.tp), dec) if mp.tp and mp.tp > 0 else None
                        bot_sl = bp.get("sl")
                        bot_tp = bp.get("tp")

                        # Prefer tighter trailed SL from strategy if present
                        sl_val = broker_sl
                        if bot_sl is not None:
                            if sl_val is None:
                                sl_val = float(bot_sl)
                            elif direction == "BUY" and float(bot_sl) > sl_val:
                                sl_val = float(bot_sl)
                            elif direction == "SELL" and float(bot_sl) < sl_val:
                                sl_val = float(bot_sl)

                        tp_val = broker_tp if broker_tp is not None else (float(bot_tp) if bot_tp is not None else None)
                        swap_val = float(getattr(mp, "swap", 0.0) or 0.0)

                        merged_pos.append({
                            "ticket": t_id,
                            "symbol": sym,
                            "direction": direction,
                            "entry_price": round(float(mp.price_open), dec),
                            "current_price": round(float(mp.price_current), dec),
                            "volume": float(mp.volume),
                            "profit": round(float(mp.profit) + swap_val, 2),
                            "sl": round(sl_val, dec) if sl_val is not None else None,
                            "tp": round(tp_val, dec) if tp_val is not None else None,
                            "open_time_unix": int(broker_to_utc(int(mp.time))) if getattr(mp, "time", None) else None,
                        })
                    state["open_positions"] = merged_pos

                quotes = dict(state.get("market_quotes") or {})
                for sym in ("GOLD", "#USNDAQ100", "#USSPX500", "#Japan225", "WTI", "BITCOIN"):
                    tick = mt5.symbol_info_tick(sym)
                    if tick is not None and tick.bid > 0:
                        dec = PRICE_DECIMALS.get(sym, 2)
                        q_entry = dict(quotes.get(sym) or {"symbol": sym})
                        q_entry["bid"] = round(float(tick.bid), dec)
                        q_entry["ask"] = round(float(tick.ask), dec)
                        q_entry["spread"] = round(float(tick.ask - tick.bid), dec)
                        quotes[sym] = q_entry
                state["market_quotes"] = quotes
            except Exception:
                pass

    return state


def _enrich_positions(positions: list[dict]) -> list[dict]:
    """Enrich open positions with DB metadata (open_time, initial SL, EMA, ATR), R-multiples, and progress bars."""
    now_utc = datetime.now(timezone.utc)

    # Fetch open-trade metadata recorded by MonitorActor in SQLite
    db_open_map: dict[str, dict] = {}
    for row in _q(
        "SELECT ticket, open_time, sl, tp, fast_ema, slow_ema, atr_entry, mae, mfe "
        "FROM trades WHERE close_time IS NULL"
    ):
        if row.get("ticket"):
            db_open_map[str(row["ticket"])] = row

    enriched = []
    for p in positions:
        item = dict(p)
        ticket = str(item.get("ticket") or "")
        sym = item.get("symbol", "")
        decimals = PRICE_DECIMALS.get(sym, 2)
        item["decimals"] = decimals
        item["friendly_name"] = FRIENDLY_NAMES.get(sym, sym)
        item["tv_sym"] = TV_MAP.get(sym, sym)

        db_meta = db_open_map.get(ticket, {})
        if not db_meta and ticket:
            db_meta = _qone(
                "SELECT ticket, open_time, sl, tp, fast_ema, slow_ema, atr_entry, mae, mfe "
                "FROM trades WHERE ticket = ?",
                (ticket,),
            )

        try:
            entry = float(item.get("entry_price") or 0.0)
            cur   = float(item.get("current_price") or entry)
            vol   = float(item.get("volume") or 0.0)
            direction = (item.get("direction") or "BUY").upper()
            sign  = 1.0 if direction == "BUY" else -1.0

            # MT5's figure in account currency; price move × lots would ignore the
            # contract size and the exchange rate.
            profit = round(float(item.get("profit") or 0.0), 2)
            item["profit"] = profit

            move = sign * (cur - entry)
            item["move"] = round(move, decimals)
            item["move_pct"] = round((move / entry) * 100.0, 2) if entry > 0 else 0.0

            # Distinguish initial SL (from DB at trade open) vs live/trailed SL (from live_state.json)
            db_sl_raw = db_meta.get("sl")
            db_tp_raw = db_meta.get("tp")
            initial_sl = float(db_sl_raw) if db_sl_raw not in (None, "", 0, 0.0) else None

            raw_sl = item.get("sl") if item.get("sl") not in (None, "", 0, 0.0) else db_sl_raw
            raw_tp = item.get("tp") if item.get("tp") not in (None, "", 0, 0.0) else db_tp_raw
            sl = float(raw_sl) if raw_sl not in (None, "", 0, 0.0) else None
            tp = float(raw_tp) if raw_tp not in (None, "", 0, 0.0) else None
            item["sl"] = sl
            item["tp"] = tp

            # Detect if SL has been moved to Breakeven or Trailed into profit
            sl_locked = False
            if sl is not None and entry > 0:
                if direction == "BUY" and sl >= entry - 1e-7:
                    sl_locked = True
                elif direction == "SELL" and sl <= entry + 1e-7:
                    sl_locked = True
            item["sl_locked"] = sl_locked

            # Calculate initial risk points reliably (never divide by 0 when SL moves to breakeven)
            risk_pts = None
            if initial_sl is not None and abs(entry - initial_sl) > 1e-9:
                risk_pts = abs(entry - initial_sl)
            elif sl is not None and not sl_locked and abs(entry - sl) > 1e-9:
                risk_pts = abs(entry - sl)
            elif tp is not None and abs(tp - entry) > 1e-9:
                risk_pts = abs(tp - entry) / 2.0

            reward_pts = abs(tp - entry) if (tp is not None and abs(tp - entry) > 1e-9) else None
            item["live_r"] = round(move / risk_pts, 2) if risk_pts else None
            item["planned_rr"] = round(reward_pts / risk_pts, 2) if (risk_pts and reward_pts) else None

            # Hold duration from DB open_time or MT5 open_time_unix
            open_time_str = db_meta.get("open_time")
            open_dt = _parse_iso(open_time_str)
            if not open_dt and item.get("open_time_unix"):
                try:
                    open_dt = datetime.fromtimestamp(int(item["open_time_unix"]), tz=timezone.utc)
                except Exception:
                    open_dt = None
            if open_dt:
                hold_sec = max(0, int((now_utc - open_dt).total_seconds()))
                item["hold_str"] = _format_duration(hold_sec)
                item["open_time_short"] = open_dt.strftime("%H:%M UTC")
            else:
                item["hold_str"] = "Live"
                item["open_time_short"] = "—"

            # Entry EMA / ATR signals from DB
            fast_ema = db_meta.get("fast_ema")
            slow_ema = db_meta.get("slow_ema")
            atr_entry = db_meta.get("atr_entry")
            item["fast_ema"] = round(float(fast_ema), decimals) if fast_ema is not None else None
            item["slow_ema"] = round(float(slow_ema), decimals) if slow_ema is not None else None
            item["atr_entry"] = round(float(atr_entry), decimals) if atr_entry is not None else None
            item["atr_fmt"] = f"{item['atr_entry']:,.{decimals}f}" if item["atr_entry"] is not None else None
            if item["fast_ema"] is not None and item["slow_ema"] is not None:
                es = round(item["fast_ema"] - item["slow_ema"], decimals)
                item["ema_spread"] = es
                item["ema_spread_fmt"] = f"{'+' if es >= 0 else ''}{es:,.{decimals}f}"
            else:
                item["ema_spread"] = None
                item["ema_spread_fmt"] = None

            # Progress toward TP (0% at entry, 100% at TP)
            if tp is not None and tp != entry:
                tp_pct = (cur - entry) / (tp - entry) * 100.0
                item["tp_pct"] = round(max(0.0, min(100.0, tp_pct)), 0)
            else:
                item["tp_pct"] = 0.0

            # Position within total [Initial_SL .. TP] band (0% = SL, 100% = TP)
            track_sl = initial_sl if initial_sl is not None else sl
            if track_sl is not None and tp is not None and tp != track_sl:
                band_pos = (cur - track_sl) / (tp - track_sl) * 100.0
                entry_pos = (entry - track_sl) / (tp - track_sl) * 100.0
                item["band_pos"] = round(max(0.0, min(100.0, band_pos)), 1)
                item["entry_band_pos"] = round(max(0.0, min(100.0, entry_pos)), 1)
            else:
                item["band_pos"] = 50.0
                item["entry_band_pos"] = 50.0

            # Plain-English status hint
            if sl_locked:
                item["status_text"] = f"🔒 SL Locked at Breakeven+ ({int(item['tp_pct'])}% to TP)"
            elif item["tp_pct"] >= 75:
                item["status_text"] = f"🔥 Near Take Profit ({int(item['tp_pct'])}%)"
            elif profit > 0:
                item["status_text"] = f"✅ In Profit ({int(item['tp_pct'])}% to TP)"
            elif profit < 0:
                item["status_text"] = "⚠️ Pulling Back"
            else:
                item["status_text"] = "⏳ At Entry"

            item["entry_fmt"] = _fmt_price(entry, sym)
            item["cur_fmt"]   = _fmt_price(cur, sym)
            item["move_fmt"]  = f"{'+' if move > 0 else ''}{move:,.{decimals}f}"
            item["sl_fmt"]    = _fmt_price(sl, sym) if sl is not None else "None"
            item["tp_fmt"]    = _fmt_price(tp, sym) if tp is not None else "None"

        except Exception:
            item["profit"] = 0.0
            item["move"] = 0.0
            item["move_pct"] = 0.0
            item["sl_locked"] = False
            item["live_r"] = None
            item["planned_rr"] = None
            item["hold_str"] = "Live"
            item["open_time_short"] = "—"
            item["fast_ema"] = None
            item["slow_ema"] = None
            item["atr_entry"] = None
            item["atr_fmt"] = None
            item["ema_spread"] = None
            item["ema_spread_fmt"] = None
            item["tp_pct"] = 0.0
            item["band_pos"] = 50.0
            item["entry_band_pos"] = 50.0
            item["status_text"] = "—"
            item["entry_fmt"] = "—"
            item["cur_fmt"]   = "—"
            item["move_fmt"]  = "0.00"
            item["sl_fmt"]    = "None"
            item["tp_fmt"]    = "None"
        enriched.append(item)
    return enriched


def _compute_analytics() -> dict:
    """Compute all dashboard metrics, excursion analytics, exit breakdown, and session history."""
    _sync_mt5_closed_trades()
    live = _live()
    balance = float(live.get("balance") or 0.0)
    raw_equity = float(live.get("equity") or 0.0)
    mt5_ok = bool(live.get("mt5_connected", False))
    last_scan_raw = live.get("bot_last_scan_time") or live.get("last_scan_time")
    open_pos = _enrich_positions(live.get("open_positions", []))

    scan_dt = _parse_iso(last_scan_raw)
    now_utc = datetime.now(timezone.utc)
    if scan_dt:
        scan_age_sec = max(0, int((now_utc - scan_dt).total_seconds()))
        last_scan_display = scan_dt.strftime("%Y-%m-%d %H:%M:%S UTC")
        last_scan_human = _human_age(scan_age_sec)
    else:
        scan_age_sec = None
        last_scan_display = "—"
        last_scan_human = "No data"

    # Scan freshness status (M15 bars update every 15 mins = 900s, plus on startup/events)
    if scan_age_sec is None or scan_age_sec > 1800:
        scan_status_cls = "pill-red"
    elif scan_age_sec > 960:
        scan_status_cls = "pill-amber"
    else:
        scan_status_cls = "pill-green"

    # Sessions history & active session status
    # Verify the actual bot process / heartbeat is alive so a crashed session
    # from a previous day does not falsely report "Bot Running".
    sessions_raw = _q("SELECT id, start_time, end_time FROM sessions ORDER BY id DESC LIMIT 8")
    latest_session = sessions_raw[0] if sessions_raw else None
    bot_alive = _is_bot_alive(scan_dt)
    bot_running = bool(bot_alive and mt5_ok)
    session_uptime = "—"
    if bot_running and latest_session and latest_session.get("start_time"):
        st_dt = _parse_iso(latest_session["start_time"])
        if st_dt:
            session_uptime = _format_duration((now_utc - st_dt).total_seconds())

    sessions_list = []
    for idx, s in enumerate(sessions_raw):
        s_dt = _parse_iso(s.get("start_time"))
        e_dt = _parse_iso(s.get("end_time"))
        is_latest_open = (idx == 0 and s.get("end_time") is None and bot_running)
        is_orphaned    = (s.get("end_time") is None and not is_latest_open)

        if is_latest_open:
            dur_s = (now_utc - s_dt).total_seconds() if s_dt else None
            end_str = "Active Now"
            status_kind = "active"
        elif is_orphaned:
            # Bound duration by the next session's start_time if possible, or show —
            dur_s = None
            end_str = "Interrupted"
            status_kind = "interrupted"
        else:
            dur_s = (e_dt - s_dt).total_seconds() if (s_dt and e_dt and e_dt >= s_dt) else None
            end_str = e_dt.strftime("%b %d, %H:%M UTC") if e_dt else "—"
            status_kind = "ended"

        sessions_list.append({
            "id": s.get("id"),
            "start_str": s_dt.strftime("%b %d, %H:%M UTC") if s_dt else (s.get("start_time") or "—"),
            "end_str": end_str,
            "duration": _format_duration(dur_s),
            "status_kind": status_kind,
        })

    total_unrealized = round(sum(p["profit"] for p in open_pos), 2)
    if raw_equity and abs(raw_equity - balance) > 1e-4:
        equity = round(raw_equity, 2)
    else:
        equity = round(balance + total_unrealized, 2)

    closed_trades = _q(
        "SELECT ticket, symbol, direction, open_time, close_time, "
        "entry_price, exit_price, sl, tp, lot_size, profit, exit_reason, rr_ratio, "
        "fast_ema, slow_ema, atr_entry, mae, mfe, duration_sec "
        "FROM trades WHERE close_time IS NOT NULL AND profit IS NOT NULL "
        "ORDER BY close_time ASC"
    )

    total_trades = len(closed_trades)
    wins_list    = [t for t in closed_trades if (t["profit"] or 0) > 0]
    losses_list  = [t for t in closed_trades if (t["profit"] or 0) < 0]

    total_wins   = len(wins_list)
    total_losses = len(losses_list)
    win_rate     = round(total_wins / total_trades * 100.0, 1) if total_trades > 0 else 0.0

    gross_profit = round(sum(t["profit"] for t in wins_list), 2)
    gross_loss   = round(abs(sum(t["profit"] for t in losses_list)), 2)
    total_profit = round(sum(t["profit"] for t in closed_trades), 2)

    profit_factor = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (99.9 if gross_profit > 0 else 0.0)
    expectancy    = round(total_profit / total_trades, 2) if total_trades > 0 else 0.0
    avg_win       = round(gross_profit / total_wins, 2) if total_wins > 0 else 0.0
    avg_loss      = round(-gross_loss / total_losses, 2) if total_losses > 0 else 0.0
    payoff_ratio  = round(avg_win / abs(avg_loss), 2) if avg_loss < 0 else 0.0

    best_trade    = round(max((t["profit"] for t in closed_trades), default=0.0), 2)
    worst_trade   = round(min((t["profit"] for t in closed_trades), default=0.0), 2)

    # Hold time, True R-Multiple, and Scale-Invariant Excursion (MFE/MAE in R-units)
    hold_seconds = []
    rr_vals = []
    mae_r_vals = []
    mfe_r_vals = []
    win_mfe_captures = []

    for t in closed_trades:
        dur = t.get("duration_sec")
        if dur is not None and float(dur) >= 0:
            hold_seconds.append(float(dur))
        else:
            o_dt = _parse_iso(t.get("open_time"))
            c_dt = _parse_iso(t.get("close_time"))
            if o_dt and c_dt and c_dt >= o_dt:
                hold_seconds.append((c_dt - o_dt).total_seconds())

        risk_pts, true_rr = _calc_trade_risk_and_rr(t)
        if true_rr is not None:
            rr_vals.append(true_rr)

        if t.get("mae") is not None and risk_pts and risk_pts > 0:
            mae_r_vals.append(abs(float(t["mae"])) / risk_pts)
        if t.get("mfe") is not None:
            mfe_v = abs(float(t["mfe"]))
            if risk_pts and risk_pts > 0:
                mfe_r_vals.append(mfe_v / risk_pts)
            if (t.get("profit") or 0) > 0 and mfe_v > 0 and t.get("entry_price") and t.get("exit_price"):
                realized_pts = abs(float(t["exit_price"]) - float(t["entry_price"]))
                win_mfe_captures.append(min(100.0, (realized_pts / mfe_v) * 100.0))

    avg_hold_str = _format_duration(sum(hold_seconds) / len(hold_seconds)) if hold_seconds else "—"
    avg_rr       = round(sum(rr_vals) / len(rr_vals), 2) if rr_vals else 0.0
    avg_mae_r    = round(sum(mae_r_vals) / len(mae_r_vals), 2) if mae_r_vals else 0.0
    avg_mfe_r    = round(sum(mfe_r_vals) / len(mfe_r_vals), 2) if mfe_r_vals else 0.0
    mfe_mae_ratio = round(avg_mfe_r / avg_mae_r, 2) if avg_mae_r > 0 else 0.0
    edge_capture_pct = round(sum(win_mfe_captures) / len(win_mfe_captures), 1) if win_mfe_captures else 0.0

    # What spread and slippage took from the trades they were measured on
    costs = {c["ticket"]: c for c in _q("SELECT * FROM trade_costs")}
    measured = []
    for t in closed_trades:
        risk_pts, true_rr = _calc_trade_risk_and_rr(t)
        cost = cost_r(costs.get(t["ticket"], {}), risk_pts)
        if cost is not None and true_rr is not None:
            measured.append((cost, true_rr))
    cost_summary = None
    if measured:
        avg_cost, avg_net = (sum(v) / len(measured) for v in zip(*measured))
        cost_summary = {"n": len(measured), "cost": avg_cost, "net": avg_net,
                        "gross": avg_net + avg_cost}

    # Long vs Short performance
    long_trades  = [t for t in closed_trades if (t.get("direction") or "").upper() == "BUY"]
    short_trades = [t for t in closed_trades if (t.get("direction") or "").upper() == "SELL"]
    long_wins    = sum(1 for t in long_trades if (t["profit"] or 0) > 0)
    short_wins   = sum(1 for t in short_trades if (t["profit"] or 0) > 0)
    long_win_rate  = round(long_wins / len(long_trades) * 100.0, 1) if long_trades else 0.0
    short_win_rate = round(short_wins / len(short_trades) * 100.0, 1) if short_trades else 0.0
    long_pnl     = round(sum(t["profit"] for t in long_trades), 2)
    short_pnl    = round(sum(t["profit"] for t in short_trades), 2)

    # Exit reason breakdown (TP vs SL vs EMA vs Other)
    reason_labels = {
        "TP":       "🎯 Take Profit (TP)",
        "SL":       "🛡️ Stop Loss (SL)",
        "EMA":      "⚡ EMA Crossover",
        "SHUTDOWN": "⏹️ Bot Shutdown",
        "CLOSED":   "📌 Manual / Closed",
    }
    exit_breakdown = []
    for r in _q(
        "SELECT COALESCE(exit_reason, 'CLOSED') AS reason, COUNT(*) AS cnt, "
        "SUM(CASE WHEN profit > 0 THEN 1 ELSE 0 END) AS wins, "
        "SUM(profit) AS pnl "
        "FROM trades WHERE close_time IS NOT NULL AND profit IS NOT NULL "
        "GROUP BY COALESCE(exit_reason, 'CLOSED') ORDER BY cnt DESC"
    ):
        code = str(r["reason"] or "CLOSED").upper()
        cnt = int(r["cnt"] or 0)
        wins = int(r["wins"] or 0)
        exit_breakdown.append({
            "code": code,
            "label": reason_labels.get(code, code),
            "cnt": cnt,
            "pct_of_all": round(cnt / total_trades * 100.0, 1) if total_trades > 0 else 0.0,
            "win_rate": round(wins / cnt * 100.0, 1) if cnt > 0 else 0.0,
            "pnl": round(float(r["pnl"] or 0.0), 2),
        })

    # Streaks & Drawdown
    cum_pnl = 0.0
    peak_pnl = 0.0
    max_dd = 0.0
    cur_streak = 0
    max_win_streak = 0
    max_loss_streak = 0
    temp_win = 0
    temp_loss = 0

    for t in closed_trades:
        p = float(t["profit"] or 0.0)
        cum_pnl += p
        if cum_pnl > peak_pnl:
            peak_pnl = cum_pnl
        dd = peak_pnl - cum_pnl
        if dd > max_dd:
            max_dd = dd

        if p > 0:
            temp_win += 1
            temp_loss = 0
            cur_streak = temp_win
            if temp_win > max_win_streak:
                max_win_streak = temp_win
        elif p < 0:
            temp_loss += 1
            temp_win = 0
            cur_streak = -temp_loss
            if temp_loss > max_loss_streak:
                max_loss_streak = temp_loss

    max_dd = round(max_dd, 2)

    # Daily P&L series (local calendar dates matching the Monthly Calendar)
    daily_rows = _q(
        "SELECT date(close_time, 'localtime') AS d, COUNT(*) AS cnt, SUM(profit) AS pnl "
        "FROM trades WHERE close_time IS NOT NULL AND profit IS NOT NULL "
        "GROUP BY date(close_time, 'localtime') ORDER BY d ASC"
    )
    eq_labels, eq_cum, eq_daily, eq_dd = [], [], [], []
    running = 0.0
    running_peak = 0.0
    daily_pnls = []

    for r in daily_rows:
        dpnl = round(float(r["pnl"] or 0.0), 2)
        daily_pnls.append(dpnl)
        running = round(running + dpnl, 2)
        if running > running_peak:
            running_peak = running
        dd_val = round(running - running_peak, 2)
        eq_labels.append(r["d"])
        eq_cum.append(running)
        eq_daily.append(dpnl)
        eq_dd.append(dd_val)

    if len(daily_pnls) >= 2:
        mean_d = sum(daily_pnls) / len(daily_pnls)
        var_d = sum((x - mean_d) ** 2 for x in daily_pnls) / (len(daily_pnls) - 1)
        std_d = math.sqrt(var_d)
        sharpe = round((mean_d / std_d) * math.sqrt(252), 2) if std_d > 0 else 0.0
    else:
        sharpe = 0.0

    # Today's performance (local calendar date)
    today_local_str = date.today().isoformat()
    today_st = _qone(
        "SELECT COUNT(*) AS today_count, "
        "SUM(CASE WHEN profit > 0 THEN 1 ELSE 0 END) AS today_wins, "
        "SUM(profit) AS today_profit, "
        "MAX(profit) AS best_today, MIN(profit) AS worst_today "
        "FROM trades WHERE date(close_time, 'localtime') = ? AND profit IS NOT NULL",
        (today_local_str,),
    )
    today_count  = int(today_st.get("today_count") or 0)
    today_wins   = int(today_st.get("today_wins") or 0)
    today_profit = round(float(today_st.get("today_profit") or 0.0), 2)
    best_today   = round(float(today_st.get("best_today") or 0.0), 2)
    worst_today  = round(float(today_st.get("worst_today") or 0.0), 2)

    # Symbol performance breakdown
    sym_data = []
    for r in _q(
        "SELECT symbol, COUNT(*) AS total, "
        "SUM(CASE WHEN profit > 0 THEN 1 ELSE 0 END) AS wins, "
        "SUM(profit) AS net_pnl, AVG(mae) AS avg_mae, AVG(mfe) AS avg_mfe "
        "FROM trades WHERE close_time IS NOT NULL AND profit IS NOT NULL "
        "GROUP BY symbol ORDER BY net_pnl DESC"
    ):
        t = int(r["total"] or 0)
        w = int(r["wins"] or 0)
        sym = r["symbol"]
        dec = PRICE_DECIMALS.get(sym, 2)
        sym_data.append({
            "symbol": sym,
            "friendly_name": FRIENDLY_NAMES.get(sym, sym),
            "total": t,
            "wins": w,
            "losses": t - w,
            "rate": round(w / t * 100.0, 1) if t > 0 else 0.0,
            "net_pnl": round(float(r["net_pnl"] or 0.0), 2),
            "avg_mae": round(abs(float(r["avg_mae"])), dec) if r.get("avg_mae") is not None else None,
            "avg_mfe": round(abs(float(r["avg_mfe"])), dec) if r.get("avg_mfe") is not None else None,
            "decimals": dec,
        })

    # Live Market Scanner across all 6 watched instruments
    watched_syms = ("GOLD", "#USNDAQ100", "#USSPX500", "#Japan225", "WTI", "BITCOIN")
    raw_quotes = live.get("market_quotes") or {}
    open_cnt_map: dict[str, int] = {}
    open_px_map: dict[str, float] = {}
    for p in open_pos:
        s = p.get("symbol", "")
        open_cnt_map[s] = open_cnt_map.get(s, 0) + 1
        if p.get("current_price"):
            open_px_map[s] = float(p["current_price"])

    # Fallback indicator/price snapshot from most recent trade per symbol if before first bar
    latest_db_by_sym: dict[str, dict] = {}
    for r in _q(
        "SELECT symbol, entry_price, exit_price, fast_ema, slow_ema, atr_entry "
        "FROM trades WHERE symbol IS NOT NULL ORDER BY id DESC LIMIT 60"
    ):
        s = r.get("symbol")
        if s and s not in latest_db_by_sym:
            latest_db_by_sym[s] = r

    market_scanner = []
    for sym in watched_syms:
        dec = PRICE_DECIMALS.get(sym, 2)
        q = raw_quotes.get(sym, {})
        db_fb = latest_db_by_sym.get(sym, {})

        bid = q.get("bid") or open_px_map.get(sym) or db_fb.get("exit_price") or db_fb.get("entry_price")
        ask = q.get("ask")
        spread = q.get("spread")
        fast_ema = q.get("fast_ema") if q.get("fast_ema") is not None else db_fb.get("fast_ema")
        slow_ema = q.get("slow_ema") if q.get("slow_ema") is not None else db_fb.get("slow_ema")
        atr_v    = q.get("atr") if q.get("atr") is not None else db_fb.get("atr_entry")

        if fast_ema is not None and slow_ema is not None:
            ema_diff = float(fast_ema) - float(slow_ema)
            trend = "BULL" if ema_diff > 0 else "BEAR"
        else:
            ema_diff = None
            trend = q.get("trend", "WARMUP")

        market_scanner.append({
            "symbol": sym,
            "friendly_name": FRIENDLY_NAMES.get(sym, sym),
            "tv_sym": TV_MAP.get(sym, sym),
            "decimals": dec,
            "bid": float(bid) if bid is not None else None,
            "bid_fmt": _fmt_price(bid, sym) if bid is not None else "—",
            "ask_fmt": _fmt_price(ask, sym) if ask is not None else None,
            "spread_fmt": f"{float(spread):.{dec}f}" if spread is not None else None,
            "fast_fmt": _fmt_price(fast_ema, sym) if fast_ema is not None else "—",
            "slow_fmt": _fmt_price(slow_ema, sym) if slow_ema is not None else "—",
            "ema_diff_fmt": f"{'+' if ema_diff >= 0 else ''}{ema_diff:,.{dec}f}" if ema_diff is not None else "—",
            "atr_fmt": f"{float(atr_v):,.{dec}f}" if atr_v is not None else "—",
            "trend": trend,
            "open_cnt": open_cnt_map.get(sym, 0),
            "live_tick": q.get("bid") is not None,
        })

    # Live Bot Activity Feed (combines real-time in-memory feed + recent DB trade/session events)
    live_feed = list(live.get("activity_feed") or [])
    if len(live_feed) < 20:
        db_events = []
        for s in sessions_raw[:3]:
            if s.get("start_time"):
                st_iso = str(s["start_time"])
                db_events.append({
                    "ts": st_iso,
                    "time_short": st_iso[11:19] + " UTC" if len(st_iso) >= 19 else st_iso,
                    "kind": "SYSTEM",
                    "symbol": "",
                    "level": "INFO",
                    "message": f"Bot Session #{s['id']} started",
                })
        for tr in _q(
            "SELECT ticket, symbol, direction, open_time, close_time, entry_price, exit_price, profit, exit_reason, sl, lot_size "
            "FROM trades WHERE close_time IS NOT NULL ORDER BY close_time DESC LIMIT 12"
        ):
            c_iso = str(tr.get("close_time") or "")
            _, tr_rr = _calc_trade_risk_and_rr(tr)
            p_val = float(tr.get("profit") or 0.0)
            p_str = f"{'+' if p_val >= 0 else ''}{p_val:.2f}"
            rr_str = f" ({tr_rr:+.2f}R)" if tr_rr is not None else ""
            db_events.append({
                "ts": c_iso,
                "time_short": c_iso[11:19] + " UTC" if len(c_iso) >= 19 else c_iso,
                "kind": "TRADE",
                "symbol": tr.get("symbol") or "",
                "level": "INFO",
                "message": f"Closed {tr.get('direction','BUY')} {tr.get('symbol','')} (#{tr.get('ticket')}) via {tr.get('exit_reason','CLOSED')} · P&L {p_str}{rr_str}",
            })
        seen_msgs = {x.get("message") for x in live_feed}
        for ev in db_events:
            if ev["message"] not in seen_msgs:
                live_feed.append(ev)
        live_feed.sort(key=lambda x: str(x.get("ts") or ""), reverse=True)
        live_feed = live_feed[:40]

    return {
        "balance": balance,
        "equity": equity,
        "total_unrealized": total_unrealized,
        "mt5_ok": mt5_ok,
        "bot_running": bot_running,
        "session_uptime": session_uptime,
        "sessions_list": sessions_list,
        "restart_pending": FLAG_PATH.exists(),
        "last_scan": last_scan_display,
        "last_scan_human": last_scan_human,
        "scan_age_sec": scan_age_sec,
        "scan_status_cls": scan_status_cls,
        "open_pos": open_pos,
        "market_scanner": market_scanner,
        "live_feed": live_feed,
        "total_trades": total_trades,
        "total_wins": total_wins,
        "total_losses": total_losses,
        "win_rate": win_rate,
        "gross_profit": gross_profit,
        "gross_loss": gross_loss,
        "total_profit": total_profit,
        "profit_factor": profit_factor,
        "expectancy": expectancy,
        "avg_win": avg_win,
        "avg_loss": avg_loss,
        "payoff_ratio": payoff_ratio,
        "best_trade": best_trade,
        "worst_trade": worst_trade,
        "avg_hold_str": avg_hold_str,
        "avg_rr": avg_rr,
        "cost_summary": cost_summary,
        "avg_mae_r": avg_mae_r,
        "avg_mfe_r": avg_mfe_r,
        "mfe_mae_ratio": mfe_mae_ratio,
        "edge_capture_pct": edge_capture_pct,
        "long_count": len(long_trades),
        "short_count": len(short_trades),
        "long_win_rate": long_win_rate,
        "short_win_rate": short_win_rate,
        "long_pnl": long_pnl,
        "short_pnl": short_pnl,
        "exit_breakdown": exit_breakdown,
        "max_dd": max_dd,
        "cur_streak": cur_streak,
        "max_win_streak": max_win_streak,
        "max_loss_streak": max_loss_streak,
        "sharpe": sharpe,
        "today_count": today_count,
        "today_wins": today_wins,
        "today_profit": today_profit,
        "best_today": best_today,
        "worst_today": worst_today,
        "sym_data": sym_data,
        "eq_labels": eq_labels,
        "eq_cum": eq_cum,
        "eq_daily": eq_daily,
        "eq_dd": eq_dd,
    }


# ── Routes ────────────────────────────────────────────────────────────────────

@app.route("/debug")
def debug():
    import traceback
    out = {
        "db_exists": DB_PATH.exists(),
        "state_exists": STATE_PATH.exists(),
        "state": _live(),
    }
    try:
        out["sessions"] = _q("SELECT * FROM sessions ORDER BY id DESC LIMIT 5")
        out["trades"]   = _q("SELECT * FROM trades WHERE close_time IS NOT NULL ORDER BY id DESC LIMIT 5")
    except Exception:
        out["db_error"] = traceback.format_exc()
    return jsonify(out)


@app.route("/api/state")
def api_state():
    data = _compute_analytics()
    cal = _build_calendar_data()
    return jsonify({
        "balance": data["balance"],
        "equity": data["equity"],
        "total_unrealized": data["total_unrealized"],
        "mt5_connected": data["mt5_ok"],
        "bot_running": data["bot_running"],
        "session_uptime": data["session_uptime"],
        "restart_pending": data["restart_pending"],
        "last_scan_time": data["last_scan"],
        "last_scan_human": data["last_scan_human"],
        "scan_age_sec": data["scan_age_sec"],
        "scan_status_cls": data["scan_status_cls"],
        "open_positions": data["open_pos"],
        "market_scanner": data["market_scanner"],
        "live_feed": data["live_feed"],
        "today_profit": data["today_profit"],
        "today_count": data["today_count"],
        "best_today": data["best_today"],
        "total_profit": data["total_profit"],
        "profit_factor": data["profit_factor"],
        "expectancy": data["expectancy"],
        "win_rate": data["win_rate"],
        "total_wins": data["total_wins"],
        "total_losses": data["total_losses"],
        "total_trades": data["total_trades"],
        "avg_rr": data["avg_rr"],
        "avg_mfe_r": data["avg_mfe_r"],
        "avg_mae_r": data["avg_mae_r"],
        "mfe_mae_ratio": data["mfe_mae_ratio"],
        "edge_capture_pct": data["edge_capture_pct"],
        "calendar": cal,
    })


@app.route("/api/calendar")
def api_calendar():
    _sync_mt5_closed_trades()
    return jsonify(_build_calendar_data(request.args.get("year"), request.args.get("month")))


@app.route("/api/trades")
def api_trades():
    limit = min(_safe_int(request.args.get("limit", 100), 100), 1000)
    rows = _q(
        "SELECT * FROM trades WHERE close_time IS NOT NULL "
        "ORDER BY close_time DESC LIMIT ?",
        (limit,),
    )
    for r in rows:
        _, true_rr = _calc_trade_risk_and_rr(r)
        if true_rr is not None:
            r["rr_ratio"] = true_rr
    return jsonify(rows)


@app.route("/api/bars")
def api_bars():
    """Return live FxPro MT5 bars + EMA(20)/EMA(50) + live tick + active trade levels for a symbol."""
    symbol = request.args.get("symbol", "GOLD")
    tf_str = request.args.get("tf", "15")
    count = min(_safe_int(request.args.get("count", 120), 120), 250)
    dec = PRICE_DECIMALS.get(symbol, 2)

    tf_map = {}
    if _HAS_MT5:
        tf_map = {
            "1": mt5.TIMEFRAME_M1,
            "5": mt5.TIMEFRAME_M5,
            "15": mt5.TIMEFRAME_M15,
            "60": mt5.TIMEFRAME_H1,
            "240": mt5.TIMEFRAME_H4,
            "D": mt5.TIMEFRAME_D1,
        }

    bars_out = []
    ema20_out = []
    ema50_out = []
    bid_val = None
    ask_val = None
    spread_val = None
    positions_out = []

    with _mt5_lock:
        if _ensure_mt5():
            try:
                tf_const = tf_map.get(tf_str, mt5.TIMEFRAME_M15)
                # Fetch extra warmup bars so EMA20 and EMA50 are accurate from the first visible bar
                rates = mt5.copy_rates_from_pos(symbol, tf_const, 0, count + 60)
                if rates is not None and len(rates) > 0:
                    closes = [float(r["close"]) for r in rates]
                    k20 = 2.0 / 21.0
                    k50 = 2.0 / 51.0
                    e20 = closes[0]
                    e50 = closes[0]
                    e20_all = []
                    e50_all = []
                    for c in closes:
                        e20 = c * k20 + e20 * (1.0 - k20)
                        e50 = c * k50 + e50 * (1.0 - k50)
                        e20_all.append(round(e20, dec))
                        e50_all.append(round(e50, dec))

                    slice_rates = rates[-count:]
                    ema20_out = e20_all[-count:]
                    ema50_out = e50_all[-count:]
                    for r in slice_rates:
                        dt_lbl = datetime.fromtimestamp(
                            # Daily bars keep the broker's date
                            broker_to_utc(int(r["time"])) if tf_str != "D" else int(r["time"]),
                            tz=timezone.utc,
                        ).strftime(
                            "%m-%d %H:%M" if tf_str != "D" else "%Y-%m-%d"
                        )
                        bars_out.append({
                            "ts": int(broker_to_utc(int(r["time"]))),
                            "time": dt_lbl,
                            "open": round(float(r["open"]), dec),
                            "high": round(float(r["high"]), dec),
                            "low": round(float(r["low"]), dec),
                            "close": round(float(r["close"]), dec),
                        })

                tick = mt5.symbol_info_tick(symbol)
                if tick is not None and tick.bid > 0:
                    bid_val = round(float(tick.bid), dec)
                    ask_val = round(float(tick.ask), dec)
                    spread_val = round(float(tick.ask - tick.bid), dec)

                raw_pos = mt5.positions_get(symbol=symbol)
                if raw_pos is not None:
                    for mp in raw_pos:
                        positions_out.append({
                            "ticket": str(mp.ticket),
                            "direction": "BUY" if mp.type == 0 else "SELL",
                            "volume": float(mp.volume),
                            "entry": round(float(mp.price_open), dec),
                            "sl": round(float(mp.sl), dec) if mp.sl and mp.sl > 0 else None,
                            "tp": round(float(mp.tp), dec) if mp.tp and mp.tp > 0 else None,
                            "profit": round(float(mp.profit), 2),
                        })
            except Exception:
                pass

    return jsonify({
        "symbol": symbol,
        "friendly_name": FRIENDLY_NAMES.get(symbol, symbol),
        "decimals": dec,
        "tf": tf_str,
        "bid": bid_val,
        "ask": ask_val,
        "spread": spread_val,
        "bars": bars_out,
        "ema20": ema20_out,
        "ema50": ema50_out,
        "positions": positions_out,
    })


_TRADE_CHART_STEP = 900     # M15, the timeframe the bot trades
_TRADE_CHART_CONTEXT = 50   # bars shown before the entry and after the exit


def _mt5_trade_bars(symbol: str, start: float, end: float) -> list[dict]:
    """M15 bars between two UTC times from the MT5 terminal; empty if it cannot be read."""
    count = int((end - start) / _TRADE_CHART_STEP) + 1
    with _mt5_lock:
        if not _ensure_mt5():
            return []
        try:
            rates = mt5.copy_rates_from(
                symbol, mt5.TIMEFRAME_M15, int(utc_to_broker(end)), count
            )
        except Exception:
            rates = None
    return [
        {"time": int(broker_to_utc(int(r["time"])))}
        | {k: float(r[k]) for k in ("open", "high", "low", "close")}
        for r in (rates if rates is not None else ())
    ]


def _archived_trade_bars(symbol: str, start: float, end: float) -> list[dict]:
    """The same from the bars the bot saved itself in data/bars."""
    from export_training_data import load_archive  # needs pandas, which is slow to load
    bars = load_archive()
    if bars is None:
        return []
    bars = bars[
        (bars["symbol"] == symbol)
        & bars["bar_type"].str.contains("-15-MINUTE-", regex=False)
        & bars["opened"].between(start, end)
    ]
    out = bars[["open", "high", "low", "close"]].astype(float)
    out.insert(0, "time", bars["opened"].astype(int))
    return out.to_dict("records")


def _ema(values: list[float], period: int) -> list[float]:
    k = 2.0 / (period + 1)
    out = []
    for v in values:
        out.append(v * k + out[-1] * (1.0 - k) if out else v)
    return out


def _trade_chart(trade: dict) -> dict:
    """Bars around a closed trade, and the SL and TP in force at the end of each bar."""
    opened = _parse_iso(trade["open_time"]).timestamp()
    closed = _parse_iso(trade["close_time"]).timestamp()
    # Days, not bars, so that a weekend next to the trade does not hide everything.
    start, end = opened - 5 * 86400, closed + 4 * 86400

    def bar_at(bars: list[dict], ts: float) -> int | None:
        found = [i for i, b in enumerate(bars) if b["time"] <= ts < b["time"] + _TRADE_CHART_STEP]
        return found[0] if found else None

    for source in (_mt5_trade_bars, _archived_trade_bars):
        bars = source(trade["symbol"], start, end)
        first, last = bar_at(bars, opened), bar_at(bars, closed)
        if first is not None and last is not None:
            break
    else:
        return {"bars": []}

    closes = [b["close"] for b in bars]
    lo, hi = max(0, first - _TRADE_CHART_CONTEXT), last + _TRADE_CHART_CONTEXT + 1
    times = [b["time"] for b in bars[lo:hi]]

    levels = {"sl": trade["sl"], "tp": trade["tp"]}
    moves = list(trade["stop_moves"])
    lines: dict[str, list] = {"sl": [], "tp": []}
    # One bar longer if the trade opened and closed in the same bar, so there is a line.
    for b in bars[first:max(last, first + 1) + 1]:
        while moves and moves[0]["ts"] < b["time"] + _TRADE_CHART_STEP:
            move = moves.pop(0)
            levels = {"sl": move["sl"], "tp": move["tp"]}
        for name, line in lines.items():
            line.append({"time": b["time"]} | ({"value": levels[name]} if levels[name] else {}))

    return {
        "bars": bars[lo:hi],
        "ema20": [{"time": t, "value": v} for t, v in zip(times, _ema(closes, 20)[lo:hi])],
        "ema50": [{"time": t, "value": v} for t, v in zip(times, _ema(closes, 50)[lo:hi])],
        "entry_bar": bars[first]["time"],
        "exit_bar": bars[last]["time"],
        "sl_line": lines["sl"],
        "tp_line": lines["tp"],
    }


@app.route("/api/trades/<ticket>/chart")
def api_trade_chart(ticket: str):
    """Everything needed to draw one closed trade and to list what it cost."""
    trade = _qone("SELECT * FROM trades WHERE ticket = ? AND close_time IS NOT NULL", (ticket,))
    if not trade:
        return jsonify({"error": "This trade was not found, or it is still open"}), 404
    sym = trade["symbol"]
    risk_pts, true_rr = _calc_trade_risk_and_rr(trade)
    costs = _qone("SELECT * FROM trade_costs WHERE ticket = ?", (ticket,))
    trade["stop_moves"] = [
        m | {"ts": _parse_iso(m["moved_at"]).timestamp()}
        for m in _q("SELECT moved_at, sl, tp, source FROM stop_moves WHERE ticket = ? ORDER BY id",
                    (ticket,))
    ]
    return jsonify({
        "trade": trade | {
            "friendly_name": FRIENDLY_NAMES.get(sym, sym),
            "decimals": PRICE_DECIMALS.get(sym, 2),
            "true_rr": true_rr,
        },
        "costs": {c: costs.get(c) for c in COST_COLUMNS} | {"cost_r": cost_r(costs, risk_pts)},
        "chart": _trade_chart(trade),
    })


@app.route("/api/trades/csv")
def export_trades_csv():
    rows = _q(
        "SELECT ticket, symbol, direction, open_time, close_time, "
        "entry_price, exit_price, sl, tp, lot_size, profit, exit_reason, rr_ratio, "
        "fast_ema, slow_ema, atr_entry, mae, mfe, duration_sec "
        "FROM trades WHERE close_time IS NOT NULL "
        "ORDER BY close_time DESC"
    )
    costs = {c["ticket"]: c for c in _q("SELECT * FROM trade_costs")}
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        "ticket", "symbol", "direction", "open_time", "close_time",
        "entry_price", "exit_price", "sl", "tp", "lot_size",
        "profit", "exit_reason", "rr_ratio",
        "fast_ema", "slow_ema", "atr_entry", "mae", "mfe", "duration_sec",
        *COST_COLUMNS, "cost_r",
    ])
    for r in rows:
        risk_pts, true_rr = _calc_trade_risk_and_rr(r)
        cost = costs.get(r["ticket"], {})
        writer.writerow([
            r.get("ticket"), r.get("symbol"), r.get("direction"),
            r.get("open_time"), r.get("close_time"),
            r.get("entry_price"), r.get("exit_price"),
            r.get("sl"), r.get("tp"), r.get("lot_size"),
            r.get("profit"), r.get("exit_reason"),
            true_rr if true_rr is not None else r.get("rr_ratio"),
            r.get("fast_ema"), r.get("slow_ema"), r.get("atr_entry"),
            r.get("mae"), r.get("mfe"), r.get("duration_sec"),
            *(cost.get(c) for c in COST_COLUMNS), cost_r(cost, risk_pts),
        ])
    return Response(
        buf.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=newgold_trades.csv"},
    )


@app.route("/api/login", methods=["POST"])
def api_login():
    body = request.get_json(silent=True) or {}
    error = _check_password(str(body.get("password") or ""))
    if error:
        return jsonify({"ok": False, "error": error}), 403
    session["logged_in"] = True
    session.permanent = True
    return jsonify({"ok": True})


@app.route("/api/position/modify", methods=["POST"])
@_login_required
def api_position_modify():
    """Modify Stop Loss (SL) and/or Take Profit (TP) on an open MT5 position."""
    if not _HAS_MT5:
        return jsonify({"ok": False, "error": "MetaTrader5 package not available"}), 400
    body = request.get_json(silent=True) or {}
    ticket_str = str(body.get("ticket") or "").strip()
    if not ticket_str.isdigit():
        return jsonify({"ok": False, "error": f"Invalid position ticket: {ticket_str}"}), 400

    pos_ticket = int(ticket_str)
    raw_sl = body.get("sl")
    raw_tp = body.get("tp")

    with _mt5_lock:
        if not _ensure_mt5():
            return jsonify({"ok": False, "error": "MT5 terminal is not connected"}), 500
        positions = mt5.positions_get(ticket=pos_ticket)
        if not positions:
            return jsonify({"ok": False, "error": f"Position #{pos_ticket} is no longer open"}), 404
        mp = positions[0]
        sym = mp.symbol
        dec = PRICE_DECIMALS.get(sym, 2)

        try:
            new_sl = round(float(raw_sl), dec) if raw_sl not in (None, "", 0, "0") else 0.0
        except (ValueError, TypeError):
            new_sl = round(float(mp.sl), dec) if mp.sl else 0.0

        try:
            new_tp = round(float(raw_tp), dec) if raw_tp not in (None, "", 0, "0") else 0.0
        except (ValueError, TypeError):
            new_tp = round(float(mp.tp), dec) if mp.tp else 0.0

        req = {
            "action": mt5.TRADE_ACTION_SLTP,
            "symbol": sym,
            "position": pos_ticket,
            "sl": new_sl,
            "tp": new_tp,
        }
        res = mt5.order_send(req)
        if res is None:
            return jsonify({"ok": False, "error": f"MT5 order_send failed: {mt5.last_error()}"}), 500
        if res.retcode not in (mt5.TRADE_RETCODE_DONE, getattr(mt5, "TRADE_RETCODE_NO_CHANGES", 10025)):
            return jsonify({"ok": False, "error": f"MT5 rejected SL/TP ({res.retcode}): {res.comment}"}), 400

    # The trades table holds the STARTING levels, which every R figure is based on. The
    # bot saves this change in stop_moves; here only fill in a level the trade never had.
    try:
        with _db() as conn:
            conn.execute(
                "UPDATE trades SET sl=COALESCE(sl, ?), tp=COALESCE(tp, ?) WHERE ticket=?",
                (new_sl if new_sl > 0 else None, new_tp if new_tp > 0 else None, ticket_str),
            )
            conn.commit()
    except Exception:
        pass

    return jsonify({
        "ok": True,
        "ticket": ticket_str,
        "symbol": sym,
        "sl": new_sl if new_sl > 0 else None,
        "tp": new_tp if new_tp > 0 else None,
        "message": f"Updated #{ticket_str} ({sym}) · SL: {new_sl if new_sl > 0 else 'None'} · TP: {new_tp if new_tp > 0 else 'None'}",
    })


@app.route("/api/position/close", methods=["POST"])
@_login_required
def api_position_close():
    """Close an open MT5 position (full or partial volume) at market."""
    if not _HAS_MT5:
        return jsonify({"ok": False, "error": "MetaTrader5 package not available"}), 400
    body = request.get_json(silent=True) or {}
    ticket_str = str(body.get("ticket") or "").strip()
    if not ticket_str.isdigit():
        return jsonify({"ok": False, "error": f"Invalid position ticket: {ticket_str}"}), 400

    pos_ticket = int(ticket_str)
    req_vol = body.get("volume")

    with _mt5_lock:
        if not _ensure_mt5():
            return jsonify({"ok": False, "error": "MT5 terminal is not connected"}), 500
        positions = mt5.positions_get(ticket=pos_ticket)
        if not positions:
            return jsonify({"ok": False, "error": f"Position #{pos_ticket} is already closed"}), 404
        mp = positions[0]
        sym = mp.symbol
        cur_vol = float(mp.volume)
        try:
            close_vol = round(float(req_vol), 2) if req_vol is not None else cur_vol
        except (ValueError, TypeError):
            close_vol = cur_vol
        if close_vol <= 0 or close_vol > cur_vol:
            close_vol = cur_vol

        tick = mt5.symbol_info_tick(sym)
        if mp.type == 0:  # BUY position -> SELL to close
            close_type = mt5.ORDER_TYPE_SELL
            price = float(tick.bid) if tick and tick.bid > 0 else float(mp.price_current)
        else:             # SELL position -> BUY to close
            close_type = mt5.ORDER_TYPE_BUY
            price = float(tick.ask) if tick and tick.ask > 0 else float(mp.price_current)

        req = {
            "action": mt5.TRADE_ACTION_DEAL,
            "symbol": sym,
            "volume": close_vol,
            "type": close_type,
            "position": pos_ticket,
            "price": price,
            "deviation": 50,
            "comment": "dash-close",
            "type_time": mt5.ORDER_TIME_GTC,
            "type_filling": mt5.ORDER_FILLING_IOC,
        }
        res = mt5.order_send(req)
        if res is None:
            return jsonify({"ok": False, "error": f"MT5 order_send failed: {mt5.last_error()}"}), 500
        if res.retcode != mt5.TRADE_RETCODE_DONE:
            return jsonify({"ok": False, "error": f"MT5 close rejected ({res.retcode}): {res.comment}"}), 400
        fill_price = float(res.price or price)

    _sync_mt5_closed_trades(force=True)
    return jsonify({
        "ok": True,
        "ticket": ticket_str,
        "symbol": sym,
        "closed_volume": close_vol,
        "fill_price": fill_price,
        "message": f"Closed {close_vol} lots of #{ticket_str} ({sym}) @ {fill_price}",
    })


@app.route("/api/position/close_all", methods=["POST"])
@_login_required
def api_position_close_all():
    """Close all open MT5 positions (or filtered by WINNERS / LOSERS)."""
    if not _HAS_MT5:
        return jsonify({"ok": False, "error": "MetaTrader5 package not available"}), 400
    body = request.get_json(silent=True) or {}
    mode = str(body.get("filter") or "ALL").upper()

    closed_list = []
    errors = []
    with _mt5_lock:
        if not _ensure_mt5():
            return jsonify({"ok": False, "error": "MT5 terminal is not connected"}), 500
        positions = mt5.positions_get() or []
        for mp in positions:
            if mode == "WINNERS" and float(mp.profit) <= 0:
                continue
            if mode == "LOSERS" and float(mp.profit) >= 0:
                continue
            sym = mp.symbol
            tick = mt5.symbol_info_tick(sym)
            if mp.type == 0:
                close_type = mt5.ORDER_TYPE_SELL
                price = float(tick.bid) if tick and tick.bid > 0 else float(mp.price_current)
            else:
                close_type = mt5.ORDER_TYPE_BUY
                price = float(tick.ask) if tick and tick.ask > 0 else float(mp.price_current)
            req = {
                "action": mt5.TRADE_ACTION_DEAL,
                "symbol": sym,
                "volume": float(mp.volume),
                "type": close_type,
                "position": int(mp.ticket),
                "price": price,
                "deviation": 50,
                "comment": "dash-close-all",
                "type_time": mt5.ORDER_TIME_GTC,
                "type_filling": mt5.ORDER_FILLING_IOC,
            }
            res = mt5.order_send(req)
            if res is not None and res.retcode == mt5.TRADE_RETCODE_DONE:
                closed_list.append(str(mp.ticket))
            else:
                err_msg = f"#{mp.ticket}: {res.comment if res else mt5.last_error()}"
                errors.append(err_msg)

    _sync_mt5_closed_trades(force=True)
    return jsonify({
        "ok": len(errors) == 0,
        "closed_count": len(closed_list),
        "closed_tickets": closed_list,
        "errors": errors,
        "message": f"Closed {len(closed_list)} position(s)" + (f" ({len(errors)} failed)" if errors else ""),
    })


@app.route("/restart", methods=["POST"])
def restart():
    pwd = request.form.get("pwd") or request.form.get("password") or ""
    if _check_password(pwd):
        return redirect(url_for("index", restart_status="bad_pwd"))
    FLAG_PATH.parent.mkdir(parents=True, exist_ok=True)
    FLAG_PATH.touch()
    return redirect(url_for("index", restart_status="ok"))


@app.route("/")
def index():
    try:
        return _index()
    except Exception:
        import traceback
        return (
            f"<pre style='background:#0f172a;color:#ef4444;padding:24px;font-family:monospace'>"
            f"Dashboard error:\n{traceback.format_exc()}\n\n"
            f"<a href='/debug' style='color:#38bdf8'>→ Inspect /debug</a></pre>",
            500,
        )


# ── Main page builder ─────────────────────────────────────────────────────────

def _index():
    analytics = _compute_analytics()
    open_pos  = analytics["open_pos"]
    restart_status = request.args.get("restart_status", "")

    cal_data = _build_calendar_data(request.args.get("year"), request.args.get("month"))

    recent = _q(
        "SELECT ticket, symbol, direction, open_time, close_time, "
        "date(close_time, 'localtime') AS close_date_local, "
        "entry_price, exit_price, sl, tp, lot_size, profit, exit_reason, rr_ratio, "
        "fast_ema, slow_ema, atr_entry, mae, mfe, duration_sec "
        "FROM trades WHERE close_time IS NOT NULL "
        "ORDER BY close_time DESC LIMIT 100"
    )
    for r in recent:
        sym = r.get("symbol", "")
        dec = PRICE_DECIMALS.get(sym, 2)
        r["decimals"] = dec
        r["friendly_name"] = FRIENDLY_NAMES.get(sym, sym)
        r["entry_fmt"] = _fmt_price(r.get("entry_price"), sym)
        r["exit_fmt"]  = _fmt_price(r.get("exit_price"), sym) if r.get("exit_price") is not None else "—"

        risk_pts, true_rr = _calc_trade_risk_and_rr(r)
        r["true_rr"] = true_rr
        r["mfe_fmt"] = f"+{abs(float(r['mfe'])):,.{dec}f}" if r.get("mfe") is not None else None
        r["mae_fmt"] = f"-{abs(float(r['mae'])):,.{dec}f}" if r.get("mae") is not None else None
        r["mfe_r"]   = round(abs(float(r["mfe"])) / risk_pts, 1) if (r.get("mfe") is not None and risk_pts) else None
        r["mae_r"]   = round(abs(float(r["mae"])) / risk_pts, 1) if (r.get("mae") is not None and risk_pts) else None

        dur = r.get("duration_sec")
        if dur is not None and float(dur) >= 0:
            r["hold_str"] = _format_duration(float(dur))
        else:
            o_dt = _parse_iso(r.get("open_time"))
            c_dt = _parse_iso(r.get("close_time"))
            r["hold_str"] = _format_duration((c_dt - o_dt).total_seconds()) if (o_dt and c_dt and c_dt >= o_dt) else "—"

    open_by_sym: dict[str, int] = {}
    for p in open_pos:
        s = p.get("symbol", "UNKNOWN")
        open_by_sym[s] = open_by_sym.get(s, 0) + 1

    hist_syms = [r["symbol"] for r in _q("SELECT DISTINCT symbol FROM trades WHERE close_time IS NOT NULL ORDER BY symbol")]
    watchlist = ["GOLD", "#USNDAQ100", "#USSPX500", "#Japan225", "WTI", "BITCOIN"]
    all_syms  = list(dict.fromkeys(list(open_by_sym.keys()) + hist_syms + watchlist))

    default_sym = next(iter(open_by_sym), all_syms[0] if all_syms else "GOLD")
    tv_sym = TV_MAP.get(default_sym, default_sym)
    port = int(os.environ.get("PORT", 5000))
    phone_url = f"http://{_get_lan_ip()}:{port}"

    return render_template_string(
        _HTML,
        **analytics,
        **cal_data,
        phone_url=phone_url,
        restart_status=restart_status,
        recent=recent,
        tv_sym=tv_sym,
        _tv=TV_MAP,
        _friendly=FRIENDLY_NAMES,
        all_syms=all_syms,
        open_by_sym=open_by_sym,
        default_sym=default_sym,
        eq_labels_json=json.dumps(analytics["eq_labels"]),
        eq_cum_json=json.dumps(analytics["eq_cum"]),
        eq_daily_json=json.dumps(analytics["eq_daily"]),
        eq_dd_json=json.dumps(analytics["eq_dd"]),
        exit_json=json.dumps(analytics["exit_breakdown"]),
    )


# ── HTML Template ─────────────────────────────────────────────────────────────

_HTML = r"""<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="apple-mobile-web-app-title" content="Gold Bot">
<meta name="mobile-web-app-capable" content="yes">
<meta name="theme-color" content="#0b1120" id="metaThemeColor">
<link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>🪙</text></svg>">
<link rel="apple-touch-icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><rect width='100' height='100' rx='22' fill='%23ea580c'/><text x='50%' y='54%' dominant-baseline='middle' text-anchor='middle' font-size='64'>🪙</text></svg>">
<title>Gold Bot — Easy Trading Dashboard</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;600;700&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4/dist/chart.umd.min.js"></script>
<script src="https://unpkg.com/lightweight-charts@4.2.0/dist/lightweight-charts.standalone.production.js"></script>
<style>
/* ── Dark & Light Theme Variables ── */
:root, [data-theme="dark"] {
  --bg: #0b1120;
  --card: #151f32;
  --card-alt: #1e293b;
  --card-hover: #243247;
  --border: #2e3f59;
  --text: #f8fafc;
  --text-sub: #cbd5e1;
  --text-muted: #94a3b8;
  --green: #22c55e;
  --green-bg: rgba(34, 197, 94, 0.14);
  --green-border: rgba(34, 197, 94, 0.38);
  --red: #ef4444;
  --red-bg: rgba(239, 68, 68, 0.14);
  --red-border: rgba(239, 68, 68, 0.38);
  --blue: #38bdf8;
  --blue-bg: rgba(56, 189, 248, 0.14);
  --blue-border: rgba(56, 189, 248, 0.38);
  --amber: #f59e0b;
  --amber-bg: rgba(245, 158, 11, 0.14);
  --amber-border: rgba(245, 158, 11, 0.38);
  --purple: #a855f7;
  --purple-bg: rgba(168, 85, 247, 0.14);
  --shadow: 0 6px 24px rgba(0, 0, 0, 0.28);
}

[data-theme="light"] {
  --bg: #f1f5f9;
  --card: #ffffff;
  --card-alt: #f8fafc;
  --card-hover: #f1f5f9;
  --border: #cbd5e1;
  --text: #0f172a;
  --text-sub: #334155;
  --text-muted: #64748b;
  --green: #16a34a;
  --green-bg: rgba(22, 163, 74, 0.10);
  --green-border: rgba(22, 163, 74, 0.32);
  --red: #dc2626;
  --red-bg: rgba(220, 38, 38, 0.10);
  --red-border: rgba(220, 38, 38, 0.32);
  --blue: #0284c7;
  --blue-bg: rgba(2, 132, 199, 0.10);
  --blue-border: rgba(2, 132, 199, 0.32);
  --amber: #d97706;
  --amber-bg: rgba(217, 119, 6, 0.10);
  --amber-border: rgba(217, 119, 6, 0.32);
  --purple: #7e22ce;
  --purple-bg: rgba(126, 34, 206, 0.10);
  --shadow: 0 4px 18px rgba(15, 23, 42, 0.06);
}

* { box-sizing: border-box; margin: 0; padding: 0; }
body {
  font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
  background: var(--bg);
  color: var(--text);
  font-size: 15px;
  line-height: 1.5;
  min-height: 100vh;
  transition: background 0.2s, color 0.2s;
}
a { color: var(--blue); text-decoration: none; }
.num { font-variant-numeric: tabular-nums; font-family: 'JetBrains Mono', 'Plus Jakarta Sans', monospace; }

/* ── Header Bar ── */
.header {
  background: var(--card);
  border-bottom: 1px solid var(--border);
  padding: 14px 28px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  position: sticky;
  top: 0;
  z-index: 100;
  box-shadow: var(--shadow);
  gap: 14px;
  flex-wrap: wrap;
}
.brand { display: flex; align-items: center; gap: 14px; }
.brand-icon {
  width: 44px; height: 44px;
  border-radius: 12px;
  background: linear-gradient(135deg, #f59e0b, #ea580c);
  display: flex; align-items: center; justify-content: center;
  font-size: 22px;
  box-shadow: 0 4px 12px rgba(245, 158, 11, 0.35);
}
.brand-title { font-size: 19px; font-weight: 800; letter-spacing: -0.02em; }
.brand-sub { font-size: 12.5px; color: var(--text-muted); font-weight: 600; }

.status-bar { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.status-pill {
  display: inline-flex; align-items: center; gap: 8px;
  padding: 7px 13px; border-radius: 999px;
  font-size: 12.5px; font-weight: 700;
  border: 1px solid var(--border);
  background: var(--card-alt);
}
.pill-green { background: var(--green-bg); color: var(--green); border-color: var(--green-border); }
.pill-red   { background: var(--red-bg);   color: var(--red);   border-color: var(--red-border); }
.pill-amber { background: var(--amber-bg); color: var(--amber); border-color: var(--amber-border); }

.dot {
  width: 8px; height: 8px; border-radius: 50%;
  background: currentColor;
  animation: pulse 2s infinite;
}
@keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.35; } }

.btn {
  display: inline-flex; align-items: center; gap: 6px;
  padding: 8px 14px; border-radius: 10px;
  font-size: 13px; font-weight: 700; font-family: inherit;
  border: 1px solid var(--border);
  background: var(--card-alt); color: var(--text);
  cursor: pointer; transition: 0.15s;
}
.btn:hover { border-color: var(--blue); background: var(--card-hover); transform: translateY(-1px); }
.btn-restart { background: var(--amber-bg); color: var(--amber); border-color: var(--amber-border); }
.btn-restart:hover { border-color: var(--amber); }

/* ── Toast Alert Banner ── */
.toast-banner {
  padding: 14px 20px; border-radius: 12px; margin-bottom: 20px;
  display: flex; align-items: center; justify-content: space-between;
  font-weight: 700; font-size: 14px;
}
.toast-ok  { background: var(--green-bg); color: var(--green); border: 1px solid var(--green-border); }
.toast-err { background: var(--red-bg);   color: var(--red);   border: 1px solid var(--red-border); }

/* ── Main Layout ── */
.main { max-width: 1480px; margin: 0 auto; padding: 26px 28px 56px; }
.section-header {
  display: flex; align-items: center; justify-content: space-between;
  margin: 32px 0 14px; flex-wrap: wrap; gap: 12px;
}
.section-header:first-child { margin-top: 0; }
.section-title { font-size: 18px; font-weight: 800; display: flex; align-items: center; gap: 10px; }
.section-sub { font-size: 13px; color: var(--text-muted); font-weight: 500; margin-top: 2px; }

/* ── 4 Big Hero KPI Cards ── */
.hero-grid {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 18px;
}
.card {
  background: var(--card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 22px;
  box-shadow: var(--shadow);
}
.hero-label {
  font-size: 12.5px; font-weight: 700; color: var(--text-muted);
  text-transform: uppercase; letter-spacing: 0.05em;
  margin-bottom: 8px;
}
.hero-value {
  font-size: 32px; font-weight: 800; line-height: 1.15;
  margin-bottom: 12px; letter-spacing: -0.02em;
}
.hero-footer {
  font-size: 13px; color: var(--text-sub); font-weight: 500;
  display: flex; align-items: center; justify-content: space-between;
  padding-top: 12px; border-top: 1px solid var(--border);
  gap: 8px; flex-wrap: wrap;
}

/* ── Colors ── */
.green  { color: var(--green) !important; }
.red    { color: var(--red) !important; }
.blue   { color: var(--blue) !important; }
.amber  { color: var(--amber) !important; }
.purple { color: var(--purple) !important; }
.muted  { color: var(--text-muted) !important; }

/* ── Enriched Open Position Cards ── */
.pos-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(350px, 1fr));
  gap: 18px;
}
.pos-card {
  background: var(--card);
  border: 2px solid var(--border);
  border-radius: 16px;
  padding: 20px;
  box-shadow: var(--shadow);
  cursor: pointer;
  transition: transform 0.15s, border-color 0.15s, background 0.15s;
}
.pos-card:hover {
  transform: translateY(-2px);
  border-color: var(--blue);
}
.pos-top {
  display: flex; align-items: flex-start; justify-content: space-between;
  margin-bottom: 14px; gap: 10px;
}
.pos-sym { font-size: 18px; font-weight: 800; display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
.pos-name { font-size: 12.5px; color: var(--text-muted); margin-top: 3px; font-weight: 500; }
.pos-pnl { font-size: 24px; font-weight: 800; text-align: right; line-height: 1.1; }
.pos-pnl-lbl { font-size: 11px; color: var(--text-muted); text-transform: uppercase; font-weight: 700; text-align: right; margin-top: 2px; }

.side-badge {
  display: inline-block; padding: 3px 9px; border-radius: 7px;
  font-size: 11.5px; font-weight: 800;
}
.side-buy  { background: var(--green-bg); color: var(--green); border: 1px solid var(--green-border); }
.side-sell { background: var(--red-bg);   color: var(--red);   border: 1px solid var(--red-border); }

/* Enriched metadata chips on Open Position Card */
.pos-meta-strip {
  display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 12px;
}
.meta-chip {
  font-size: 11.5px; font-weight: 700; padding: 3px 9px;
  border-radius: 7px; background: var(--card-alt);
  border: 1px solid var(--border); color: var(--text-sub);
}
.meta-chip-r-pos { background: var(--green-bg); color: var(--green); border-color: var(--green-border); }
.meta-chip-r-neg { background: var(--red-bg); color: var(--red); border-color: var(--red-border); }
.meta-chip-blue  { background: var(--blue-bg); color: var(--blue); border-color: var(--blue-border); }

.pos-prices {
  display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 8px;
  background: var(--card-alt); border-radius: 12px; padding: 11px 13px;
  margin-bottom: 14px; border: 1px solid var(--border);
}
.price-box-lbl { font-size: 10.5px; color: var(--text-muted); font-weight: 700; text-transform: uppercase; }
.price-box-val { font-size: 14.5px; font-weight: 700; margin-top: 2px; }

/* Easy SL -> Entry -> TP Progress Bar */
.tp-bar-wrap { margin-top: 4px; }
.tp-bar-labels {
  display: flex; justify-content: space-between;
  font-size: 12px; font-weight: 700; margin-bottom: 6px;
}
.tp-track {
  position: relative; height: 10px; border-radius: 999px;
  background: linear-gradient(90deg, rgba(239,68,68,0.32) 0%, rgba(148,163,184,0.22) 50%, rgba(34,197,94,0.32) 100%);
}
.tp-entry-line {
  position: absolute; top: -3px; bottom: -3px; width: 3px;
  background: var(--text-muted); border-radius: 2px;
}
.tp-dot {
  position: absolute; top: 50%; width: 16px; height: 16px;
  border-radius: 50%; transform: translate(-50%, -50%);
  border: 3px solid var(--card);
  box-shadow: 0 0 8px rgba(0,0,0,0.45);
}
.tp-limits {
  display: flex; justify-content: space-between;
  font-size: 11.5px; color: var(--text-muted); margin-top: 6px; font-weight: 700;
}
.pos-actions {
  display: flex; gap: 7px; margin-top: 12px; padding-top: 11px;
  border-top: 1px solid var(--border); flex-wrap: wrap;
}
.pos-act-btn {
  flex: 1; min-width: 90px; display: inline-flex; align-items: center; justify-content: center;
  gap: 5px; padding: 7px 10px; border-radius: 9px; font-size: 12px; font-weight: 800;
  font-family: inherit; cursor: pointer; border: 1px solid var(--border);
  background: var(--card-alt); color: var(--text); transition: 0.15s;
}
.pos-act-btn:hover { border-color: var(--blue); color: var(--blue); }
.pos-act-btn.act-be { background: var(--blue-bg); color: var(--blue); border-color: var(--blue-border); }
.pos-act-btn.act-close { background: var(--red-bg); color: var(--red); border-color: var(--red-border); }
.pos-act-btn.act-close:hover { background: var(--red); color: #fff; }

.dash-toast {
  position: fixed; bottom: 26px; right: 26px; z-index: 400;
  background: var(--card); color: var(--text); border: 2px solid var(--blue);
  border-radius: 12px; padding: 12px 18px; font-size: 13.5px; font-weight: 700;
  box-shadow: var(--shadow); display: none; align-items: center; gap: 8px;
}
.dash-toast.show { display: inline-flex; }

/* ── Grid Layouts ── */
.grid-2 { display: grid; grid-template-columns: 1.35fr 1fr; gap: 20px; }
.grid-equal { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }
.grid-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 18px; }

/* ── Buttons / Tabs ── */
.pill-tabs {
  display: inline-flex; gap: 5px; background: var(--card-alt);
  padding: 4px; border-radius: 11px; border: 1px solid var(--border);
  flex-wrap: wrap;
}
.pill-tab {
  border: none; background: transparent; color: var(--text-muted);
  padding: 6px 13px; border-radius: 8px;
  font-size: 12.5px; font-weight: 700; cursor: pointer; font-family: inherit;
  transition: 0.15s;
}
.pill-tab:hover { color: var(--text); }
.pill-tab.active { background: var(--blue-bg); color: var(--blue); }

.sym-btn {
  display: inline-flex; align-items: center; gap: 8px;
  padding: 9px 15px; border-radius: 11px;
  font-size: 13.5px; font-weight: 700; font-family: inherit;
  border: 2px solid var(--border); background: var(--card-alt); color: var(--text);
  cursor: pointer; transition: 0.15s;
}
.sym-btn:hover { border-color: var(--blue); }
.sym-btn.active { background: var(--blue-bg); color: var(--blue); border-color: var(--blue); }
.open-badge {
  background: var(--green); color: #fff;
  font-size: 11px; font-weight: 800; padding: 2px 7px; border-radius: 999px;
}

/* ── Filter Input & Select ── */
.filter-input {
  background: var(--card-alt); color: var(--text);
  border: 1px solid var(--border); border-radius: 10px;
  padding: 7px 12px; font-size: 13px; font-family: inherit; font-weight: 600;
  outline: none;
}
.filter-input:focus { border-color: var(--blue); }

/* ── Monthly Calendar ── */
.cal-table { width: 100%; table-layout: fixed; border-collapse: separate; border-spacing: 5px; }
.cal-table th {
  font-size: 11.5px; font-weight: 700; color: var(--text-muted);
  padding-bottom: 4px; text-align: center;
}
.cal-cell {
  height: 64px; border-radius: 10px; padding: 5px 6px;
  background: var(--card-alt); border: 1px solid var(--border);
  vertical-align: top; overflow: hidden; position: relative;
  transition: transform 0.12s, border-color 0.12s, box-shadow 0.12s;
}
.cal-cell.empty { background: transparent; border-color: transparent; }
.cal-cell.profit { background: var(--green-bg); border-color: var(--green-border); }
.cal-cell.loss   { background: var(--red-bg);   border-color: var(--red-border); }
.cal-cell.flat   { background: var(--amber-bg); border-color: var(--amber-border); }
.cal-cell.today  { border: 2px solid var(--blue); box-shadow: 0 0 0 2px var(--blue-bg); }
.cal-cell.clickable { cursor: pointer; }
.cal-cell.clickable:hover { transform: translateY(-1px); border-color: var(--blue); }
.cal-cell.selected-day { outline: 2px solid var(--blue); outline-offset: 1px; }
.cal-day {
  font-size: 11.5px; font-weight: 700; color: var(--text-sub);
  display: flex; justify-content: space-between; align-items: center; gap: 2px;
}
.cal-today-tag {
  font-size: 8.5px; font-weight: 800; color: var(--blue);
  background: var(--blue-bg); padding: 1px 4px; border-radius: 4px;
}
.cal-cnt { font-size: 10px; color: var(--text-muted); font-weight: 700; }
.cal-pnl {
  font-size: 12px; font-weight: 800; margin-top: 4px;
  text-align: right; white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
}
.cal-wl {
  font-size: 9.5px; color: var(--text-muted); font-weight: 600;
  text-align: right; margin-top: 1px; white-space: nowrap;
}

/* ── Excursion & Exit Diagnostics ── */
.exit-layout {
  display: grid; grid-template-columns: 150px 1fr; gap: 18px; align-items: center;
}
.excursion-grid {
  display: grid; grid-template-columns: 1fr 1fr; gap: 12px;
}
.excursion-box {
  background: var(--card-alt); border: 1px solid var(--border);
  border-radius: 12px; padding: 14px 16px;
}
.reason-badge {
  display: inline-block; padding: 3px 9px; border-radius: 6px;
  font-size: 11.5px; font-weight: 800;
}
.reason-TP { background: var(--green-bg); color: var(--green); border: 1px solid var(--green-border); }
.reason-SL { background: var(--red-bg); color: var(--red); border: 1px solid var(--red-border); }
.reason-EMA { background: var(--blue-bg); color: var(--blue); border: 1px solid var(--blue-border); }
.reason-OTHER { background: var(--amber-bg); color: var(--amber); border: 1px solid var(--amber-border); }

/* ── TradingView Container & Filter Bar ── */
.tv-chart-box {
  width: 100%; height: 460px; border-radius: 12px; overflow: hidden; border: 1px solid var(--border);
}
.sym-buttons-bar {
  display: flex; gap: 10px; flex-wrap: wrap; margin-bottom: 16px;
}
.filter-bar {
  display: flex; gap: 8px; flex-wrap: wrap; align-items: center;
}

/* ── Live Market Scanner & Bot Activity Stream ── */
.scanner-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 10px;
}
.scanner-card {
  background: var(--card-alt);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 12px 14px;
  cursor: pointer;
  transition: border-color 0.15s, transform 0.15s;
}
.scanner-card:hover {
  border-color: var(--blue);
  transform: translateY(-1px);
}
.scanner-top {
  display: flex; align-items: center; justify-content: space-between;
  gap: 6px; margin-bottom: 6px;
}
.scanner-sym { font-size: 14px; font-weight: 800; }
.scanner-price { font-size: 16px; font-weight: 800; color: var(--blue); }
.scanner-meta {
  display: flex; flex-wrap: wrap; justify-content: space-between;
  gap: 4px 8px; font-size: 11.5px; color: var(--text-muted);
  padding-top: 6px; border-top: 1px solid var(--border);
}
.trend-pill {
  display: inline-flex; align-items: center; gap: 4px;
  padding: 2px 7px; border-radius: 6px; font-size: 10.5px; font-weight: 800;
}
.trend-BULL { background: var(--green-bg); color: var(--green); border: 1px solid var(--green-border); }
.trend-BEAR { background: var(--red-bg); color: var(--red); border: 1px solid var(--red-border); }
.trend-WARMUP { background: var(--amber-bg); color: var(--amber); border: 1px solid var(--amber-border); }

.feed-list {
  max-height: 365px;
  overflow-y: auto;
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding-right: 4px;
}
.feed-item {
  background: var(--card-alt);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 10px 12px;
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 10px;
  font-size: 13px;
}
.feed-kind {
  display: inline-block; padding: 2px 7px; border-radius: 5px;
  font-size: 10.5px; font-weight: 800; margin-right: 6px;
}
.kind-TRADE  { background: var(--green-bg); color: var(--green); border: 1px solid var(--green-border); }
.kind-SIGNAL { background: var(--blue-bg); color: var(--blue); border: 1px solid var(--blue-border); }
.kind-TRAIL  { background: var(--purple-bg); color: var(--purple); border: 1px solid var(--border); }
.kind-BAR    { background: var(--card); color: var(--text-sub); border: 1px solid var(--border); }
.kind-WARMUP, .kind-SYSTEM { background: var(--amber-bg); color: var(--amber); border: 1px solid var(--amber-border); }

/* ── Tables ── */
.table-wrap { overflow-x: auto; -webkit-overflow-scrolling: touch; }
table.clean-table { width: 100%; border-collapse: collapse; font-size: 14px; }
table.clean-table th {
  background: var(--card-alt); color: var(--text-muted);
  font-size: 11.5px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em;
  padding: 13px 15px; text-align: left; border-bottom: 1px solid var(--border);
}
table.clean-table td {
  padding: 13px 15px; border-bottom: 1px solid var(--border);
  white-space: nowrap;
}
table.clean-table tbody tr:hover td { background: var(--card-alt); }

/* ── Symbol Win Rate Bars ── */
.sym-row {
  display: flex; align-items: center; gap: 14px;
  padding: 11px 0; border-bottom: 1px solid var(--border);
  flex-wrap: wrap;
}
.sym-row:last-child { border-bottom: none; }
.sym-row-name { width: 170px; font-weight: 800; }
.sym-bar-track {
  flex: 1; min-width: 100px; height: 10px; background: var(--card-alt);
  border-radius: 999px; overflow: hidden;
}
.sym-bar-fill {
  height: 100%; border-radius: 999px;
  background: linear-gradient(90deg, var(--blue), var(--green));
}
.sym-row-rate { width: 65px; text-align: right; font-weight: 800; }
.sym-row-wl { width: 85px; text-align: right; font-size: 13px; }
.sym-row-exc { width: 160px; text-align: right; font-size: 12px; }
.sym-row-pnl { width: 90px; text-align: right; font-weight: 800; }

/* ── Collapsible Extra Stats ── */
details.more-stats {
  margin-top: 26px;
  background: var(--card);
  border: 1px solid var(--border);
  border-radius: 16px;
  padding: 18px 24px;
  box-shadow: var(--shadow);
}
details.more-stats summary {
  font-size: 16px; font-weight: 800; cursor: pointer;
  color: var(--text); list-style: none;
  display: flex; align-items: center; justify-content: space-between;
  gap: 10px;
}
.stats-mini-grid {
  display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
  gap: 14px; margin-top: 18px;
}
.stat-mini {
  background: var(--card-alt); border: 1px solid var(--border);
  border-radius: 12px; padding: 14px;
}
.stat-mini-lbl { font-size: 12px; color: var(--text-muted); font-weight: 600; }
.stat-mini-val { font-size: 19px; font-weight: 800; margin-top: 4px; }

/* ── Modals ── */
.modal-backdrop {
  display: none; position: fixed; inset: 0; z-index: 300;
  background: rgba(15, 23, 42, 0.75); backdrop-filter: blur(4px);
  align-items: center; justify-content: center; padding: 16px;
}
.modal-backdrop.open { display: flex; }
.modal-card {
  background: var(--card); border: 1px solid var(--border);
  border-radius: 16px; padding: 24px; width: 100%; max-width: 410px;
  box-shadow: var(--shadow);
}
.modal-card.trade-card { max-width: 940px; max-height: 92vh; overflow-y: auto; }
.trade-chart { height: min(46vh, 420px); margin: 12px 0 8px; touch-action: none; }
.trade-key { display: flex; flex-wrap: wrap; gap: 4px 14px; font-size: 12px; color: var(--text-sub); }
.trade-key i { display: inline-block; width: 14px; height: 3px; border-radius: 2px; vertical-align: middle; margin-right: 5px; }
.trade-facts { display: grid; grid-template-columns: repeat(auto-fit, minmax(135px, 1fr)); gap: 8px; margin: 14px 0; }
.trade-facts > div { background: var(--card-alt); border: 1px solid var(--border); border-radius: 10px; padding: 9px 11px; }
.trade-moves { width: 100%; font-size: 13px; border-collapse: collapse; }
.trade-moves th, .trade-moves td { text-align: left; padding: 5px 8px 5px 0; border-bottom: 1px solid var(--border); }

/* ── Mobile Bottom Navigation Bar ── */
.mobile-bottom-nav {
  display: none;
  position: fixed; left: 0; right: 0; bottom: 0; z-index: 250;
  background: var(--card);
  border-top: 1px solid var(--border);
  padding: 6px 8px calc(6px + env(safe-area-inset-bottom));
  box-shadow: 0 -4px 20px rgba(0, 0, 0, 0.35);
  justify-content: space-around;
  align-items: center;
}
.mob-nav-btn {
  flex: 1;
  display: flex; flex-direction: column; align-items: center; justify-content: center;
  gap: 2px; padding: 6px 4px; border-radius: 10px;
  border: none; background: transparent; color: var(--text-muted);
  font-family: inherit; font-size: 11px; font-weight: 700;
  cursor: pointer; -webkit-tap-highlight-color: transparent;
}
.mob-nav-btn .mob-icon { font-size: 17px; line-height: 1.1; }
.mob-nav-btn.active { color: var(--blue); background: var(--blue-bg); }

/* ── Responsive (Tablet & Phone) ── */
@media (max-width: 1150px) {
  .hero-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .grid-2, .grid-equal, .grid-3 { grid-template-columns: 1fr; }
}

@media (max-width: 768px) {
  body { -webkit-tap-highlight-color: transparent; }
  .mobile-bottom-nav { display: flex; }
  .main { padding: 14px 12px calc(86px + env(safe-area-inset-bottom)); }

  /* Compact single-scroll header on phone */
  .header {
    padding: 10px 12px;
    gap: 8px;
  }
  .brand-icon { width: 36px; height: 36px; font-size: 18px; border-radius: 10px; }
  .brand-title { font-size: 16px; }
  .brand-sub { font-size: 11px; }
  .status-bar {
    width: 100%;
    flex-wrap: nowrap;
    overflow-x: auto;
    -webkit-overflow-scrolling: touch;
    scrollbar-width: none;
    padding-bottom: 2px;
    gap: 6px;
  }
  .status-bar::-webkit-scrollbar { display: none; }
  .status-pill, .status-bar .btn {
    flex-shrink: 0;
    white-space: nowrap;
    padding: 6px 11px;
    font-size: 12px;
  }

  /* 2x2 Hero KPI Grid on Phone (all 4 key stats visible above the fold) */
  .hero-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 10px;
  }
  .card { padding: 14px; border-radius: 14px; }
  .hero-label { font-size: 10.5px; margin-bottom: 4px; letter-spacing: 0.03em; }
  .hero-value { font-size: 20px; margin-bottom: 8px; }
  .hero-footer { font-size: 11px; padding-top: 8px; gap: 4px; }

  /* Section headers & horizontal swipe tabs on phone */
  .section-header { margin: 22px 0 10px; gap: 8px; }
  .section-title { font-size: 16px; }
  .section-sub { font-size: 12px; }
  .pill-tabs, .sym-buttons-bar {
    flex-wrap: nowrap;
    overflow-x: auto;
    max-width: 100%;
    -webkit-overflow-scrolling: touch;
    scrollbar-width: none;
  }
  .pill-tabs::-webkit-scrollbar, .sym-buttons-bar::-webkit-scrollbar { display: none; }
  .pill-tab, .sym-btn { flex-shrink: 0; white-space: nowrap; }
  .sym-btn { padding: 8px 12px; font-size: 12.5px; }

  /* Open Position Cards on Phone */
  .pos-grid { grid-template-columns: minmax(0, 1fr); gap: 12px; }
  .pos-card { padding: 14px; border-radius: 14px; }
  .pos-sym { font-size: 16px; }
  .pos-pnl { font-size: 20px; }
  .pos-prices {
    grid-template-columns: repeat(3, minmax(0, 1fr));
    padding: 9px 10px;
    gap: 6px;
  }
  .price-box-lbl { font-size: 9.5px; }
  .price-box-val { font-size: 12.5px; }

  /* TradingView Chart height on phone */
  .tv-chart-box { height: 330px; }

  /* Calendar compact on phone */
  .cal-table { border-spacing: 3px; }
  .cal-cell { height: 52px; padding: 3px 4px; border-radius: 7px; }
  .cal-day { font-size: 9.5px; }
  .cal-today-tag { display: none; }
  .cal-cnt { font-size: 8.5px; }
  .cal-pnl { font-size: 10px; margin-top: 2px; }
  .cal-wl { font-size: 8px; }

  /* Exit breakdown & Excursion on phone */
  .exit-layout { grid-template-columns: 1fr; gap: 12px; }
  .excursion-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 8px; }
  .excursion-box { padding: 11px 12px; }
  .stat-mini-val { font-size: 16px; }
  .scanner-grid { grid-template-columns: 1fr; gap: 8px; }
  .feed-list { max-height: 290px; }

  /* Filter inputs on phone (16px prevents iOS Safari auto-zoom) */
  .filter-bar { width: 100%; }
  .filter-input { font-size: 16px; flex: 1; min-width: 140px; }

  /* Market win-rate rows on phone */
  .sym-row { gap: 8px; padding: 10px 0; }
  .sym-row-name { width: auto; flex: 1; font-size: 13.5px; }
  .sym-row-pnl { width: auto; font-size: 14px; }
  .sym-bar-track { order: 3; width: 100%; flex: 0 0 100%; height: 8px; }
  .sym-row-rate { order: 4; width: auto; font-size: 12px; }
  .sym-row-wl { order: 5; width: auto; font-size: 12px; }
  .sym-row-exc { order: 6; width: auto; margin-left: auto; font-size: 11.5px; }

  /* Native Mobile Card Layout for Closed Trades Table (No horizontal scrolling!) */
  table.clean-table.mobile-cards thead { display: none; }
  table.clean-table.mobile-cards,
  table.clean-table.mobile-cards tbody { display: block; width: 100%; }
  table.clean-table.mobile-cards tbody tr {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 8px 10px;
    padding: 13px;
    margin: 10px;
    border: 1px solid var(--border);
    border-radius: 12px;
    background: var(--card-alt);
  }
  table.clean-table.mobile-cards tbody td {
    display: block;
    padding: 0;
    border: none;
    white-space: normal;
    text-align: left !important;
  }
  table.clean-table.mobile-cards tbody td::before {
    content: attr(data-label);
    display: block;
    font-size: 10px;
    font-weight: 700;
    color: var(--text-muted);
    text-transform: uppercase;
    margin-bottom: 2px;
  }
  table.clean-table.mobile-cards tbody td.cell-market {
    order: -2;
  }
  table.clean-table.mobile-cards tbody td.cell-market::before { display: none; }
  table.clean-table.mobile-cards tbody td.cell-pnl {
    order: -1;
    text-align: right !important;
    align-self: center;
  }
  table.clean-table.mobile-cards tbody td.cell-pnl::before { display: none; }
}
</style>
</head>
<body>

<!-- ══ TOP HEADER ══════════════════════════════════════════════════════════ -->
<header class="header">
  <div class="brand">
    <div class="brand-icon">🪙</div>
    <div>
      <div class="brand-title">Gold Bot Dashboard</div>
      <div class="brand-sub">FxPro MT5 · Live Account & Strategy Monitor</div>
    </div>
  </div>

  <div class="status-bar">
    <span id="badge-bot" class="status-pill {% if bot_running %}pill-green{% else %}pill-red{% endif %}">
      <span class="dot"></span>
      <span id="txt-bot">{% if bot_running %}Bot Running ({{ session_uptime }}){% else %}Bot Stopped{% endif %}</span>
    </span>

    <span id="badge-mt5" class="status-pill {% if mt5_ok %}pill-green{% else %}pill-red{% endif %}">
      <span class="dot"></span>
      <span id="txt-mt5">{% if mt5_ok %}MT5 Connected{% else %}MT5 Disconnected{% endif %}</span>
    </span>

    <span class="status-pill {{ scan_status_cls }}" id="pill-scan" title="Last update: {{ last_scan }}">
      🕒 <span id="txt-scan">Updated {{ last_scan_human }}</span>
    </span>

    <button type="button" class="btn" onclick="manualRefresh()" id="refreshBtn" title="Refresh live state now">
      ⚡ Refresh
    </button>

    <button type="button" class="btn" onclick="toggleAutoRefresh()" id="autoRefreshBtn" title="Pause or resume 3s live feed">
      🟢 Live: 3s
    </button>

    <button type="button" class="btn" onclick="openPhoneModal()" title="Open dashboard on your phone">
      📱 Phone
    </button>

    <button type="button" class="btn" onclick="toggleTheme()" id="themeBtn">
      ☀️ Light Mode
    </button>

    <a href="/api/trades/csv" class="btn">
      📥 CSV
    </a>

    <button type="button" class="btn btn-restart" onclick="openRestartModal()">
      🔄 Restart Bot
    </button>
  </div>
</header>

<!-- ══ PHONE ACCESS QR & URL MODAL ═════════════════════════════════════════ -->
<div class="modal-backdrop" id="phoneModal" onclick="if(event.target===this)closePhoneModal()">
  <div class="modal-card" style="text-align:center">
    <div style="font-size:18px;font-weight:800;margin-bottom:6px">📱 Open on Your Phone</div>
    <div class="muted" style="font-size:13px;margin-bottom:14px">
      Connect your phone to the same Wi-Fi (or Tailscale) and scan the QR code or open the link below:
    </div>
    <div style="background:#fff;padding:12px;border-radius:12px;display:inline-block;margin-bottom:14px">
      <img src="https://api.qrserver.com/v1/create-qr-code/?size=180x180&data={{ phone_url }}"
           alt="Phone QR Code" width="180" height="180" style="display:block;border-radius:6px">
    </div>
    <div style="display:flex;gap:8px;margin-bottom:14px">
      <input type="text" id="phoneUrlInput" class="filter-input num" value="{{ phone_url }}" readonly
             style="width:100%;text-align:center;font-size:14px">
      <button type="button" class="btn" onclick="copyPhoneUrl(this)" style="flex-shrink:0">📋 Copy</button>
    </div>
    <div class="muted" style="font-size:12px;margin-bottom:16px;text-align:left;background:var(--card-alt);padding:10px 12px;border-radius:10px;border:1px solid var(--border)">
      💡 <strong>Tip:</strong> On iPhone Safari tap <strong>Share → Add to Home Screen</strong>, or on Android Chrome tap <strong>⋮ → Add to Home screen</strong> for a full-screen app icon!
    </div>
    <button type="button" class="btn" onclick="closePhoneModal()" style="width:100%;justify-content:center">Close</button>
  </div>
</div>

<!-- ══ RESTART PASSWORD MODAL ══════════════════════════════════════════════ -->
<div class="modal-backdrop" id="restartModal" onclick="if(event.target===this)closeRestartModal()">
  <div class="modal-card">
    <div style="font-size:18px;font-weight:800;margin-bottom:6px">🔄 Request Bot Restart</div>
    <div class="muted" style="font-size:13.5px;margin-bottom:16px">
      Watchdog checks every 5 seconds, gracefully closes the current node, and relaunches <code>run_live.py</code>.
    </div>
    <form method="POST" action="/restart">
      <input type="password" name="pwd" id="restartPwdInput" class="filter-input"
             placeholder="Enter dashboard password..." style="width:100%;margin-bottom:14px;padding:10px 14px" required>
      <div style="display:flex;justify-content:flex-end;gap:8px">
        <button type="button" class="btn" onclick="closeRestartModal()">Cancel</button>
        <button type="submit" class="btn btn-restart">Confirm Restart</button>
      </div>
    </form>
  </div>
</div>

<!-- ══ CLOSED TRADE CHART ══════════════════════════════════════════════════ -->
<div class="modal-backdrop" id="tradeChartModal" onclick="if(event.target===this)closeTradeChart()">
  <div class="modal-card trade-card" role="dialog" aria-labelledby="tradeChartTitle">
    <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:10px">
      <div>
        <div style="font-size:18px;font-weight:800" id="tradeChartTitle"></div>
        <div class="muted num" style="font-size:12.5px" id="tradeChartSub"></div>
      </div>
      <button type="button" class="btn" onclick="closeTradeChart()">Close</button>
    </div>
    <div id="tradeChartBody"></div>
  </div>
</div>

<!-- ══ EDIT OPEN TRADE SL / TP MODAL ═══════════════════════════════════════ -->
<div class="modal-backdrop" id="editTradeModal" onclick="if(event.target===this)closeEditTradeModal()">
  <div class="modal-card">
    <div style="font-size:18px;font-weight:800;margin-bottom:4px" id="editModalTitle">✏️ Modify Open Trade</div>
    <div class="muted num" style="font-size:12.5px;margin-bottom:14px" id="editModalSub"></div>
    <input type="hidden" id="editTicket">
    <input type="hidden" id="editEntryPrice">
    <div style="display:grid;gap:12px;margin-bottom:14px">
      <div>
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:4px">
          <label style="font-size:12px;font-weight:800;color:var(--red)">🛡️ Stop Loss (SL Price)</label>
          <div style="display:flex;gap:6px">
            <button type="button" class="btn" style="padding:2px 8px;font-size:11px" onclick="setEditSlBreakEven()">🔒 Break-Even</button>
            <button type="button" class="btn" style="padding:2px 8px;font-size:11px" onclick="document.getElementById('editSlInput').value=''">Clear</button>
          </div>
        </div>
        <input type="number" step="any" id="editSlInput" class="filter-input num" placeholder="Leave blank for no SL" style="width:100%;padding:9px 12px;font-size:15px">
      </div>
      <div>
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:4px">
          <label style="font-size:12px;font-weight:800;color:var(--green)">🎯 Take Profit (TP Price)</label>
          <button type="button" class="btn" style="padding:2px 8px;font-size:11px" onclick="document.getElementById('editTpInput').value=''">Clear</button>
        </div>
        <input type="number" step="any" id="editTpInput" class="filter-input num" placeholder="Leave blank for no TP" style="width:100%;padding:9px 12px;font-size:15px">
      </div>
    </div>
    <div id="editModalErr" class="red" style="font-size:12.5px;font-weight:700;margin-bottom:10px;display:none"></div>
    <div style="display:flex;justify-content:flex-end;gap:8px">
      <button type="button" class="btn" onclick="closeEditTradeModal()">Cancel</button>
      <button type="button" class="btn" id="editSaveBtn" onclick="submitEditTrade()" style="background:var(--blue-bg);color:var(--blue);border-color:var(--blue)">💾 Save SL / TP</button>
    </div>
  </div>
</div>

<!-- ══ CLOSE TRADE CONFIRMATION MODAL ══════════════════════════════════════ -->
<div class="modal-backdrop" id="closeTradeModal" onclick="if(event.target===this)closeCloseTradeModal()">
  <div class="modal-card">
    <div style="font-size:18px;font-weight:800;margin-bottom:6px" id="closeModalTitle">✖ Close Open Trade</div>
    <div class="muted num" style="font-size:13px;margin-bottom:14px" id="closeModalSub"></div>
    <input type="hidden" id="closeTicket">
    <input type="hidden" id="closeFullVol">
    <div id="closeModalErr" class="red" style="font-size:12.5px;font-weight:700;margin-bottom:10px;display:none"></div>
    <div style="display:flex;flex-direction:column;gap:8px">
      <button type="button" class="btn btn-restart" id="closeFullBtn" onclick="submitCloseTrade(1.0)" style="justify-content:center;padding:10px">
        ✖ Close 100% (Full Position)
      </button>
      <button type="button" class="btn" id="closeHalfBtn" onclick="submitCloseTrade(0.5)" style="justify-content:center;padding:9px;display:none">
        ✂️ Close 50% (Partial Profit / Reduce Risk)
      </button>
      <button type="button" class="btn" onclick="closeCloseTradeModal()" style="justify-content:center">Cancel</button>
    </div>
  </div>
</div>

<!-- ══ LOGIN MODAL (after the trade modals, so it opens on top of them) ═════ -->
<div class="modal-backdrop" id="loginModal" onclick="if(event.target===this)closeLoginModal()">
  <div class="modal-card">
    <div style="font-size:18px;font-weight:800;margin-bottom:6px">🔐 Log in to trade</div>
    <div class="muted" style="font-size:13.5px;margin-bottom:16px">
      Closing trades and changing SL/TP need the dashboard password. You stay logged in for 12 hours.
    </div>
    <form onsubmit="submitLogin(event)">
      <input type="password" id="loginPwdInput" class="filter-input" autocomplete="current-password"
             placeholder="Enter dashboard password..." style="width:100%;margin-bottom:10px;padding:10px 14px" required>
      <div id="loginErr" class="red" style="font-size:12.5px;font-weight:700;margin-bottom:10px;display:none"></div>
      <div style="display:flex;justify-content:flex-end;gap:8px">
        <button type="button" class="btn" onclick="closeLoginModal()">Cancel</button>
        <button type="submit" class="btn btn-restart">Log in</button>
      </div>
    </form>
  </div>
</div>

<!-- ══ Toast Notification ══════════════════════════════════════════════════ -->
<div class="dash-toast" id="dashToast"></div>

<!-- ══ MAIN CONTENT ════════════════════════════════════════════════════════ -->
<main class="main">

  {% if restart_status == 'ok' %}
  <div class="toast-banner toast-ok" id="toastBanner">
    <span>✅ Restart request sent! Watchdog will gracefully restart the bot within 5 seconds.</span>
    <button type="button" class="btn" onclick="this.parentElement.remove()" style="padding:4px 10px">✕</button>
  </div>
  {% elif restart_status == 'bad_pwd' %}
  <div class="toast-banner toast-err" id="toastBanner">
    <span>❌ Password not accepted, or DASHBOARD_PASSWORD is not set. Bot was not restarted.</span>
    <button type="button" class="btn" onclick="this.parentElement.remove()" style="padding:4px 10px">✕</button>
  </div>
  {% endif %}

  <!-- ── 1. FOUR BIG EASY-TO-READ SUMMARY CARDS ── -->
  <div class="hero-grid" id="section-summary">

    <!-- Card 1: Account Equity & Balance -->
    <div class="card">
      <div class="hero-label">Account Equity (JPY)</div>
      <div class="hero-value num {% if equity >= balance %}green{% else %}red{% endif %}" id="kpi-equity">
        ¥{{ "{:,.0f}".format(equity) }}
      </div>
      <div class="hero-footer">
        <span>Balance: <strong class="num" id="kpi-balance">¥{{ "{:,.0f}".format(balance) }}</strong></span>
        <span class="num {% if total_unrealized >= 0 %}green{% else %}red{% endif %}" id="kpi-unrealized" style="font-weight:700">
          {% if total_unrealized >= 0 %}+{% endif %}{{ "{:.2f}".format(total_unrealized) }} open
        </span>
      </div>
    </div>

    <!-- Card 2: Today's Profit / Loss -->
    <div class="card">
      <div class="hero-label">Today's Profit / Loss</div>
      <div class="hero-value num {% if today_profit > 0 %}green{% elif today_profit < 0 %}red{% endif %}" id="kpi-today-pnl">
        {% if today_profit > 0 %}+{% endif %}{{ "{:,.2f}".format(today_profit) }}
      </div>
      <div class="hero-footer">
        <span><strong id="kpi-today-cnt">{{ today_count }}</strong> trades today</span>
        <span class="num">Best:
          <b class="{% if today_count == 0 %}muted{% elif best_today >= 0 %}green{% else %}red{% endif %}" id="kpi-today-best">
            {% if today_count == 0 %}—{% else %}{% if best_today > 0 %}+{% endif %}{{ "{:.2f}".format(best_today) }}{% endif %}
          </b>
        </span>
      </div>
    </div>

    <!-- Card 3: Total Profit (All Time) -->
    <div class="card">
      <div class="hero-label">Total Profit (All Time)</div>
      <div class="hero-value num {% if total_profit > 0 %}green{% elif total_profit < 0 %}red{% endif %}" id="kpi-total-pnl">
        {% if total_profit > 0 %}+{% endif %}{{ "{:,.2f}".format(total_profit) }}
      </div>
      <div class="hero-footer">
        <span>Profit Factor: <strong class="num" id="kpi-pf">{{ "{:.2f}".format(profit_factor) }}</strong></span>
        <span>Expectancy: <strong class="num" id="kpi-exp">{% if expectancy >= 0 %}+{% endif %}{{ "{:.2f}".format(expectancy) }}</strong></span>
      </div>
    </div>

    <!-- Card 4: Win Rate -->
    <div class="card">
      <div class="hero-label">Win Rate</div>
      <div class="hero-value num {% if win_rate >= 50 %}green{% elif win_rate > 0 %}blue{% endif %}" id="kpi-winrate">
        {{ win_rate }}%
      </div>
      <div class="hero-footer">
        <span><b class="green" id="kpi-wins">{{ total_wins }}W</b> · <b class="red" id="kpi-losses">{{ total_losses }}L</b></span>
        <span><span id="kpi-total-trades">{{ total_trades }}</span> closed</span>
      </div>
    </div>

  </div>

  <!-- ── 2. OPEN TRADES RIGHT NOW (Enriched with Hold Time, R-Multiple & EMA/ATR) ── -->
  <div class="section-header" id="section-open">
    <div>
      <div class="section-title">
        🔥 Open Trades Right Now (<span id="open-count-hdr">{{ open_pos|length }}</span>)
      </div>
      <div class="section-sub">Manage SL/TP, move to Break-Even, or close trades directly · Click any card to view its chart</div>
    </div>
    <div id="open-bulk-actions" style="display:{% if open_pos %}flex{% else %}none{% endif %};gap:8px;flex-wrap:wrap">
      <button type="button" class="btn" onclick="bulkClosePositions('WINNERS')" style="font-size:12.5px;padding:6px 12px">
        ✅ Close All Winners
      </button>
      <button type="button" class="btn btn-restart" onclick="bulkClosePositions('ALL')" style="font-size:12.5px;padding:6px 12px">
        🛑 Close All Open
      </button>
    </div>
  </div>

  <div class="pos-grid" id="positions-container">
    {% if open_pos %}
      {% for p in open_pos %}
      <div class="pos-card" onclick="jumpToChart('{{ p.tv_sym }}', '{{ p.symbol }}')">
        <div class="pos-top">
          <div>
            <div class="pos-sym">
              <span class="side-badge {% if p.direction=='BUY' %}side-buy{% else %}side-sell{% endif %}">{{ p.direction }}</span>
              {{ p.symbol }}
            </div>
            <div class="pos-name">{{ p.friendly_name }} · <strong>{{ p.volume }} lots</strong> · #{{ p.ticket }}</div>
          </div>
          <div>
            <div class="pos-pnl num {% if p.profit > 0 %}green{% elif p.profit < 0 %}red{% else %}muted{% endif %}">
              {% if p.profit > 0 %}+{% endif %}{{ "{:.2f}".format(p.profit) }}
            </div>
            <div class="pos-pnl-lbl">Live P&L</div>
          </div>
        </div>

        <!-- Enriched Chips: Hold Duration, Live R, Planned R:R, Entry ATR/EMA -->
        <div class="pos-meta-strip">
          <span class="meta-chip" title="Opened at {{ p.open_time_short }}">⏱️ Held: <strong>{{ p.hold_str }}</strong></span>
          {% if p.live_r is not none %}
            <span class="meta-chip num {% if p.live_r >= 0 %}meta-chip-r-pos{% else %}meta-chip-r-neg{% endif %}">
              {% if p.live_r >= 0 %}+{% endif %}{{ "{:.2f}".format(p.live_r) }}R Live
            </span>
          {% endif %}
          {% if p.planned_rr is not none %}
            <span class="meta-chip meta-chip-blue num">🎯 Target {{ "{:.1f}".format(p.planned_rr) }}R</span>
          {% endif %}
          {% if p.sl_locked %}
            <span class="meta-chip meta-chip-r-pos">🔒 SL Locked</span>
          {% endif %}
          {% if p.atr_fmt is not none %}
            <span class="meta-chip num" title="Entry ATR(14)">ATR {{ p.atr_fmt }}</span>
          {% endif %}
          {% if p.ema_spread_fmt is not none %}
            <span class="meta-chip num" title="Fast EMA ({{ p.fast_ema }}) - Slow EMA ({{ p.slow_ema }})">
              EMA Δ {{ p.ema_spread_fmt }}
            </span>
          {% endif %}
        </div>

        <div class="pos-prices num">
          <div>
            <div class="price-box-lbl">Entry Price</div>
            <div class="price-box-val">{{ p.entry_fmt }}</div>
          </div>
          <div>
            <div class="price-box-lbl">Current Price</div>
            <div class="price-box-val" style="color:var(--blue)">{{ p.cur_fmt }}</div>
          </div>
          <div>
            <div class="price-box-lbl">Price Move</div>
            <div class="price-box-val {% if p.move > 0 %}green{% elif p.move < 0 %}red{% else %}muted{% endif %}">
              {{ p.move_fmt }}
            </div>
          </div>
        </div>

        <div class="tp-bar-wrap">
          <div class="tp-bar-labels">
            <span>{{ p.status_text }}</span>
            <span class="num">{{ "{:.0f}".format(p.tp_pct) }}% toward TP</span>
          </div>
          <div class="tp-track">
            <div class="tp-entry-line" style="left:{{ p.entry_band_pos }}%" title="Entry Price"></div>
            <div class="tp-dot" style="left:{{ p.band_pos }}%;background:{% if p.profit >= 0 %}var(--green){% else %}var(--red){% endif %}"></div>
          </div>
          <div class="tp-limits num">
            <span class="red">SL: {{ p.sl_fmt }}</span>
            <span class="green">TP: {{ p.tp_fmt }}</span>
          </div>
        </div>

        <div class="pos-actions" onclick="event.stopPropagation()">
          <button type="button" class="pos-act-btn"
                  onclick="openEditTradeModal('{{ p.ticket }}', '{{ p.symbol }}', '{{ p.direction }}', {{ p.entry_price or 0 }}, {{ p.current_price or 0 }}, {{ p.sl if p.sl is not none else 'null' }}, {{ p.tp if p.tp is not none else 'null' }}, {{ p.decimals or 2 }})">
            ✏️ Edit SL/TP
          </button>
          <button type="button" class="pos-act-btn act-be"
                  onclick="quickBreakEven('{{ p.ticket }}', '{{ p.symbol }}', {{ p.entry_price or 0 }}, {{ p.tp if p.tp is not none else 'null' }})">
            🔒 Break-Even
          </button>
          <button type="button" class="pos-act-btn act-close"
                  onclick="openCloseTradeModal('{{ p.ticket }}', '{{ p.symbol }}', '{{ p.direction }}', {{ p.volume or 0.01 }}, {{ p.profit or 0 }})">
            ✖ Close
          </button>
        </div>
      </div>
      {% endfor %}
    {% else %}
      <div class="card" style="grid-column: 1 / -1; text-align:center; padding:36px">
        <div style="font-size:28px;margin-bottom:8px">⏳</div>
        <div style="font-size:17px;font-weight:700">No Open Trades Right Now</div>
        <div class="muted" style="margin-top:4px">The bot is scanning the market and will show new positions here automatically.</div>
      </div>
    {% endif %}
  </div>

  <!-- ── 2B. LIVE BOT FEED & REAL-TIME 6-MARKET SCANNER ── -->
  <div class="section-header" id="section-feed">
    <div>
      <div class="section-title">
        📡 Live Market Scanner & Bot Stream
        <span class="status-pill pill-green" style="padding:3px 10px;font-size:11.5px">
          <span class="dot"></span> Live 3s Stream
        </span>
      </div>
      <div class="section-sub">Real-time MT5 Bid/Ask ticks, Fast/Slow EMA crossover signals, and live bot activity feed</div>
    </div>
    <div class="pill-tabs">
      <button class="pill-tab active" onclick="setFeedFilter('', this)">All Events</button>
      <button class="pill-tab" onclick="setFeedFilter('TRADE', this)">🚀 Trades</button>
      <button class="pill-tab" onclick="setFeedFilter('SIGNAL', this)">🎯 Signals</button>
      <button class="pill-tab" onclick="setFeedFilter('BAR', this)">📊 Bars</button>
    </div>
  </div>

  <div class="grid-equal">
    <!-- Left: 6-Instrument Live Market Scanner -->
    <div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px">
        <div style="font-size:15px;font-weight:800">Live 6-Market Strategy Scanner</div>
        <span class="muted" style="font-size:12px">Tap any market to open chart</span>
      </div>
      <div class="scanner-grid" id="scanner-container">
        {% for m in market_scanner %}
        <div class="scanner-card" onclick="jumpToChart('{{ m.tv_sym }}', '{{ m.symbol }}')">
          <div class="scanner-top">
            <div>
              <div class="scanner-sym">{{ m.friendly_name }}</div>
              <div class="muted num" style="font-size:11px">
                {{ m.symbol }}
                {% if m.open_cnt > 0 %} · <strong class="green">{{ m.open_cnt }} Open</strong>{% endif %}
              </div>
            </div>
            <div style="text-align:right">
              <div class="scanner-price num">{{ m.bid_fmt }}</div>
              <span class="trend-pill trend-{{ m.trend }}">
                {% if m.trend == 'BULL' %}🟢 BULL (Fast&gt;Slow){% elif m.trend == 'BEAR' %}🔴 BEAR (Fast&lt;Slow){% else %}⏳ WARMUP{% endif %}
              </span>
            </div>
          </div>
          <div class="scanner-meta num">
            <span>EMA: <strong>{{ m.fast_fmt }}</strong> / {{ m.slow_fmt }}</span>
            <span>Δ <strong>{{ m.ema_diff_fmt }}</strong> · ATR {{ m.atr_fmt }}</span>
          </div>
        </div>
        {% endfor %}
      </div>
    </div>

    <!-- Right: Live Bot Activity Stream -->
    <div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px">
        <div style="font-size:15px;font-weight:800">⚡ Live Bot Activity Feed</div>
        <span class="muted num" style="font-size:12px" id="feed-count-lbl">{{ live_feed|length }} events</span>
      </div>
      <div class="feed-list" id="feed-container">
        {% if live_feed %}
          {% for ev in live_feed %}
          <div class="feed-item" data-kind="{{ ev.kind }}">
            <div>
              <span class="feed-kind kind-{{ ev.kind }}">{{ ev.kind }}</span>
              <span style="font-weight:600">{{ ev.message }}</span>
            </div>
            <div class="muted num" style="font-size:11px;white-space:nowrap">{{ ev.time_short }}</div>
          </div>
          {% endfor %}
        {% else %}
          <div class="muted" style="text-align:center;padding:30px">Waiting for live bot events...</div>
        {% endif %}
      </div>
    </div>
  </div>

  <!-- ── 3. LIVE PRICE CHART (MT5 Live Broker Feed + TradingView) ── -->
  <div class="section-header" id="chart-section">
    <div>
      <div class="section-title">
        📈 Live Price Chart
        <span class="status-pill pill-green" id="live-chart-quote-pill" style="padding:3px 10px;font-size:12px">
          <span class="dot"></span> <span id="live-chart-quote-txt">Connecting MT5...</span>
        </span>
      </div>
      <div class="section-sub">TradingView Candlesticks powered by your live FxPro MT5 broker feed + EMA(20/50) + Entry/SL/TP lines (updates every 3s)</div>
    </div>
    <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">
      <div class="pill-tabs">
        <button class="pill-tab active" id="modeBtnMt5" onclick="setChartSource('mt5')">⚡ Live MT5 Candlesticks</button>
        <button class="pill-tab" id="modeBtnTv" onclick="setChartSource('tv')">🌐 TradingView Widget</button>
      </div>
      <div class="pill-tabs">
        <button class="pill-tab" onclick="selectInterval('1', this)">1m</button>
        <button class="pill-tab" onclick="selectInterval('5', this)">5m</button>
        <button class="pill-tab active" onclick="selectInterval('15', this)">15m</button>
        <button class="pill-tab" onclick="selectInterval('60', this)">1H</button>
        <button class="pill-tab" onclick="selectInterval('240', this)">4H</button>
        <button class="pill-tab" onclick="selectInterval('D', this)">1D</button>
      </div>
    </div>
  </div>

  <div class="card">
    <div class="sym-buttons-bar" id="sym-buttons-bar">
      {% for sym in all_syms %}
        {% set cnt = open_by_sym.get(sym, 0) %}
        <button onclick="selectSymbol('{{ _tv.get(sym, sym) }}', '{{ sym }}')"
                data-sym="{{ sym }}"
                class="sym-btn {% if sym == default_sym %}active{% endif %}">
          <span>{{ _friendly.get(sym, sym) }}</span>
          <span class="open-badge" data-badge-sym="{{ sym }}" style="{% if cnt == 0 %}display:none{% endif %}">{{ cnt }} Open</span>
        </button>
      {% endfor %}
    </div>
    <div id="mt5_chart_wrap" class="tv-chart-box" style="position:relative;background:var(--card-alt)">
      <div id="mt5OhlcLegend" style="position:absolute;top:10px;left:12px;z-index:10;pointer-events:none;font-size:12px;font-weight:700;display:flex;flex-wrap:wrap;gap:10px;background:rgba(15,23,42,0.82);color:#f8fafc;padding:6px 11px;border-radius:8px;border:1px solid var(--border)"></div>
      <div id="mt5LwContainer" style="width:100%;height:100%"></div>
      <canvas id="mt5LiveCanvas" style="display:none"></canvas>
    </div>
    <div id="tv_chart" class="tv-chart-box" style="display:none"></div>
  </div>

  <!-- ── 4. PROFIT CURVE & MONTHLY CALENDAR ── -->
  <div class="section-header">
    <div>
      <div class="section-title">📊 Profit History & Monthly Calendar</div>
      <div class="section-sub">Track cumulative equity growth, daily profit bars, drawdown, and calendar performance</div>
    </div>
  </div>

  <div class="grid-2">
    <!-- Left: Profit Chart -->
    <div class="card">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:16px;flex-wrap:wrap;gap:10px">
        <div style="font-size:16px;font-weight:800" id="chart-main-title">Cumulative Profit Curve</div>
        <div class="pill-tabs">
          <button class="pill-tab active" onclick="switchPerfChart('cum', this)">📈 Total Growth</button>
          <button class="pill-tab" onclick="switchPerfChart('daily', this)">📊 Daily Bars</button>
          <button class="pill-tab" onclick="switchPerfChart('dd', this)">📉 Drawdown</button>
        </div>
      </div>
      <div style="position:relative;height:290px">
        <canvas id="perfChart"></canvas>
      </div>
    </div>

    <!-- Right: Monthly Calendar -->
    <div class="card" id="calendar-card">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;gap:8px;flex-wrap:wrap">
        <div>
          <div style="font-size:16px;font-weight:800" id="cal-title">{{ cal_month_name }} {{ cal_year }}</div>
          <div style="font-size:12.5px;color:var(--text-muted)" id="cal-subtitle">
            Month Total:
            <strong class="num {% if month_total_pnl >= 0 %}green{% else %}red{% endif %}">
              {% if month_total_pnl >= 0 %}+{% endif %}{{ "{:,.2f}".format(month_total_pnl) }}
            </strong>
            · {{ month_win_days }}/{{ month_trading_days }} green days · {{ month_total_trades }} trades
          </div>
        </div>
        <div style="display:flex;gap:6px">
          <button type="button" class="btn" id="cal-prev-btn" onclick="loadCalendarMonth({{ prev_year }}, {{ prev_month }})" style="padding:6px 11px" title="Previous Month">◀</button>
          <button type="button" class="btn" id="cal-today-btn" onclick="loadCalendarMonth(null, null)" style="padding:6px 11px" title="Jump to Current Month">Today</button>
          <button type="button" class="btn" id="cal-next-btn" onclick="loadCalendarMonth({{ next_year }}, {{ next_month }})" style="padding:6px 11px" title="Next Month">▶</button>
        </div>
      </div>

      <table class="cal-table">
        <thead>
          <tr>{% for d in ["Mon","Tue","Wed","Thu","Fri","Sat","Sun"] %}<th>{{ d }}</th>{% endfor %}</tr>
        </thead>
        <tbody id="cal-tbody">
          {% for week in cal_rows %}
          <tr>
            {% for cell in week %}
            <td class="cal-cell {{ cell.cls }}"
                {% if cell.date_str %}data-cal-date="{{ cell.date_str }}"{% endif %}
                {% if cell.cnt > 0 %}onclick="filterTradesByDate('{{ cell.date_str }}')" title="{{ cell.date_str }}: {{ cell.cnt }} trades ({{ cell.wins }}W / {{ cell.losses }}L) · Click to filter trades"{% endif %}>
              {% if cell.day %}
                <div class="cal-day">
                  <span>{{ cell.day }}{% if cell.is_today %} <span class="cal-today-tag">TODAY</span>{% endif %}</span>
                  {% if cell.cnt > 0 %}<span class="cal-cnt">{{ cell.cnt }}t</span>{% endif %}
                </div>
                {% if cell.pnl is not none %}
                  <div class="cal-pnl num {% if cell.pnl > 0 %}green{% elif cell.pnl < 0 %}red{% endif %}">
                    {{ cell.pnl_fmt }}
                  </div>
                  <div class="cal-wl num">{{ cell.wins }}W/{{ cell.losses }}L</div>
                {% endif %}
              {% endif %}
            </td>
            {% endfor %}
          </tr>
          {% endfor %}
        </tbody>
      </table>
      <div class="muted" style="font-size:11.5px;margin-top:8px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:6px">
        <span>💡 Tap any active day to filter closed trades below</span>
        <span class="num">Local Timezone</span>
      </div>
    </div>
  </div>

  <!-- ── 5. EXIT REASON BREAKDOWN (TP vs SL vs EMA) & MAE / MFE EXCURSION ANALYTICS ── -->
  <div class="section-header">
    <div>
      <div class="section-title">🎯 Trade Exit Breakdown & Excursion Quality (MAE / MFE)</div>
      <div class="section-sub">How trades close (Take Profit vs Stop Loss vs EMA) and how far price moves in favor (MFE) vs against (MAE) in R-multiples</div>
    </div>
  </div>

  <div class="grid-equal">
    <!-- Left: Exit Reason Breakdown -->
    <div class="card">
      <div style="font-size:16px;font-weight:800;margin-bottom:14px">Exit Reasons (Why Trades Closed)</div>
      {% if exit_breakdown %}
        <div class="exit-layout">
          <div style="position:relative;height:150px;width:150px;margin:0 auto">
            <canvas id="exitChart"></canvas>
          </div>
          <div>
            {% for ex in exit_breakdown %}
            <div style="display:flex;align-items:center;justify-content:space-between;padding:8px 0;border-bottom:1px solid var(--border)">
              <div>
                <span class="reason-badge reason-{{ ex.code if ex.code in ('TP','SL','EMA') else 'OTHER' }}">{{ ex.code }}</span>
                <span style="font-weight:700;font-size:13.5px;margin-left:6px">{{ ex.label }}</span>
              </div>
              <div class="num" style="text-align:right;font-size:13px">
                <strong>{{ ex.cnt }}</strong> ({{ ex.pct_of_all }}%) ·
                <span class="{% if ex.pnl >= 0 %}green{% else %}red{% endif %}" style="font-weight:800">
                  {% if ex.pnl >= 0 %}+{% endif %}{{ "{:.2f}".format(ex.pnl) }}
                </span>
              </div>
            </div>
            {% endfor %}
          </div>
        </div>
      {% else %}
        <div class="muted" style="padding:28px 0;text-align:center">Exit breakdown will appear after trades close.</div>
      {% endif %}
    </div>

    <!-- Right: MAE / MFE Excursion & Long/Short Quality -->
    <div class="card">
      <div style="font-size:16px;font-weight:800;margin-bottom:14px">Excursion (MAE / MFE in R-Units) & Direction Breakdown</div>
      <div class="excursion-grid">
        <div class="excursion-box">
          <div class="stat-mini-lbl">Avg Peak Favorable Move (MFE)</div>
          <div class="stat-mini-val green num">+{{ "{:.2f}".format(avg_mfe_r) }}R</div>
          <div class="muted" style="font-size:12px;margin-top:3px">Best floating gain (in risk units)</div>
        </div>
        <div class="excursion-box">
          <div class="stat-mini-lbl">Avg Worst Adverse Dip (MAE)</div>
          <div class="stat-mini-val red num">-{{ "{:.2f}".format(avg_mae_r) }}R</div>
          <div class="muted" style="font-size:12px;margin-top:3px">Max heat/drawdown (in risk units)</div>
        </div>
        <div class="excursion-box">
          <div class="stat-mini-lbl">MFE / MAE Edge Ratio</div>
          <div class="stat-mini-val blue num">{{ "{:.2f}".format(mfe_mae_ratio) }}x</div>
          <div class="muted" style="font-size:12px;margin-top:3px">Win Capture: <strong>{{ edge_capture_pct }}%</strong> of peak</div>
        </div>
        <div class="excursion-box">
          <div class="stat-mini-lbl">Long (BUY) vs Short (SELL)</div>
          <div class="num" style="font-size:14px;font-weight:800;margin-top:6px">
            <span class="green">BUY: {{ long_win_rate }}% ({{ long_count }})</span><br>
            <span class="red">SELL: {{ short_win_rate }}% ({{ short_count }})</span>
          </div>
        </div>
      </div>
    </div>
  </div>

  <!-- ── 6. WIN RATE BY ASSET & RECENT CLOSED TRADES ── -->
  <div class="section-header" id="section-history">
    <div>
      <div class="section-title">🧾 Win Rate by Market & Closed Trade History</div>
      <div class="section-sub">Filter by market, outcome, or ticket · Includes entry/exit, true R-multiple, and MAE/MFE excursion</div>
    </div>
    <div class="filter-bar">
      <button type="button" id="dateFilterBadge" class="btn" onclick="filterTradesByDate('')" style="display:none;background:var(--blue-bg);color:var(--blue);border-color:var(--blue)">
        📅 <span id="dateFilterTxt"></span> ✕
      </button>
      <input type="text" id="tradeSearch" class="filter-input" placeholder="🔍 Search symbol / ticket / reason..." oninput="filterTrades()">
      <select id="symFilter" class="filter-input" onchange="filterTrades()">
        <option value="">All Markets</option>
        {% for s in all_syms %}
          <option value="{{ s }}">{{ _friendly.get(s, s) }} ({{ s }})</option>
        {% endfor %}
      </select>
      <div class="pill-tabs">
        <button class="pill-tab active" onclick="setOutcomeFilter('', this)">All</button>
        <button class="pill-tab" onclick="setOutcomeFilter('WIN', this)">✅ Winners</button>
        <button class="pill-tab" onclick="setOutcomeFilter('LOSS', this)">❌ Losers</button>
      </div>
    </div>
  </div>

  {% if sym_data %}
  <div class="card" style="margin-bottom:20px">
    <div style="font-size:15px;font-weight:800;margin-bottom:10px">Performance by Market</div>
    {% for s in sym_data %}
    <div class="sym-row">
      <div class="sym-row-name">{{ s.friendly_name }}</div>
      <div class="sym-bar-track"><div class="sym-bar-fill" style="width:{{ s.rate }}%"></div></div>
      <div class="sym-row-rate num">{{ s.rate }}%</div>
      <div class="sym-row-wl muted num">{{ s.wins }}W / {{ s.losses }}L</div>
      {% if s.avg_mfe is not none or s.avg_mae is not none %}
      <div class="sym-row-exc muted num" title="Average MFE / Average MAE in price points">
        MFE +{{ s.avg_mfe or 0 }} / MAE -{{ s.avg_mae or 0 }}
      </div>
      {% endif %}
      <div class="sym-row-pnl num {% if s.net_pnl >= 0 %}green{% else %}red{% endif %}">
        {% if s.net_pnl >= 0 %}+{% endif %}{{ "{:.2f}".format(s.net_pnl) }}
      </div>
    </div>
    {% endfor %}
  </div>
  {% endif %}

  {% if cost_summary %}
  <div class="card" style="margin-bottom:20px">
    <div style="font-size:15px;font-weight:800">Trading costs (spread + slippage)</div>
    <div class="num" style="font-size:14px;margin-top:6px">
      Average result {{ "{:+.2f}".format(cost_summary.gross) }}R before costs
      − {{ "{:.2f}".format(cost_summary.cost) }}R costs
      = <strong class="{% if cost_summary.net >= 0 %}green{% else %}red{% endif %}">{{ "{:+.2f}".format(cost_summary.net) }}R</strong> per trade
    </div>
    <div class="muted" style="font-size:12px;margin-top:4px">
      From {{ cost_summary.n }} trade{{ "" if cost_summary.n == 1 else "s" }} with measured costs{% if cost_summary.n < 100 %} · too few to judge yet, wait for about 100{% endif %}. Overnight swap is not included.
    </div>
  </div>
  {% endif %}

  <div class="card" style="padding:0;overflow:hidden">
    {% if recent %}
    <div class="table-wrap">
      <table class="clean-table mobile-cards">
        <thead>
          <tr>
            <th>Market</th>
            <th>Side / Size</th>
            <th>Closed At</th>
            <th>Hold</th>
            <th>Entry → Exit</th>
            <th>Excursion (MFE / MAE)</th>
            <th>R-Mult</th>
            <th>Reason</th>
            <th style="text-align:right">Profit / Loss</th>
          </tr>
        </thead>
        <tbody id="trades-tbody">
          {% for t in recent %}
          {% set pval = t.profit or 0 %}
          {% set rcode = (t.exit_reason or 'CLOSED')|upper %}
          <tr data-outcome="{{ 'WIN' if pval > 0 else ('LOSS' if pval < 0 else 'FLAT') }}"
              data-sym="{{ t.symbol }}"
              data-date="{{ t.close_date_local or '' }}"
              data-search="{{ (t.symbol ~ ' ' ~ t.friendly_name ~ ' ' ~ t.ticket ~ ' ' ~ (t.exit_reason or ''))|lower }}">
            <td class="cell-market" data-label="Market">
              <div style="font-weight:800">{{ t.friendly_name }}</div>
              <div class="muted num" style="font-size:11.5px">{{ t.symbol }} · #{{ t.ticket }}</div>
              <button type="button" class="btn" style="margin-top:6px;padding:4px 10px;font-size:12px" data-ticket="{{ t.ticket }}" onclick="openTradeChart(this.dataset.ticket)">📈 Chart</button>
            </td>
            <td data-label="Side / Lots">
              <span class="side-badge {% if t.direction=='BUY' %}side-buy{% else %}side-sell{% endif %}">{{ t.direction }}</span>
              <span class="num" style="font-size:13px;margin-left:4px">{{ t.lot_size }}</span>
            </td>
            <td class="muted num" style="font-size:13px" data-label="Closed (UTC)">{{ (t.close_time or "")[:16].replace("T", " ") }}</td>
            <td class="num" style="font-size:13px" data-label="Hold Time">{{ t.hold_str }}</td>
            <td class="num" data-label="Entry → Exit">
              {{ t.entry_fmt }} → <strong>{{ t.exit_fmt }}</strong>
            </td>
            <td class="num" style="font-size:12.5px" data-label="MFE / MAE">
              {% if t.mfe_fmt is not none or t.mae_fmt is not none %}
                <span class="green" title="Max Favorable Excursion">{{ t.mfe_fmt or "+0" }}{% if t.mfe_r is not none %} ({{ t.mfe_r }}R){% endif %}</span>
                <span class="muted"> / </span>
                <span class="red" title="Max Adverse Excursion">{{ t.mae_fmt or "-0" }}{% if t.mae_r is not none %} ({{ t.mae_r }}R){% endif %}</span>
              {% else %}
                <span class="muted">—</span>
              {% endif %}
            </td>
            <td class="num" style="font-size:13px" data-label="Realized R">
              {% if t.true_rr is not none %}
                <span class="{% if t.true_rr > 0 %}green{% elif t.true_rr < 0 %}red{% else %}muted{% endif %}" style="font-weight:700">
                  {% if t.true_rr > 0 %}+{% endif %}{{ "{:.2f}".format(t.true_rr) }}R
                </span>
              {% else %}
                <span class="muted">—</span>
              {% endif %}
            </td>
            <td data-label="Exit Reason">
              <span class="reason-badge reason-{{ rcode if rcode in ('TP','SL','EMA') else 'OTHER' }}">
                {{ t.exit_reason or "—" }}
              </span>
            </td>
            <td class="cell-pnl num {% if pval > 0 %}green{% elif pval < 0 %}red{% else %}muted{% endif %}" style="text-align:right;font-size:16px;font-weight:800" data-label="Profit / Loss">
              {% if t.profit is not none %}{% if pval > 0 %}+{% endif %}{{ "{:.2f}".format(pval) }}{% else %}—{% endif %}
            </td>
          </tr>
          {% endfor %}
        </tbody>
      </table>
    </div>
    {% else %}
      <div style="padding:40px;text-align:center" class="muted">
        No closed trades yet — once trades finish, they will be listed here.
      </div>
    {% endif %}
  </div>

  <!-- ── 7. LIVE BOT CONTROL & SESSION HISTORY PANEL ── -->
  <div class="section-header" id="section-bot">
    <div>
      <div class="section-title">🖥️ Live Bot Control & Session History</div>
      <div class="section-sub">Monitor active bot session, bar scan health, and recent watchdog restarts</div>
    </div>
  </div>

  <div class="grid-2">
    <!-- Left: Recent Sessions Table -->
    <div class="card" style="padding:0;overflow:hidden">
      <div style="padding:16px 20px;border-bottom:1px solid var(--border);display:flex;justify-content:space-between;align-items:center">
        <div style="font-size:15px;font-weight:800">Recent Bot Sessions (SQLite)</div>
        <span class="muted" style="font-size:12.5px">Last {{ sessions_list|length }} sessions</span>
      </div>
      {% if sessions_list %}
      <div class="table-wrap">
        <table class="clean-table">
          <thead>
            <tr>
              <th>Session</th>
              <th>Started (UTC)</th>
              <th>Ended</th>
              <th>Duration</th>
              <th>Status</th>
            </tr>
          </thead>
          <tbody>
            {% for s in sessions_list %}
            <tr>
              <td class="num"><strong>#{{ s.id }}</strong></td>
              <td class="num">{{ s.start_str }}</td>
              <td class="num muted">{{ s.end_str }}</td>
              <td class="num"><strong>{{ s.duration }}</strong></td>
              <td>
                {% if s.status_kind == 'active' %}
                  <span class="status-pill pill-green" style="padding:3px 10px;font-size:11.5px">🟢 Running</span>
                {% elif s.status_kind == 'interrupted' %}
                  <span class="status-pill pill-amber" style="padding:3px 10px;font-size:11.5px" title="Session did not record end_time before next launch">⚠️ Interrupted</span>
                {% else %}
                  <span class="status-pill" style="padding:3px 10px;font-size:11.5px">⚪ Ended</span>
                {% endif %}
              </td>
            </tr>
            {% endfor %}
          </tbody>
        </table>
      </div>
      {% else %}
      <div style="padding:28px;text-align:center" class="muted">No sessions recorded yet.</div>
      {% endif %}
    </div>

    <!-- Right: Bot Health & Quick Controls -->
    <div class="card">
      <div style="font-size:15px;font-weight:800;margin-bottom:14px">System Health & Controls</div>
      <div style="display:grid;gap:10px">
        <div class="excursion-box" style="display:flex;justify-content:space-between;align-items:center">
          <div>
            <div class="stat-mini-lbl">Last Bar Scan (MonitorActor)</div>
            <div class="num" style="font-weight:700;margin-top:2px" id="ctrl-last-scan">{{ last_scan }}</div>
          </div>
          <span class="status-pill {{ scan_status_cls }}" id="ctrl-scan-age">{{ last_scan_human }}</span>
        </div>

        <div class="excursion-box" style="display:flex;justify-content:space-between;align-items:center">
          <div>
            <div class="stat-mini-lbl">Watchdog Restart Flag</div>
            <div style="font-weight:700;margin-top:2px" id="ctrl-flag-status">
              {% if restart_pending %}⏳ Restart Flag Pending...{% else %}✅ Idle (No pending restart){% endif %}
            </div>
          </div>
          <button type="button" class="btn btn-restart" onclick="openRestartModal()">🔄 Restart Bot</button>
        </div>

        <div class="excursion-box" style="display:flex;justify-content:space-between;align-items:center">
          <div>
            <div class="stat-mini-lbl">Diagnostics & Raw Export</div>
            <div class="muted" style="font-size:12.5px;margin-top:2px">Inspect raw SQLite/JSON state or download full CSV</div>
          </div>
          <div style="display:flex;gap:8px">
            <a href="/debug" target="_blank" class="btn">🛠️ /debug</a>
            <a href="/api/trades/csv" class="btn">📥 CSV</a>
          </div>
        </div>
      </div>
    </div>
  </div>

  <!-- ── 8. COLLAPSIBLE ADVANCED STATISTICS ── -->
  <details class="more-stats">
    <summary>
      <span>➕ Advanced Statistics (Drawdown, Streaks, Hold Time, Sharpe, True R-Multiple)</span>
      <span class="muted" style="font-size:13px">Click to expand / collapse</span>
    </summary>
    <div class="stats-mini-grid">
      <div class="stat-mini">
        <div class="stat-mini-lbl">Best Single Trade</div>
        <div class="stat-mini-val {% if best_trade > 0 %}green{% elif best_trade < 0 %}red{% endif %} num">
          {% if best_trade > 0 %}+{% endif %}{{ "{:.2f}".format(best_trade) }}
        </div>
      </div>
      <div class="stat-mini">
        <div class="stat-mini-lbl">Worst Single Trade</div>
        <div class="stat-mini-val {% if worst_trade < 0 %}red{% elif worst_trade > 0 %}green{% endif %} num">
          {% if worst_trade > 0 %}+{% endif %}{{ "{:.2f}".format(worst_trade) }}
        </div>
      </div>
      <div class="stat-mini">
        <div class="stat-mini-lbl">Average Win / Loss</div>
        <div class="stat-mini-val num">+{{ "{:.2f}".format(avg_win) }} / {{ "{:.2f}".format(avg_loss) }}</div>
      </div>
      <div class="stat-mini">
        <div class="stat-mini-lbl">Payoff Ratio (Win/Loss)</div>
        <div class="stat-mini-val blue num">{{ "{:.2f}".format(payoff_ratio) }}x</div>
      </div>
      <div class="stat-mini">
        <div class="stat-mini-lbl">Average Realized R</div>
        <div class="stat-mini-val num {% if avg_rr >= 0 %}green{% else %}red{% endif %}">
          {% if avg_rr >= 0 %}+{% endif %}{{ "{:.2f}".format(avg_rr) }}R
        </div>
      </div>
      <div class="stat-mini">
        <div class="stat-mini-lbl">Max Drawdown</div>
        <div class="stat-mini-val red num">-{{ "{:.2f}".format(max_dd) }}</div>
      </div>
      <div class="stat-mini">
        <div class="stat-mini-lbl">Average Hold Time</div>
        <div class="stat-mini-val">{{ avg_hold_str }}</div>
      </div>
      <div class="stat-mini">
        <div class="stat-mini-lbl">Best Win / Loss Streak</div>
        <div class="stat-mini-val num"><span class="green">{{ max_win_streak }}W</span> / <span class="red">{{ max_loss_streak }}L</span></div>
      </div>
      <div class="stat-mini">
        <div class="stat-mini-lbl">Daily Sharpe Ratio</div>
        <div class="stat-mini-val num">{{ "{:.2f}".format(sharpe) }}</div>
      </div>
    </div>
  </details>

</main>

<!-- ══ MOBILE BOTTOM NAVIGATION BAR (Phone Thumb Navigation) ══════════════ -->
<nav class="mobile-bottom-nav" aria-label="Mobile Navigation">
  <button type="button" class="mob-nav-btn active" onclick="scrollToSection('section-summary', this)">
    <span class="mob-icon">📊</span>
    <span>Summary</span>
  </button>
  <button type="button" class="mob-nav-btn" onclick="scrollToSection('section-open', this)">
    <span class="mob-icon">🔥</span>
    <span>Open (<span id="nav-open-cnt">{{ open_pos|length }}</span>)</span>
  </button>
  <button type="button" class="mob-nav-btn" onclick="scrollToSection('section-feed', this)">
    <span class="mob-icon">📡</span>
    <span>Live</span>
  </button>
  <button type="button" class="mob-nav-btn" onclick="scrollToSection('chart-section', this)">
    <span class="mob-icon">📈</span>
    <span>Chart</span>
  </button>
  <button type="button" class="mob-nav-btn" onclick="scrollToSection('section-history', this)">
    <span class="mob-icon">🧾</span>
    <span>Trades</span>
  </button>
  <button type="button" class="mob-nav-btn" onclick="scrollToSection('section-bot', this)">
    <span class="mob-icon">⚙️</span>
    <span>Bot</span>
  </button>
</nav>

<!-- ══ SCRIPTS ═════════════════════════════════════════════════════════════ -->
<script>
// ── Safe HTML Escaper ─────────────────────────────────────────────────────
function esc(s) {
  return String(s ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

// ── Theme Switcher (Dark / Light) ─────────────────────────────────────────
let currentPerfMode = 'cum';
let perfChartInstance = null;

function applyTheme(t) {
  document.documentElement.setAttribute('data-theme', t);
  localStorage.setItem('goldbot_theme', t);
  const btn = document.getElementById('themeBtn');
  if (btn) btn.textContent = t === 'dark' ? '☀️ Light Mode' : '🌙 Dark Mode';
  const metaTheme = document.getElementById('metaThemeColor');
  if (metaTheme) metaTheme.setAttribute('content', t === 'dark' ? '#0b1120' : '#f1f5f9');
}
function toggleTheme() {
  const cur = document.documentElement.getAttribute('data-theme') || 'dark';
  applyTheme(cur === 'dark' ? 'light' : 'dark');
  if (chartSource === 'tv') renderTvChart();
  else renderMt5Chart(true);
  initPerfChart(currentPerfMode);
}
applyTheme(localStorage.getItem('goldbot_theme') || 'dark');

// ── Performance Chart (Cumulative / Daily / Drawdown) ─────────────────────
const eqLabels = {{ eq_labels_json|safe }};
const eqCum    = {{ eq_cum_json|safe }};
const eqDaily  = {{ eq_daily_json|safe }};
const eqDd     = {{ eq_dd_json|safe }};
const exitData = {{ exit_json|safe }};

function initPerfChart(mode = 'cum') {
  currentPerfMode = mode;
  const canvas = document.getElementById('perfChart');
  if (!canvas) return;
  if (eqLabels.length === 0) {
    canvas.parentElement.innerHTML =
      '<div style="height:100%;display:flex;align-items:center;justify-content:center;color:var(--text-muted)">Profit chart will appear after your first closed trade.</div>';
    return;
  }
  if (perfChartInstance) perfChartInstance.destroy();
  const ctx = canvas.getContext('2d');
  const isLight = document.documentElement.getAttribute('data-theme') === 'light';
  const tickColor = isLight ? '#64748b' : '#94a3b8';
  const gridColor = isLight ? 'rgba(148,163,184,0.22)' : 'rgba(148,163,184,0.12)';

  let dataset = {};
  let chartType = 'line';
  if (mode === 'cum') {
    document.getElementById('chart-main-title').textContent = 'Cumulative Profit Curve';
    const grad = ctx.createLinearGradient(0, 0, 0, 280);
    grad.addColorStop(0, 'rgba(34, 197, 94, 0.28)');
    grad.addColorStop(1, 'rgba(34, 197, 94, 0.01)');
    dataset = {
      label: 'Total Profit',
      data: eqCum,
      borderColor: '#22c55e',
      backgroundColor: grad,
      borderWidth: 3,
      fill: true,
      tension: 0.32,
      pointRadius: eqLabels.length < 30 ? 4 : 0,
    };
  } else if (mode === 'daily') {
    document.getElementById('chart-main-title').textContent = 'Daily Profit / Loss Bars';
    chartType = 'bar';
    dataset = {
      label: 'Daily P&L',
      data: eqDaily,
      backgroundColor: eqDaily.map(v => v >= 0 ? 'rgba(34, 197, 94, 0.82)' : 'rgba(239, 68, 68, 0.82)'),
      borderRadius: 6,
    };
  } else {
    document.getElementById('chart-main-title').textContent = 'Drawdown from Peak';
    const grad = ctx.createLinearGradient(0, 0, 0, 280);
    grad.addColorStop(0, 'rgba(239, 68, 68, 0.04)');
    grad.addColorStop(1, 'rgba(239, 68, 68, 0.30)');
    dataset = {
      label: 'Drawdown',
      data: eqDd,
      borderColor: '#ef4444',
      backgroundColor: grad,
      borderWidth: 2.5,
      fill: true,
      tension: 0.25,
      pointRadius: eqLabels.length < 30 ? 3 : 0,
    };
  }

  perfChartInstance = new Chart(ctx, {
    type: chartType,
    data: { labels: eqLabels, datasets: [dataset] },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: { legend: { display: false } },
      scales: {
        x: { grid: { color: gridColor }, ticks: { color: tickColor } },
        y: { grid: { color: gridColor }, ticks: { color: tickColor } }
      }
    }
  });
}

function switchPerfChart(mode, btn) {
  btn.parentElement.querySelectorAll('.pill-tab').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  initPerfChart(mode);
}
initPerfChart('cum');

// ── Exit Breakdown Doughnut Chart ─────────────────────────────────────────
(function initExitChart() {
  const el = document.getElementById('exitChart');
  if (!el || !exitData || exitData.length === 0) return;
  const colorMap = { TP: '#22c55e', SL: '#ef4444', EMA: '#38bdf8', SHUTDOWN: '#f59e0b', CLOSED: '#94a3b8' };
  new Chart(el.getContext('2d'), {
    type: 'doughnut',
    data: {
      labels: exitData.map(x => x.code),
      datasets: [{
        data: exitData.map(x => x.cnt),
        backgroundColor: exitData.map(x => colorMap[x.code] || '#a855f7'),
        borderWidth: 0,
      }]
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      cutout: '68%',
      plugins: { legend: { display: false } }
    }
  });
})();

// ── Live MT5 Price Chart + TradingView Chart ──────────────────────────────
let currentSym = '{{ default_sym }}';
let currentTvSym = '{{ tv_sym }}';
let currentInterval = '15';
let chartSource = 'mt5';
let mt5ChartInstance = null;
let mt5LwChart = null;
let mt5CandleSeries = null;
let mt5Ema20Series = null;
let mt5Ema50Series = null;
let mt5PriceLines = [];
let mt5LastData = null;

function setChartSource(src) {
  chartSource = src;
  document.getElementById('modeBtnMt5')?.classList.toggle('active', src === 'mt5');
  document.getElementById('modeBtnTv')?.classList.toggle('active', src === 'tv');
  const mt5Wrap = document.getElementById('mt5_chart_wrap');
  const tvWrap  = document.getElementById('tv_chart');
  if (src === 'mt5') {
    if (mt5Wrap) mt5Wrap.style.display = '';
    if (tvWrap) tvWrap.style.display = 'none';
    renderMt5Chart(true);
  } else {
    if (mt5Wrap) mt5Wrap.style.display = 'none';
    if (tvWrap) tvWrap.style.display = '';
    renderTvChart();
  }
}

function updateOhlcLegend(bar, e20, e50, d) {
  const leg = document.getElementById('mt5OhlcLegend');
  if (!leg || !bar) return;
  const dec = Number(d?.decimals ?? 2);
  const fmt = v => v != null ? Number(v).toLocaleString('en-US', { minimumFractionDigits: dec, maximumFractionDigits: dec }) : '—';
  const isUp = Number(bar.close) >= Number(bar.open);
  const cCls = isUp ? '#22c55e' : '#ef4444';
  const sprStr = d?.spread != null ? ` · Spread: ${fmt(d.spread)}` : '';
  leg.innerHTML =
    `<span style="color:#f8fafc">${esc(d?.symbol || currentSym)} (${esc(currentInterval === 'D' ? '1D' : currentInterval + 'm')})</span>` +
    `<span>O: <strong style="color:${cCls}">${fmt(bar.open)}</strong></span>` +
    `<span>H: <strong style="color:${cCls}">${fmt(bar.high)}</strong></span>` +
    `<span>L: <strong style="color:${cCls}">${fmt(bar.low)}</strong></span>` +
    `<span>C: <strong style="color:${cCls}">${fmt(bar.close)}</strong>${sprStr}</span>` +
    `<span style="color:#38bdf8">EMA(20): ${fmt(e20)}</span>` +
    `<span style="color:#f59e0b">EMA(50): ${fmt(e50)}</span>`;
}

function renderMt5Chart(forceRecreate = false) {
  if (chartSource !== 'mt5') return;
  const qs = new URLSearchParams({ symbol: currentSym, tf: currentInterval, count: '120' });
  fetch('/api/bars?' + qs)
    .then(r => r.json())
    .then(d => {
      mt5LastData = d;
      const dec = Number(d.decimals ?? 2);
      const quoteTxt = document.getElementById('live-chart-quote-txt');
      if (quoteTxt) {
        if (d.bid != null) {
          const bStr = Number(d.bid).toLocaleString('en-US', { minimumFractionDigits: dec, maximumFractionDigits: dec });
          const aStr = d.ask != null ? Number(d.ask).toLocaleString('en-US', { minimumFractionDigits: dec, maximumFractionDigits: dec }) : bStr;
          const posTag = (d.positions && d.positions.length > 0) ? ` · ${d.positions.length} Open` : '';
          quoteTxt.textContent = `${d.symbol} Bid: ${bStr} / Ask: ${aStr}${posTag}`;
        } else {
          quoteTxt.textContent = `${d.symbol} (MT5 Feed)`;
        }
      }

      const bars = d.bars || [];
      if (bars.length === 0) return;

      // Update latest bar with live bid tick
      const lastIdx = bars.length - 1;
      if (d.bid != null && lastIdx >= 0) {
        const liveBid = Number(d.bid);
        bars[lastIdx].close = liveBid;
        if (liveBid > bars[lastIdx].high) bars[lastIdx].high = liveBid;
        if (liveBid < bars[lastIdx].low) bars[lastIdx].low = liveBid;
      }

      const e20Arr = d.ema20 || [];
      const e50Arr = d.ema50 || [];
      updateOhlcLegend(bars[lastIdx], e20Arr[lastIdx], e50Arr[lastIdx], d);

      const lwContainer = document.getElementById('mt5LwContainer');
      const isLight = document.documentElement.getAttribute('data-theme') === 'light';

      // Use TradingView Lightweight Charts™ (real interactive OHLC candlesticks)
      if (window.LightweightCharts && lwContainer) {
        if (forceRecreate && mt5LwChart) {
          mt5LwChart.remove();
          mt5LwChart = null;
          mt5CandleSeries = null;
          mt5Ema20Series = null;
          mt5Ema50Series = null;
          mt5PriceLines = [];
        }

        const minMove = Number((1 / Math.pow(10, dec)).toFixed(dec));
        if (!mt5LwChart) {
          lwContainer.innerHTML = '';
          const rect = lwContainer.getBoundingClientRect();
          mt5LwChart = LightweightCharts.createChart(lwContainer, {
            width: rect.width || lwContainer.clientWidth || 800,
            height: rect.height || lwContainer.clientHeight || 440,
            layout: {
              background: { type: 'solid', color: isLight ? '#f8fafc' : '#151f32' },
              textColor: isLight ? '#475569' : '#94a3b8',
              fontFamily: "'JetBrains Mono', 'Plus Jakarta Sans', sans-serif",
              fontSize: 11,
            },
            grid: {
              vertLines: { color: isLight ? 'rgba(148,163,184,0.2)' : 'rgba(148,163,184,0.1)' },
              horzLines: { color: isLight ? 'rgba(148,163,184,0.2)' : 'rgba(148,163,184,0.1)' },
            },
            crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
            rightPriceScale: {
              borderColor: isLight ? '#cbd5e1' : '#2e3f59',
              scaleMargins: { top: 0.14, bottom: 0.10 },
            },
            timeScale: {
              borderColor: isLight ? '#cbd5e1' : '#2e3f59',
              timeVisible: true,
              secondsVisible: false,
              rightOffset: 5,
            },
          });

          mt5CandleSeries = mt5LwChart.addCandlestickSeries({
            upColor: '#22c55e',
            downColor: '#ef4444',
            borderUpColor: '#22c55e',
            borderDownColor: '#ef4444',
            wickUpColor: '#22c55e',
            wickDownColor: '#ef4444',
            priceFormat: { type: 'price', precision: dec, minMove },
          });

          mt5Ema20Series = mt5LwChart.addLineSeries({
            color: '#38bdf8',
            lineWidth: 2,
            title: 'EMA 20',
            priceLineVisible: false,
            lastValueVisible: true,
            priceFormat: { type: 'price', precision: dec, minMove },
          });

          mt5Ema50Series = mt5LwChart.addLineSeries({
            color: '#f59e0b',
            lineWidth: 2,
            title: 'EMA 50',
            priceLineVisible: false,
            lastValueVisible: true,
            priceFormat: { type: 'price', precision: dec, minMove },
          });

          mt5LwChart.subscribeCrosshairMove(param => {
            if (!mt5LastData || !mt5LastData.bars || mt5LastData.bars.length === 0) return;
            const bArr = mt5LastData.bars;
            const e20s = mt5LastData.ema20 || [];
            const e50s = mt5LastData.ema50 || [];
            if (!param || !param.time || !param.seriesData) {
              const li = bArr.length - 1;
              updateOhlcLegend(bArr[li], e20s[li], e50s[li], mt5LastData);
              return;
            }
            const cVal = param.seriesData.get(mt5CandleSeries);
            const e20Val = param.seriesData.get(mt5Ema20Series);
            const e50Val = param.seriesData.get(mt5Ema50Series);
            if (cVal) {
              updateOhlcLegend(cVal, e20Val?.value, e50Val?.value, mt5LastData);
            }
          });
        }

        const candleData = bars.map(b => ({
          time: Number(b.ts),
          open: Number(b.open),
          high: Number(b.high),
          low: Number(b.low),
          close: Number(b.close),
        }));
        const ema20Data = bars.map((b, i) => ({
          time: Number(b.ts),
          value: Number(e20Arr[i] ?? b.close),
        }));
        const ema50Data = bars.map((b, i) => ({
          time: Number(b.ts),
          value: Number(e50Arr[i] ?? b.close),
        }));

        mt5CandleSeries.setData(candleData);
        mt5Ema20Series.setData(ema20Data);
        mt5Ema50Series.setData(ema50Data);

        // Refresh active Entry / SL / TP horizontal price lines
        mt5PriceLines.forEach(pl => {
          try { mt5CandleSeries.removePriceLine(pl); } catch (e) {}
        });
        mt5PriceLines = [];
        (d.positions || []).forEach(pos => {
          const tag = `#${pos.ticket}`;
          if (pos.entry != null) {
            mt5PriceLines.push(mt5CandleSeries.createPriceLine({
              price: Number(pos.entry),
              color: '#a855f7',
              lineWidth: 2,
              lineStyle: LightweightCharts.LineStyle.Dashed,
              axisLabelVisible: true,
              title: `${pos.direction} ${tag} (${pos.volume}L)`,
            }));
          }
          if (pos.sl != null) {
            mt5PriceLines.push(mt5CandleSeries.createPriceLine({
              price: Number(pos.sl),
              color: '#ef4444',
              lineWidth: 2,
              lineStyle: LightweightCharts.LineStyle.Dashed,
              axisLabelVisible: true,
              title: `SL ${tag}`,
            }));
          }
          if (pos.tp != null) {
            mt5PriceLines.push(mt5CandleSeries.createPriceLine({
              price: Number(pos.tp),
              color: '#22c55e',
              lineWidth: 2,
              lineStyle: LightweightCharts.LineStyle.Dashed,
              axisLabelVisible: true,
              title: `TP ${tag}`,
            }));
          }
        });

        if (forceRecreate) {
          mt5LwChart.timeScale().fitContent();
        }
        return;
      }

      // Fallback Chart.js line chart if LightweightCharts CDN is unreachable
      const canvas = document.getElementById('mt5LiveCanvas');
      if (!canvas) return;
      canvas.style.display = 'block';
      const labels = bars.map(b => b.time);
      const closes = bars.map(b => b.close);
      const datasets = [
        {
          label: `${d.symbol} Price`,
          data: closes,
          borderColor: '#38bdf8',
          backgroundColor: 'rgba(56, 189, 248, 0.10)',
          borderWidth: 2.5,
          fill: true,
          tension: 0.15,
          pointRadius: 0,
        },
        {
          label: 'Fast EMA(20)',
          data: e20Arr,
          borderColor: '#22c55e',
          borderWidth: 1.6,
          fill: false,
          tension: 0.2,
          pointRadius: 0,
        },
        {
          label: 'Slow EMA(50)',
          data: e50Arr,
          borderColor: '#f59e0b',
          borderWidth: 1.6,
          fill: false,
          tension: 0.2,
          pointRadius: 0,
        },
      ];
      const tickColor = isLight ? '#64748b' : '#94a3b8';
      const gridColor = isLight ? 'rgba(148,163,184,0.22)' : 'rgba(148,163,184,0.12)';
      if (mt5ChartInstance) mt5ChartInstance.destroy();
      mt5ChartInstance = new Chart(canvas.getContext('2d'), {
        type: 'line',
        data: { labels, datasets },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          animation: false,
          scales: {
            x: { grid: { color: gridColor }, ticks: { color: tickColor, maxTicksLimit: 8 } },
            y: { position: 'right', grid: { color: gridColor }, ticks: { color: tickColor } },
          },
        },
      });
    })
    .catch(() => {});
}

window.addEventListener('resize', () => {
  const lwContainer = document.getElementById('mt5LwContainer');
  if (mt5LwChart && lwContainer && lwContainer.clientWidth > 0) {
    mt5LwChart.applyOptions({
      width: lwContainer.clientWidth,
      height: lwContainer.clientHeight || 440,
    });
  }
});

function renderTvChart() {
  const el = document.getElementById('tv_chart');
  if (!el) return;
  el.innerHTML = '';
  const theme = document.documentElement.getAttribute('data-theme') || 'dark';
  const qs = new URLSearchParams({
    symbol: currentTvSym,
    interval: currentInterval,
    timezone: 'Etc/UTC',
    theme: theme,
    style: '1',
    locale: 'en',
    enable_publishing: 'false',
    hide_top_toolbar: 'false',
    save_image: 'false',
    container_id: 'tv_chart',
  });
  const f = document.createElement('iframe');
  f.setAttribute('allowtransparency', 'true');
  f.setAttribute('frameborder', '0');
  f.style.cssText = 'width:100%;height:100%;border:none;display:block';
  f.src = 'https://s.tradingview.com/widgetembed/?' + qs;
  el.appendChild(f);
}

function selectSymbol(tvSym, sym) {
  currentSym = sym;
  currentTvSym = tvSym;
  document.querySelectorAll('.sym-btn').forEach(b => {
    b.classList.toggle('active', b.dataset.sym === sym);
  });
  if (chartSource === 'mt5') renderMt5Chart(true);
  else renderTvChart();
}

function jumpToChart(tvSym, sym) {
  selectSymbol(tvSym, sym);
  document.getElementById('chart-section').scrollIntoView({ behavior: 'smooth' });
}

function selectInterval(tf, btn) {
  currentInterval = tf;
  btn.parentElement.querySelectorAll('.pill-tab').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  if (chartSource === 'mt5') renderMt5Chart(true);
  else renderTvChart();
}
renderMt5Chart(true);

// ── Monthly Calendar AJAX Navigation + Date Filter ────────────────────────
let activeCalYear = {{ cal_year }};
let activeCalMonth = {{ cal_month }};
let activeDateFilter = '';

function renderCalendar(cal) {
  if (!cal || !Array.isArray(cal.cal_rows)) return;
  activeCalYear = Number(cal.cal_year);
  activeCalMonth = Number(cal.cal_month);

  const titleEl = document.getElementById('cal-title');
  if (titleEl) titleEl.textContent = `${cal.cal_month_name} ${cal.cal_year}`;

  const subEl = document.getElementById('cal-subtitle');
  if (subEl) {
    const mpnl = Number(cal.month_total_pnl || 0);
    const cls = mpnl >= 0 ? 'green' : 'red';
    const sign = mpnl >= 0 ? '+' : '';
    const pnlStr = mpnl.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    subEl.innerHTML =
      `Month Total: <strong class="num ${cls}">${sign}${pnlStr}</strong>` +
      ` · ${cal.month_win_days}/${cal.month_trading_days} green days · ${cal.month_total_trades || 0} trades`;
  }

  const prevBtn = document.getElementById('cal-prev-btn');
  if (prevBtn) prevBtn.setAttribute('onclick', `loadCalendarMonth(${cal.prev_year}, ${cal.prev_month})`);
  const nextBtn = document.getElementById('cal-next-btn');
  if (nextBtn) nextBtn.setAttribute('onclick', `loadCalendarMonth(${cal.next_year}, ${cal.next_month})`);

  const tbody = document.getElementById('cal-tbody');
  if (!tbody) return;
  tbody.innerHTML = cal.cal_rows.map(week => {
    const cellsHtml = week.map(cell => {
      if (!cell.day) {
        return `<td class="cal-cell empty"></td>`;
      }
      const isSelected = activeDateFilter && activeDateFilter === cell.date_str;
      const cls = `${cell.cls || ''}${isSelected ? ' selected-day' : ''}`.trim();
      const clickAttr = cell.cnt > 0
        ? `onclick="filterTradesByDate('${esc(cell.date_str)}')" title="${esc(cell.date_str)}: ${cell.cnt} trades (${cell.wins}W / ${cell.losses}L) · Click to filter trades"`
        : '';
      const todayBadge = cell.is_today ? ` <span class="cal-today-tag">TODAY</span>` : '';
      const cntBadge = cell.cnt > 0 ? `<span class="cal-cnt">${cell.cnt}t</span>` : '';
      let bodyHtml = '';
      if (cell.pnl != null) {
        const pCls = cell.pnl > 0 ? 'green' : (cell.pnl < 0 ? 'red' : '');
        bodyHtml =
          `<div class="cal-pnl num ${pCls}">${esc(cell.pnl_fmt)}</div>` +
          `<div class="cal-wl num">${cell.wins}W/${cell.losses}L</div>`;
      }
      return `
        <td class="cal-cell ${esc(cls)}" data-cal-date="${esc(cell.date_str)}" ${clickAttr}>
          <div class="cal-day">
            <span>${cell.day}${todayBadge}</span>
            ${cntBadge}
          </div>
          ${bodyHtml}
        </td>`;
    }).join('');
    return `<tr>${cellsHtml}</tr>`;
  }).join('');
}

function loadCalendarMonth(year, month) {
  const qs = new URLSearchParams();
  if (year != null && month != null) {
    qs.set('year', String(year));
    qs.set('month', String(month));
  }
  fetch('/api/calendar' + (qs.toString() ? '?' + qs.toString() : ''))
    .then(r => r.json())
    .then(cal => renderCalendar(cal))
    .catch(() => {});
}

// ── Closed Trades Filter (Outcome + Symbol + Date + Search) ───────────────
let activeOutcome = '';
function setOutcomeFilter(outcome, btn) {
  activeOutcome = outcome;
  btn.parentElement.querySelectorAll('.pill-tab').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  filterTrades();
}

function filterTradesByDate(dateStr) {
  if (!dateStr || activeDateFilter === dateStr) {
    activeDateFilter = '';
  } else {
    activeDateFilter = dateStr;
  }
  const badge = document.getElementById('dateFilterBadge');
  const txt = document.getElementById('dateFilterTxt');
  if (badge && txt) {
    if (activeDateFilter) {
      txt.textContent = activeDateFilter;
      badge.style.display = 'inline-flex';
    } else {
      badge.style.display = 'none';
    }
  }
  document.querySelectorAll('#cal-tbody td[data-cal-date]').forEach(td => {
    td.classList.toggle('selected-day', Boolean(activeDateFilter && td.getAttribute('data-cal-date') === activeDateFilter));
  });
  filterTrades();
  if (activeDateFilter) {
    document.getElementById('section-history')?.scrollIntoView({ behavior: 'smooth' });
  }
}

function filterTrades() {
  const q = (document.getElementById('tradeSearch')?.value || '').trim().toLowerCase();
  const sym = document.getElementById('symFilter')?.value || '';
  document.querySelectorAll('#trades-tbody tr').forEach(row => {
    const matchOutcome = !activeOutcome || row.dataset.outcome === activeOutcome;
    const matchSym     = !sym || row.dataset.sym === sym;
    const matchDate    = !activeDateFilter || row.dataset.date === activeDateFilter;
    const matchSearch  = !q || (row.dataset.search || '').includes(q);
    row.style.display  = (matchOutcome && matchSym && matchDate && matchSearch) ? '' : 'none';
  });
}

// ── Live State Polling & Manual / Auto Refresh Controls ───────────────────
let autoRefreshEnabled = true;
let knownTotalTrades = {{ total_trades }};
let activeFeedFilter = '';

function setFeedFilter(kind, btn) {
  activeFeedFilter = kind;
  btn.parentElement.querySelectorAll('.pill-tab').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  applyFeedFilter();
}

function applyFeedFilter() {
  document.querySelectorAll('#feed-container .feed-item').forEach(item => {
    const k = item.getAttribute('data-kind') || '';
    if (!activeFeedFilter) {
      item.style.display = '';
    } else if (activeFeedFilter === 'SIGNAL') {
      item.style.display = (k === 'SIGNAL' || k === 'TRAIL' || k === 'WARMUP') ? '' : 'none';
    } else {
      item.style.display = (k === activeFeedFilter) ? '' : 'none';
    }
  });
}

function toggleAutoRefresh() {
  autoRefreshEnabled = !autoRefreshEnabled;
  const btn = document.getElementById('autoRefreshBtn');
  btn.textContent = autoRefreshEnabled ? '🟢 Live: 3s' : '⏸️ Paused';
}

function manualRefresh() {
  const btn = document.getElementById('refreshBtn');
  btn.textContent = '⏳ Updating...';
  refreshLiveState().finally(() => {
    setTimeout(() => { btn.textContent = '⚡ Refresh'; }, 350);
  });
}

function refreshLiveState() {
  return fetch('/api/state')
    .then(r => r.json())
    .then(d => {
      // Keep current month's calendar synced in real time
      if (d.calendar && activeCalYear === Number(d.calendar.cal_year) && activeCalMonth === Number(d.calendar.cal_month)) {
        renderCalendar(d.calendar);
      }
      // If a trade just closed, reload so charts, calendar, and closed ledger stay in sync
      if (d.total_trades != null && Number(d.total_trades) !== knownTotalTrades) {
        if (document.getElementById('tradeChartModal').classList.contains('open')) return;  // later
        knownTotalTrades = Number(d.total_trades);
        window.location.reload();
        return;
      }

      // 1. Update Top Status Pills
      const botBadge = document.getElementById('badge-bot');
      const botTxt   = document.getElementById('txt-bot');
      if (botBadge && botTxt) {
        botBadge.className = 'status-pill ' + (d.bot_running ? 'pill-green' : 'pill-red');
        botTxt.textContent = d.bot_running ? `Bot Running (${d.session_uptime})` : 'Bot Stopped';
      }
      const mt5Badge = document.getElementById('badge-mt5');
      const mt5Txt   = document.getElementById('txt-mt5');
      if (mt5Badge && mt5Txt) {
        mt5Badge.className = 'status-pill ' + (d.mt5_connected ? 'pill-green' : 'pill-red');
        mt5Txt.textContent = d.mt5_connected ? 'MT5 Connected' : 'MT5 Disconnected';
      }

      const scanCls = d.scan_status_cls || 'pill-green';
      const pillScan = document.getElementById('pill-scan');
      if (pillScan) pillScan.className = 'status-pill ' + scanCls;
      if (d.last_scan_human) {
        document.getElementById('txt-scan').textContent = 'Updated ' + d.last_scan_human;
        const ctrlAge = document.getElementById('ctrl-scan-age');
        if (ctrlAge) {
          ctrlAge.textContent = d.last_scan_human;
          ctrlAge.className = 'status-pill ' + scanCls;
        }
      }
      if (d.last_scan_time) {
        if (pillScan) pillScan.title = 'Last update: ' + d.last_scan_time;
        const ctrlScan = document.getElementById('ctrl-last-scan');
        if (ctrlScan) ctrlScan.textContent = d.last_scan_time;
      }
      const flagEl = document.getElementById('ctrl-flag-status');
      if (flagEl) {
        flagEl.textContent = d.restart_pending ? '⏳ Restart Flag Pending...' : '✅ Idle (No pending restart)';
      }

      // 2. Update 4 Hero KPI Cards
      document.getElementById('kpi-balance').textContent =
        '¥' + Number(d.balance || 0).toLocaleString('en-US', { maximumFractionDigits: 0 });

      const eqEl = document.getElementById('kpi-equity');
      eqEl.textContent = '¥' + Number(d.equity || 0).toLocaleString('en-US', { maximumFractionDigits: 0 });
      eqEl.className = 'hero-value num ' + (d.equity >= d.balance ? 'green' : 'red');

      const unr = Number(d.total_unrealized || 0);
      const unrEl = document.getElementById('kpi-unrealized');
      unrEl.textContent = (unr >= 0 ? '+' : '') + unr.toFixed(2) + ' open';
      unrEl.className = 'num ' + (unr >= 0 ? 'green' : 'red');

      const todayPnl = Number(d.today_profit || 0);
      const todayEl = document.getElementById('kpi-today-pnl');
      if (todayEl) {
        todayEl.textContent = (todayPnl > 0 ? '+' : '') + todayPnl.toFixed(2);
        todayEl.className = 'hero-value num ' + (todayPnl > 0 ? 'green' : todayPnl < 0 ? 'red' : '');
      }
      const todayCnt = Number(d.today_count || 0);
      const todayCntEl = document.getElementById('kpi-today-cnt');
      if (todayCntEl) todayCntEl.textContent = todayCnt;
      const bestToday = Number(d.best_today || 0);
      const bestTodayEl = document.getElementById('kpi-today-best');
      if (bestTodayEl) {
        bestTodayEl.textContent = todayCnt === 0 ? '—' : ((bestToday > 0 ? '+' : '') + bestToday.toFixed(2));
        bestTodayEl.className = todayCnt === 0 ? 'muted' : (bestToday >= 0 ? 'green' : 'red');
      }

      const totPnl = Number(d.total_profit || 0);
      const totEl = document.getElementById('kpi-total-pnl');
      if (totEl) {
        totEl.textContent = (totPnl > 0 ? '+' : '') + totPnl.toFixed(2);
        totEl.className = 'hero-value num ' + (totPnl > 0 ? 'green' : totPnl < 0 ? 'red' : '');
      }
      const pfEl = document.getElementById('kpi-pf');
      if (pfEl && d.profit_factor != null) pfEl.textContent = Number(d.profit_factor).toFixed(2);
      const expEl = document.getElementById('kpi-exp');
      if (expEl && d.expectancy != null) {
        const expV = Number(d.expectancy);
        expEl.textContent = (expV >= 0 ? '+' : '') + expV.toFixed(2);
      }
      const wrEl = document.getElementById('kpi-winrate');
      if (wrEl && d.win_rate != null) wrEl.textContent = d.win_rate + '%';
      const winsEl = document.getElementById('kpi-wins');
      if (winsEl && d.total_wins != null) winsEl.textContent = d.total_wins + 'W';
      const lossesEl = document.getElementById('kpi-losses');
      if (lossesEl && d.total_losses != null) lossesEl.textContent = d.total_losses + 'L';
      const totTrdEl = document.getElementById('kpi-total-trades');
      if (totTrdEl && d.total_trades != null) totTrdEl.textContent = d.total_trades;

      // 3. Update Open Count Badges on TradingView Symbol Buttons
      const positions = d.open_positions || [];
      const openCounts = {};
      positions.forEach(p => {
        openCounts[p.symbol] = (openCounts[p.symbol] || 0) + 1;
      });
      document.querySelectorAll('[data-badge-sym]').forEach(badge => {
        const s = badge.getAttribute('data-badge-sym');
        const c = openCounts[s] || 0;
        badge.textContent = c + ' Open';
        badge.style.display = c > 0 ? '' : 'none';
      });

      // 3B. Render Live 6-Market Scanner & Bot Activity Stream
      const scannerEl = document.getElementById('scanner-container');
      if (scannerEl && Array.isArray(d.market_scanner)) {
        scannerEl.innerHTML = d.market_scanner.map(m => {
          const tLabel = m.trend === 'BULL' ? '🟢 BULL (Fast&gt;Slow)' : m.trend === 'BEAR' ? '🔴 BEAR (Fast&lt;Slow)' : '⏳ WARMUP';
          const openTag = m.open_cnt > 0 ? ` · <strong class="green">${m.open_cnt} Open</strong>` : '';
          return `
            <div class="scanner-card" onclick="jumpToChart('${esc(m.tv_sym)}', '${esc(m.symbol)}')">
              <div class="scanner-top">
                <div>
                  <div class="scanner-sym">${esc(m.friendly_name)}</div>
                  <div class="muted num" style="font-size:11px">${esc(m.symbol)}${openTag}</div>
                </div>
                <div style="text-align:right">
                  <div class="scanner-price num">${esc(m.bid_fmt)}</div>
                  <span class="trend-pill trend-${esc(m.trend)}">${tLabel}</span>
                </div>
              </div>
              <div class="scanner-meta num">
                <span>EMA: <strong>${esc(m.fast_fmt)}</strong> / ${esc(m.slow_fmt)}</span>
                <span>Δ <strong>${esc(m.ema_diff_fmt)}</strong> · ATR ${esc(m.atr_fmt)}</span>
              </div>
            </div>`;
        }).join('');
      }

      const feedEl = document.getElementById('feed-container');
      if (feedEl && Array.isArray(d.live_feed)) {
        const cntLbl = document.getElementById('feed-count-lbl');
        if (cntLbl) cntLbl.textContent = d.live_feed.length + ' events';
        feedEl.innerHTML = d.live_feed.map(ev => `
          <div class="feed-item" data-kind="${esc(ev.kind)}">
            <div>
              <span class="feed-kind kind-${esc(ev.kind)}">${esc(ev.kind)}</span>
              <span style="font-weight:600">${esc(ev.message)}</span>
            </div>
            <div class="muted num" style="font-size:11px;white-space:nowrap">${esc(ev.time_short)}</div>
          </div>`).join('');
        applyFeedFilter();
      }

      // 4. Render Enriched Open Position Cards
      document.getElementById('open-count-hdr').textContent = positions.length;
      const navOpenCnt = document.getElementById('nav-open-cnt');
      if (navOpenCnt) navOpenCnt.textContent = positions.length;
      const bulkEl = document.getElementById('open-bulk-actions');
      if (bulkEl) bulkEl.style.display = positions.length > 0 ? 'flex' : 'none';
      const container = document.getElementById('positions-container');
      if (!container) return;

      if (positions.length === 0) {
        container.innerHTML = `
          <div class="card" style="grid-column: 1 / -1; text-align:center; padding:36px">
            <div style="font-size:28px;margin-bottom:8px">⏳</div>
            <div style="font-size:17px;font-weight:700">No Open Trades Right Now</div>
            <div class="muted" style="margin-top:4px">The bot is scanning the market and will show new positions here automatically.</div>
          </div>`;
        return;
      }

      container.innerHTML = positions.map(p => {
        const isBuy = p.direction === 'BUY';
        const pnl = Number(p.profit || 0);
        const move = Number(p.move || 0);
        const dec = Number(p.decimals || 2);
        const pnlCls = pnl > 0 ? 'green' : pnl < 0 ? 'red' : 'muted';
        const moveCls = move > 0 ? 'green' : move < 0 ? 'red' : 'muted';

        let chipsHtml = `<span class="meta-chip" title="Opened at ${esc(p.open_time_short || '—')}">⏱️ Held: <strong>${esc(p.hold_str || 'Live')}</strong></span>`;
        if (p.live_r != null) {
          const rVal = Number(p.live_r);
          const rCls = rVal >= 0 ? 'meta-chip-r-pos' : 'meta-chip-r-neg';
          chipsHtml += `<span class="meta-chip num ${rCls}">${rVal >= 0 ? '+' : ''}${rVal.toFixed(2)}R Live</span>`;
        }
        if (p.planned_rr != null) {
          chipsHtml += `<span class="meta-chip meta-chip-blue num">🎯 Target ${Number(p.planned_rr).toFixed(1)}R</span>`;
        }
        if (p.sl_locked) {
          chipsHtml += `<span class="meta-chip meta-chip-r-pos">🔒 SL Locked</span>`;
        }
        if (p.atr_fmt != null || p.atr_entry != null) {
          const atrStr = p.atr_fmt || Number(p.atr_entry).toFixed(dec);
          chipsHtml += `<span class="meta-chip num">ATR ${esc(atrStr)}</span>`;
        }
        if (p.ema_spread_fmt != null || p.ema_spread != null) {
          const es = Number(p.ema_spread || 0);
          const esStr = p.ema_spread_fmt || ((es >= 0 ? '+' : '') + es.toFixed(dec));
          chipsHtml += `<span class="meta-chip num">EMA Δ ${esc(esStr)}</span>`;
        }

        const entryFmt = p.entry_fmt || Number(p.entry_price).toLocaleString('en-US', {minimumFractionDigits:dec, maximumFractionDigits:dec});
        const curFmt   = p.cur_fmt   || Number(p.current_price).toLocaleString('en-US', {minimumFractionDigits:dec, maximumFractionDigits:dec});
        const moveFmt  = p.move_fmt  || ((move > 0 ? '+' : '') + move.toLocaleString('en-US', {minimumFractionDigits:dec, maximumFractionDigits:dec}));
        const slFmt    = p.sl_fmt    || (p.sl != null ? Number(p.sl).toLocaleString('en-US', {minimumFractionDigits:dec, maximumFractionDigits:dec}) : 'None');
        const tpFmt    = p.tp_fmt    || (p.tp != null ? Number(p.tp).toLocaleString('en-US', {minimumFractionDigits:dec, maximumFractionDigits:dec}) : 'None');
        const slJs     = p.sl != null ? Number(p.sl) : 'null';
        const tpJs     = p.tp != null ? Number(p.tp) : 'null';

        return `
        <div class="pos-card" onclick="jumpToChart('${esc(p.tv_sym)}', '${esc(p.symbol)}')">
          <div class="pos-top">
            <div>
              <div class="pos-sym">
                <span class="side-badge ${isBuy ? 'side-buy' : 'side-sell'}">${esc(p.direction)}</span>
                ${esc(p.symbol)}
              </div>
              <div class="pos-name">${esc(p.friendly_name)} · <strong>${esc(p.volume)} lots</strong> · #${esc(p.ticket)}</div>
            </div>
            <div>
              <div class="pos-pnl num ${pnlCls}">${pnl > 0 ? '+' : ''}${pnl.toFixed(2)}</div>
              <div class="pos-pnl-lbl">Live P&L</div>
            </div>
          </div>
          <div class="pos-meta-strip">${chipsHtml}</div>
          <div class="pos-prices num">
            <div>
              <div class="price-box-lbl">Entry Price</div>
              <div class="price-box-val">${esc(entryFmt)}</div>
            </div>
            <div>
              <div class="price-box-lbl">Current Price</div>
              <div class="price-box-val" style="color:var(--blue)">${esc(curFmt)}</div>
            </div>
            <div>
              <div class="price-box-lbl">Price Move</div>
              <div class="price-box-val ${moveCls}">${esc(moveFmt)}</div>
            </div>
          </div>
          <div class="tp-bar-wrap">
            <div class="tp-bar-labels">
              <span>${esc(p.status_text)}</span>
              <span class="num">${Number(p.tp_pct || 0).toFixed(0)}% toward TP</span>
            </div>
            <div class="tp-track">
              <div class="tp-entry-line" style="left:${p.entry_band_pos ?? 50}%"></div>
              <div class="tp-dot" style="left:${p.band_pos ?? 50}%;background:${pnl >= 0 ? 'var(--green)' : 'var(--red)'}"></div>
            </div>
            <div class="tp-limits num">
              <span class="red">SL: ${esc(slFmt)}</span>
              <span class="green">TP: ${esc(tpFmt)}</span>
            </div>
          </div>
          <div class="pos-actions" onclick="event.stopPropagation()">
            <button type="button" class="pos-act-btn"
                    onclick="openEditTradeModal('${esc(p.ticket)}', '${esc(p.symbol)}', '${esc(p.direction)}', ${Number(p.entry_price || 0)}, ${Number(p.current_price || 0)}, ${slJs}, ${tpJs}, ${dec})">
              ✏️ Edit SL/TP
            </button>
            <button type="button" class="pos-act-btn act-be"
                    onclick="quickBreakEven('${esc(p.ticket)}', '${esc(p.symbol)}', ${Number(p.entry_price || 0)}, ${tpJs})">
              🔒 Break-Even
            </button>
            <button type="button" class="pos-act-btn act-close"
                    onclick="openCloseTradeModal('${esc(p.ticket)}', '${esc(p.symbol)}', '${esc(p.direction)}', ${Number(p.volume || 0.01)}, ${pnl})">
              ✖ Close
            </button>
          </div>
        </div>`;
      }).join('');
    })
    .catch(() => {});
}

setInterval(() => {
  if (autoRefreshEnabled) {
    refreshLiveState();
    if (chartSource === 'mt5') renderMt5Chart(false);
  }
}, 3000);

// ── Toast & Open Trade Action Handlers (Modify SL/TP, Break-Even, Close) ──
let toastTimer = null;
function showToast(msg, isError = false) {
  const el = document.getElementById('dashToast');
  if (!el) return;
  el.textContent = (isError ? '❌ ' : '✅ ') + msg;
  el.style.borderColor = isError ? 'var(--red)' : 'var(--green)';
  el.classList.add('show');
  if (toastTimer) clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.remove('show'), 3800);
}

// ── Login: trade actions ask for the password once, then continue ─────────
let loginWaiter = null;

function postJson(url, body) {
  return fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  }).then(r => r.json());
}

function postTrade(url, body) {
  return postJson(url, body).then(res => {
    if (!res.login_required) return res;
    return askLogin().then(ok => ok ? postTrade(url, body) : { ok: false, error: 'Login cancelled' });
  });
}

function askLogin() {
  closeLoginModal();  // a newer action replaces one still waiting for the password
  document.getElementById('loginPwdInput').value = '';
  document.getElementById('loginErr').style.display = 'none';
  document.getElementById('loginModal').classList.add('open');
  setTimeout(() => document.getElementById('loginPwdInput').focus(), 50);
  return new Promise(resolve => { loginWaiter = resolve; });
}

function closeLoginModal(loggedIn = false) {
  document.getElementById('loginModal')?.classList.remove('open');
  if (loginWaiter) loginWaiter(loggedIn);
  loginWaiter = null;
}

function submitLogin(e) {
  e.preventDefault();
  const errEl = document.getElementById('loginErr');
  const showErr = msg => { errEl.textContent = msg; errEl.style.display = 'block'; };
  postJson('/api/login', { password: document.getElementById('loginPwdInput').value })
    .then(res => res.ok ? closeLoginModal(true) : showErr(res.error || 'Login failed'))
    .catch(err => showErr(String(err)));
}

function openEditTradeModal(ticket, sym, dir, entryPx, curPx, slVal, tpVal, dec) {
  document.getElementById('editTicket').value = ticket;
  document.getElementById('editEntryPrice').value = entryPx;
  document.getElementById('editModalTitle').textContent = `✏️ Edit ${dir} ${sym} (#${ticket})`;
  document.getElementById('editModalSub').textContent = `Entry: ${Number(entryPx).toFixed(dec)} · Current: ${Number(curPx).toFixed(dec)}`;
  document.getElementById('editSlInput').value = slVal != null && Number(slVal) > 0 ? Number(slVal).toFixed(dec) : '';
  document.getElementById('editTpInput').value = tpVal != null && Number(tpVal) > 0 ? Number(tpVal).toFixed(dec) : '';
  const errEl = document.getElementById('editModalErr');
  if (errEl) errEl.style.display = 'none';
  document.getElementById('editTradeModal')?.classList.add('open');
}

function closeEditTradeModal() {
  document.getElementById('editTradeModal')?.classList.remove('open');
}

function setEditSlBreakEven() {
  const ep = document.getElementById('editEntryPrice')?.value;
  if (ep) document.getElementById('editSlInput').value = ep;
}

function submitEditTrade() {
  const ticket = document.getElementById('editTicket').value;
  const slRaw  = document.getElementById('editSlInput').value.trim();
  const tpRaw  = document.getElementById('editTpInput').value.trim();
  const btn    = document.getElementById('editSaveBtn');
  const errEl  = document.getElementById('editModalErr');
  if (btn) btn.textContent = '⏳ Saving...';
  postTrade('/api/position/modify', {
      ticket,
      sl: slRaw === '' ? 0 : Number(slRaw),
      tp: tpRaw === '' ? 0 : Number(tpRaw),
    })
    .then(res => {
      if (btn) btn.textContent = '💾 Save SL / TP';
      if (!res.ok) {
        if (errEl) {
          errEl.textContent = res.error || 'Failed to update SL/TP';
          errEl.style.display = 'block';
        }
        return;
      }
      closeEditTradeModal();
      showToast(res.message || `Updated #${ticket}`);
      refreshLiveState();
      if (chartSource === 'mt5') renderMt5Chart(false);
    })
    .catch(err => {
      if (btn) btn.textContent = '💾 Save SL / TP';
      if (errEl) {
        errEl.textContent = String(err);
        errEl.style.display = 'block';
      }
    });
}

function quickBreakEven(ticket, sym, entryPx, tpVal) {
  postTrade('/api/position/modify', {
      ticket,
      sl: Number(entryPx),
      tp: tpVal != null ? Number(tpVal) : 0,
    })
    .then(res => {
      if (!res.ok) {
        showToast(res.error || 'Break-Even rejected by broker (price may be on wrong side of entry)', true);
        return;
      }
      showToast(`Locked Break-Even SL on #${ticket} (${sym}) @ ${entryPx}`);
      refreshLiveState();
      if (chartSource === 'mt5') renderMt5Chart(false);
    })
    .catch(e => showToast(String(e), true));
}

function openCloseTradeModal(ticket, sym, dir, vol, pnl) {
  document.getElementById('closeTicket').value = ticket;
  document.getElementById('closeFullVol').value = vol;
  document.getElementById('closeModalTitle').textContent = `✖ Close ${dir} ${sym} (#${ticket})`;
  const pnlStr = (pnl >= 0 ? '+' : '') + Number(pnl).toFixed(2);
  document.getElementById('closeModalSub').textContent = `Size: ${vol} lots · Live P&L: ${pnlStr} JPY`;
  const fullBtn = document.getElementById('closeFullBtn');
  if (fullBtn) fullBtn.textContent = `✖ Close 100% (${vol} lots)`;
  const halfBtn = document.getElementById('closeHalfBtn');
  if (halfBtn) {
    const halfVol = Math.round((Number(vol) / 2) * 100) / 100;
    if (halfVol >= 0.01 && halfVol < Number(vol)) {
      halfBtn.style.display = 'inline-flex';
      halfBtn.textContent = `✂️ Close 50% (${halfVol.toFixed(2)} lots)`;
    } else {
      halfBtn.style.display = 'none';
    }
  }
  const errEl = document.getElementById('closeModalErr');
  if (errEl) errEl.style.display = 'none';
  document.getElementById('closeTradeModal')?.classList.add('open');
}

function closeCloseTradeModal() {
  document.getElementById('closeTradeModal')?.classList.remove('open');
}

function submitCloseTrade(ratio = 1.0) {
  const ticket = document.getElementById('closeTicket').value;
  const fullVol = Number(document.getElementById('closeFullVol').value || 0.01);
  const closeVol = ratio >= 0.99 ? fullVol : Math.max(0.01, Math.round((fullVol * ratio) * 100) / 100);
  const errEl = document.getElementById('closeModalErr');
  const fullBtn = document.getElementById('closeFullBtn');
  if (fullBtn) fullBtn.textContent = '⏳ Closing on MT5...';
  postTrade('/api/position/close', { ticket, volume: closeVol })
    .then(res => {
      if (!res.ok) {
        if (fullBtn) fullBtn.textContent = `✖ Close 100% (${fullVol} lots)`;
        if (errEl) {
          errEl.textContent = res.error || 'Failed to close trade';
          errEl.style.display = 'block';
        }
        return;
      }
      closeCloseTradeModal();
      showToast(res.message || `Closed #${ticket}`);
      refreshLiveState();
      if (chartSource === 'mt5') renderMt5Chart(false);
    })
    .catch(err => {
      if (fullBtn) fullBtn.textContent = `✖ Close 100% (${fullVol} lots)`;
      if (errEl) {
        errEl.textContent = String(err);
        errEl.style.display = 'block';
      }
    });
}

function bulkClosePositions(filterMode) {
  const label = filterMode === 'WINNERS' ? 'all winning open positions' : 'ALL open positions';
  if (!confirm(`Are you sure you want to close ${label} immediately at market?`)) return;
  postTrade('/api/position/close_all', { filter: filterMode })
    .then(res => {
      showToast(res.message || `Closed ${res.closed_count || 0} trade(s)`, !res.ok);
      refreshLiveState();
      if (chartSource === 'mt5') renderMt5Chart(false);
    })
    .catch(e => showToast(String(e), true));
}

// ── Chart of one closed trade ─────────────────────────────────────────────
let tradeChart = null;
let tradeChartTicket = null;

function closeTradeChart() {
  document.getElementById('tradeChartModal').classList.remove('open');
  tradeChartTicket = null;
  if (tradeChart) { tradeChart.remove(); tradeChart = null; }
}

function openTradeChart(ticket) {
  closeTradeChart();
  tradeChartTicket = ticket;
  const body = document.getElementById('tradeChartBody');
  document.getElementById('tradeChartTitle').textContent = `Trade #${ticket}`;
  document.getElementById('tradeChartSub').textContent = '';
  body.innerHTML = '<div class="muted" style="padding:40px;text-align:center">Loading…</div>';
  document.getElementById('tradeChartModal').classList.add('open');
  fetch(`/api/trades/${encodeURIComponent(ticket)}/chart`)
    .then(r => r.json())
    .then(d => {
      if (tradeChartTicket !== ticket) return;  // closed, or another trade was opened
      if (d.error) throw new Error(d.error);
      renderTradeDetails(d, body);
    })
    .catch(e => {
      if (tradeChartTicket === ticket) body.innerHTML = `<div class="red" style="padding:30px">${esc(e.message)}</div>`;
    });
}

function renderTradeDetails(d, body) {
  const t = d.trade, c = d.costs, dec = t.decimals;
  const px = v => v == null ? '—' : Number(v).toFixed(dec);
  const signed = (v, n, unit = '') => v == null ? '—' : (v > 0 ? '+' : '') + Number(v).toFixed(n) + unit;
  const when = iso => String(iso).slice(0, 19).replace('T', ' ');
  document.getElementById('tradeChartTitle').textContent = `${t.direction} ${t.friendly_name} (#${t.ticket})`;
  document.getElementById('tradeChartSub').textContent = `${when(t.open_time)} → ${when(t.close_time)} UTC`;

  const fact = (label, value, cls = '') =>
    `<div><div class="stat-mini-lbl">${label}</div><div class="num ${cls}" style="font-weight:800;margin-top:2px">${esc(value)}</div></div>`;
  const slip = v => v == null ? 'not measured' : v > 0 ? `${px(v)} worse` : v < 0 ? `${px(-v)} better` : 'none';
  const who = { start: 'Start', bot: 'Bot', other: 'By hand' };
  const moves = t.stop_moves.map(m =>
    `<tr><td class="num">${esc(when(m.moved_at))}</td><td class="num">${esc(px(m.sl))}</td>` +
    `<td class="num">${esc(px(m.tp))}</td><td>${esc(who[m.source] || m.source)}</td></tr>`).join('');

  const hasChart = d.chart.bars.length > 0 && window.LightweightCharts;
  body.innerHTML = (hasChart ? `
    <div class="trade-chart" id="tradeChartBox"></div>
    <div class="trade-key">
      <span><i style="background:#a855f7"></i>Entry to exit</span>
      <span><i style="background:#ef4444"></i>SL</span>
      <span><i style="background:#22c55e"></i>TP</span>
      <span><i style="background:#38bdf8"></i>EMA 20</span>
      <span><i style="background:#f59e0b"></i>EMA 50</span>
      <span>15-minute bars, UTC</span>
    </div>` : `
    <div class="muted" style="padding:30px;text-align:center">${d.chart.bars.length
      ? 'The chart library could not be loaded. Check the internet connection.'
      : 'No price bars were found for this trade, in MT5 or in the bars the bot saved.'}</div>`) + `
    <div class="trade-facts">
      ${fact('Entry → Exit', `${px(t.entry_price)} → ${px(t.exit_price)}`)}
      ${fact('Closed by', t.exit_reason || '—')}
      ${fact('Profit (account currency)', signed(t.profit, 2), t.profit > 0 ? 'green' : t.profit < 0 ? 'red' : '')}
      ${fact('Result', signed(t.true_rr, 2, 'R'), t.true_rr > 0 ? 'green' : t.true_rr < 0 ? 'red' : '')}
      ${fact('Spread at entry', c.spread_entry == null ? 'not measured' : px(c.spread_entry))}
      ${fact('Slippage at entry', slip(c.slippage_entry))}
      ${fact('Slippage at exit', slip(c.slippage_exit))}
      ${fact('Total cost', c.cost_r == null ? 'not measured' : Number(c.cost_r).toFixed(2) + 'R')}
    </div>
    <div style="font-weight:800;font-size:14px;margin-bottom:4px">SL and TP changes</div>
    ${moves ? `<table class="trade-moves"><thead><tr><th>Time (UTC)</th><th>SL</th><th>TP</th><th>Set by</th></tr></thead><tbody>${moves}</tbody></table>`
            : '<div class="muted" style="font-size:13px">Not recorded for this trade. The lines show the starting levels.</div>'}`;
  if (hasChart) drawTradeChart(d.chart, t, document.getElementById('tradeChartBox'));
}

function drawTradeChart(c, t, box) {
  const isLight = document.documentElement.getAttribute('data-theme') === 'light';
  const LC = LightweightCharts;
  const grid = { color: isLight ? 'rgba(148,163,184,0.2)' : 'rgba(148,163,184,0.1)' };
  const border = isLight ? '#cbd5e1' : '#2e3f59';
  tradeChart = LC.createChart(box, {
    autoSize: true,
    layout: {
      background: { type: 'solid', color: isLight ? '#f8fafc' : '#151f32' },
      textColor: isLight ? '#475569' : '#94a3b8',
      fontSize: 11,
    },
    grid: { vertLines: grid, horzLines: grid },
    crosshair: { mode: LC.CrosshairMode.Normal },
    rightPriceScale: { borderColor: border },
    timeScale: { borderColor: border, timeVisible: true, secondsVisible: false },
  });
  const priceFormat = { type: 'price', precision: t.decimals, minMove: Math.pow(10, -t.decimals) };
  const line = (data, color, extra = {}) => {
    const s = tradeChart.addLineSeries({
      color, lineWidth: 2, priceFormat, priceLineVisible: false, lastValueVisible: false,
      crosshairMarkerVisible: false, ...extra,
    });
    s.setData(data);
    return s;
  };
  tradeChart.addCandlestickSeries({
    upColor: '#22c55e', downColor: '#ef4444', borderVisible: false,
    wickUpColor: '#22c55e', wickDownColor: '#ef4444', priceFormat,
    priceLineVisible: false, lastValueVisible: false,
  }).setData(c.bars);
  line(c.ema20, '#38bdf8', { lineWidth: 1 });
  line(c.ema50, '#f59e0b', { lineWidth: 1 });
  line(c.sl_line, '#ef4444', { lineType: LC.LineType.WithSteps });
  line(c.tp_line, '#22c55e', { lineType: LC.LineType.WithSteps });
  if (c.exit_bar > c.entry_bar) {
    line([{ time: c.entry_bar, value: t.entry_price }, { time: c.exit_bar, value: t.exit_price }],
         '#a855f7', { lineStyle: LC.LineStyle.Dashed });
  }
  // A dot at the exact price; the labels sit on the candles so they do not overlap.
  const dot = (time, value, text, above) => line([{ time, value }], '#a855f7').setMarkers([
    { time, position: 'inBar', shape: 'circle', color: '#a855f7', size: 1 },
    { time, position: above ? 'aboveBar' : 'belowBar', shape: above ? 'arrowDown' : 'arrowUp', color: '#a855f7', text },
  ]);
  const up = t.exit_price >= t.entry_price;
  dot(c.entry_bar, t.entry_price, 'Entry', !up);
  dot(c.exit_bar, t.exit_price, `Exit (${t.exit_reason || '—'})`, up);
  tradeChart.timeScale().fitContent();
}

// ── Restart Password Modal, Phone Modal & Mobile Navigation ───────────────
function openRestartModal() {
  const m = document.getElementById('restartModal');
  m.classList.add('open');
  setTimeout(() => document.getElementById('restartPwdInput')?.focus(), 50);
}
function closeRestartModal() {
  document.getElementById('restartModal')?.classList.remove('open');
}
function openPhoneModal() {
  document.getElementById('phoneModal')?.classList.add('open');
}
function closePhoneModal() {
  document.getElementById('phoneModal')?.classList.remove('open');
}
function copyPhoneUrl(btn) {
  const inp = document.getElementById('phoneUrlInput');
  if (!inp) return;
  navigator.clipboard?.writeText(inp.value).catch(() => {
    inp.select();
    document.execCommand('copy');
  });
  const orig = btn.textContent;
  btn.textContent = '✅ Copied!';
  setTimeout(() => { btn.textContent = orig; }, 1500);
}
function scrollToSection(id, btn) {
  document.querySelectorAll('.mob-nav-btn').forEach(b => b.classList.remove('active'));
  if (btn) btn.classList.add('active');
  const el = document.getElementById(id);
  if (el) {
    const y = el.getBoundingClientRect().top + window.pageYOffset - 72;
    window.scrollTo({ top: Math.max(0, y), behavior: 'smooth' });
  }
}
document.addEventListener('keydown', e => {
  if (e.key === 'Escape') {
    closeRestartModal();
    closePhoneModal();
    closeTradeChart();
    closeEditTradeModal();
    closeCloseTradeModal();
    closeLoginModal();
  }
});
</script>
</body>
</html>
"""

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    host = os.environ.get("HOST", "0.0.0.0")
    lan_ip = _get_lan_ip()
    print(f"Dashboard (PC)    -> http://127.0.0.1:{port}")
    print(f"Dashboard (Phone) -> http://{lan_ip}:{port}")
    app.run(host=host, port=port, debug=False)
