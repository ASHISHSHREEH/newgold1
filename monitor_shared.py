"""
Shared in-process state between the strategy and MonitorActor.

The strategy writes close-reasons and current SL/TP here; the MonitorActor
reads them when processing position events.  Everything is module-level and
protected by a plain lock — both the strategy and the actor run on the same
asyncio event loop thread, so locking is defensive only.
"""
from __future__ import annotations

import threading
from collections import deque
from datetime import datetime, timezone

_lock = threading.Lock()

# PositionId string → reason string ("TP", "SL", "EMA", "SHUTDOWN")
_close_reasons: dict[str, str] = {}

# PositionId string → {"sl": float|None, "tp": float|None}
_pos_sltp: dict[str, dict] = {}

# PositionId string → {"fast_ema","slow_ema","atr"} captured at entry (ML features)
_entry_features: dict[str, dict] = {}

# PositionId string → {"mae","mfe"}: running max adverse / favorable excursion
# in price points over the life of the trade (ML labels)
_excursions: dict[str, dict] = {}

# Symbol string → live indicator/signal state from EMACross strategy
_symbol_signals: dict[str, dict] = {}

# Rolling live activity feed (newest first, up to 80 events)
_activity_feed: deque[dict] = deque(maxlen=80)


def record_close_reason(pos_id: str, reason: str) -> None:
    with _lock:
        _close_reasons[pos_id] = reason


def pop_close_reason(pos_id: str, default: str = "CLOSED") -> str:
    with _lock:
        return _close_reasons.pop(pos_id, default)


def update_pos_sltp(pos_id: str, sl: float | None, tp: float | None) -> None:
    with _lock:
        _pos_sltp[pos_id] = {"sl": sl, "tp": tp}


def get_pos_sltp(pos_id: str) -> dict:
    with _lock:
        return dict(_pos_sltp.get(pos_id, {"sl": None, "tp": None}))


def remove_pos_sltp(pos_id: str) -> None:
    with _lock:
        _pos_sltp.pop(pos_id, None)


def record_entry_features(pos_id: str, features: dict) -> None:
    with _lock:
        _entry_features[pos_id] = dict(features)


def pop_entry_features(pos_id: str) -> dict:
    with _lock:
        return _entry_features.pop(pos_id, {})


def update_excursion(pos_id: str, mae: float, mfe: float) -> None:
    with _lock:
        _excursions[pos_id] = {"mae": mae, "mfe": mfe}


def pop_excursion(pos_id: str) -> dict:
    with _lock:
        return _excursions.pop(pos_id, {})


def get_excursion(pos_id: str) -> dict:
    with _lock:
        return dict(_excursions.get(pos_id, {}))


def update_symbol_signal(symbol: str, data: dict) -> None:
    """Update live strategy indicators (fast_ema, slow_ema, atr, trend, warmup) for a symbol."""
    with _lock:
        cur = _symbol_signals.get(symbol, {})
        cur.update(data)
        cur["updated_at"] = datetime.now(timezone.utc).isoformat()
        _symbol_signals[symbol] = cur


def get_all_symbol_signals() -> dict[str, dict]:
    with _lock:
        return {k: dict(v) for k, v in _symbol_signals.items()}


def push_activity(
    kind: str,
    message: str,
    symbol: str = "",
    level: str = "INFO",
) -> None:
    """Append a structured live event to the in-memory activity ring buffer."""
    now_iso = datetime.now(timezone.utc).isoformat()
    entry = {
        "ts": now_iso,
        "time_short": now_iso[11:19] + " UTC",
        "kind": kind.upper(),
        "symbol": symbol,
        "level": level.upper(),
        "message": message,
    }
    with _lock:
        _activity_feed.appendleft(entry)


def get_activity_feed(limit: int = 50) -> list[dict]:
    with _lock:
        return list(_activity_feed)[:limit]
