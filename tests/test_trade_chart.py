"""The chart, the costs and the exports of closed trades, also on a database of an older version."""
from __future__ import annotations

import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
import fake_mt5  # noqa: E402

fake = fake_mt5.install()
import dashboard  # noqa: E402
import export_training_data  # noqa: E402
import monitor_actor  # noqa: E402

BAR = 900
OPENED = int(datetime(2026, 12, 1, 10, tzinfo=timezone.utc).timestamp())


def iso(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def bars(n_before=100, n_after=100):
    return [{"time": OPENED + BAR * i, "open": 2000.0, "high": 2012.0, "low": 1995.0, "close": 2005.0}
            for i in range(-n_before, n_after)]


@pytest.fixture
def db(tmp_path, monkeypatch):
    """The trades table as the previous version made it, with one closed trade in it."""
    path = tmp_path / "trading_mt5.db"
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE trades (id INTEGER PRIMARY KEY AUTOINCREMENT, ticket TEXT UNIQUE, symbol TEXT, "
        "direction TEXT, open_time TEXT, close_time TEXT, entry_price REAL, exit_price REAL, "
        "lot_size REAL, profit REAL, exit_reason TEXT, rr_ratio REAL, sl REAL, tp REAL, "
        "fast_ema REAL, slow_ema REAL, atr_entry REAL, mae REAL, mfe REAL, duration_sec REAL)")
    conn.execute(
        "INSERT INTO trades (ticket, symbol, direction, open_time, close_time, entry_price, exit_price, "
        "lot_size, profit, exit_reason, sl, tp) VALUES ('5','GOLD','BUY',?,?,2000,2010,0.01,1500,'SL',1990,2020)",
        (iso(OPENED + 60), iso(OPENED + 4 * BAR + 60)))
    conn.commit()
    conn.close()
    monkeypatch.setattr(dashboard, "DB_PATH", path)
    monkeypatch.setattr(dashboard, "_HAS_MT5", False)
    monkeypatch.setattr(monitor_actor, "_DATA_DIR", tmp_path)
    monkeypatch.setattr(export_training_data, "_DB_PATH", path)
    monkeypatch.setattr(export_training_data, "_BARS_DIR", tmp_path / "bars")
    return path


@pytest.fixture
def upgraded(db):
    """The same database after the new bot ran on it."""
    monitor = monitor_actor.MonitorActor(monitor_actor.MonitorActorConfig())
    monitor._init_db()
    monitor._on_execution_cost({"ticket": "5", "leg": "entry", "spread": 0.4, "slippage": 0.2})
    monitor._on_execution_cost({"ticket": "5", "leg": "exit", "spread": None, "slippage": 0.4})
    with sqlite3.connect(db) as conn:
        conn.executemany(
            "INSERT INTO stop_moves (ticket, moved_at, sl, tp, source) VALUES ('5',?,?,?,?)",
            [(iso(OPENED + 61), 1989.0, 2020.0, "start"), (iso(OPENED + 62), 1990.0, 2020.0, "bot"),
             (iso(OPENED + 2 * BAR + 5), 2000.0, 2020.0, "bot"),
             (iso(OPENED + 3 * BAR + 5), 2010.0, None, "other")])
    return monitor


def client():
    return dashboard.app.test_client()


def test_older_database_still_works_before_the_bot_restarts(db, monkeypatch):
    monkeypatch.setattr(dashboard, "_mt5_trade_bars", lambda *_a: bars())
    d = client().get("/api/trades/5/chart").json
    assert d["costs"]["cost_r"] is None and d["trade"]["stop_moves"] == []
    assert {p["value"] for p in d["chart"]["sl_line"]} == {1990.0}
    assert "📈 Chart" in client().get("/").text
    assert client().get("/api/trades/csv").text.count("\n") == 2
    assert len(export_training_data.add_trade_features(export_training_data.load_trades())) == 1


def test_chart_follows_the_stop(upgraded, monkeypatch):
    monkeypatch.setattr(dashboard, "_mt5_trade_bars", lambda *_a: bars())
    d = client().get("/api/trades/5/chart").json
    c = d["chart"]
    assert (c["entry_bar"], c["exit_bar"]) == (OPENED, OPENED + 4 * BAR)
    assert [p["value"] for p in c["sl_line"]] == [1990.0, 1990.0, 2000.0, 2010.0, 2010.0]
    assert [p.get("value") for p in c["tp_line"]] == [2020.0, 2020.0, 2020.0, None, None]
    assert len(c["bars"]) == len(c["ema20"]) == 50 + 5 + 50
    # (0.4 spread + 0.2 + 0.4 slippage) / 10 points of risk
    assert d["costs"]["cost_r"] == pytest.approx(0.1)
    assert "Trading costs" in client().get("/").text
    assert client().get("/api/trades/csv").text.splitlines()[1].endswith("0.4,0.2,,0.4,0.1")


def test_bars_from_mt5_are_in_utc(db, monkeypatch):
    monkeypatch.setattr(dashboard, "mt5", fake)
    monkeypatch.setattr(dashboard, "_HAS_MT5", True)
    fake.closes["GOLD"] = [2000.0] * 40
    newest = fake.now_bar - fake_mt5.BROKER_OFFSET
    got = dashboard._mt5_trade_bars("GOLD", newest - 10 * BAR, newest - 5 * BAR)
    assert [b["time"] for b in got] == [newest - BAR * i for i in range(10, 4, -1)]


def test_saved_bars_are_used_without_mt5(db, tmp_path):
    (tmp_path / "bars").mkdir()
    frame = pd.DataFrame(bars()).rename(columns={"time": "ts_event_ns"})
    frame["ts_event_ns"] *= 1_000_000_000
    frame = frame.assign(symbol="GOLD", bar_type="GOLD.FXPRO-15-MINUTE-LAST-EXTERNAL", is_utc=True)
    frame.to_parquet(tmp_path / "bars" / "bars_s1_00000.parquet")
    assert client().get("/api/trades/5/chart").json["chart"]["entry_bar"] == OPENED


def test_trade_without_bars_or_unknown(db):
    assert client().get("/api/trades/5/chart").json["chart"] == {"bars": []}
    assert client().get("/api/trades/99/chart").status_code == 404


def test_stop_moves_survive_a_restart(upgraded, db):
    again = monitor_actor.MonitorActor(monitor_actor.MonitorActorConfig())
    state = {"sl": 2010.0, "tp": None, "profit": 0.0, "set_by_bot": False}
    again._on_position_states({5: state})                  # unchanged: nothing new to save
    again._on_position_states({5: state | {"sl": 2012.0}})  # moved while the bot was off
    moves = again._db_query("SELECT sl, source FROM stop_moves ORDER BY id")
    assert len(moves) == 5 and moves[-1] == {"sl": 2012.0, "source": "other"}


def test_training_export_has_the_costs(upgraded):
    row = export_training_data.add_trade_features(export_training_data.load_trades()).iloc[0]
    assert row["cost_r"] == pytest.approx(0.1) and row["stop_moves"] == 3
