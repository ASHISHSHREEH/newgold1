"""Trades that closed while the bot was down are completed from MT5 deal history."""
from __future__ import annotations

import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
import fake_mt5  # noqa: E402

fake = fake_mt5.install()
import monitor_actor  # noqa: E402


def make_monitor(tmp_path, monkeypatch, tickets):
    monkeypatch.setattr(monitor_actor, "_DATA_DIR", tmp_path)
    monitor = monitor_actor.MonitorActor(monitor_actor.MonitorActorConfig())
    monitor._init_db()
    for t in tickets:
        monitor._db_exec(
            "INSERT INTO trades (ticket, symbol, direction, open_time, entry_price, sl) "
            "VALUES (?, 'GOLD', 'BUY', '2026-12-01T10:00:00+00:00', 2000.0, 1990.0)", (t,))
    return monitor


def test_backfill(tmp_path, monkeypatch):
    t_in = datetime(2026, 12, 1, 12, tzinfo=timezone.utc).timestamp()  # broker clock, UTC+2
    fake.add_deal(1, 0, 2000.0, 0.02, broker_time=t_in)
    fake.add_deal(1, 1, 2010.0, 0.01, 1500.0, broker_time=t_in + 600)
    fake.add_deal(1, 1, 2020.0, 0.01, 3000.0, reason=fake.DEAL_REASON_TP, broker_time=t_in + 3600)
    fake.add_deal(2, 0, 2000.0, 0.01, broker_time=t_in)
    fake.positions[2] = fake_mt5.NS(ticket=2)  # still open
    monitor = make_monitor(tmp_path, monkeypatch, ["1", "2", "3"])  # 3: unknown to MT5

    monitor._backfill_closed_trades()

    rows = {r["ticket"]: r for r in monitor._db_query("SELECT * FROM trades")}
    assert rows["1"]["close_time"] == "2026-12-01T11:00:00+00:00"  # real UTC
    assert rows["1"]["exit_price"] == 2015.0
    assert rows["1"]["profit"] == 4500.0
    assert rows["1"]["exit_reason"] == "TP"
    assert rows["1"]["rr_ratio"] == 1.5
    assert rows["2"]["close_time"] is None
    assert rows["3"]["close_time"] is None


def test_state_file_is_written_while_another_program_reads_it(tmp_path, monkeypatch):
    source, target = tmp_path / "new", tmp_path / "state.json"
    source.write_text("new")
    target.write_text("old")
    real, refusals = monitor_actor.Path.replace, [1, 1]

    def replace(self, to):
        if refusals:
            refusals.pop()
            raise PermissionError(5, "Access is denied")  # what Windows answers
        return real(self, to)

    monkeypatch.setattr(monitor_actor.Path, "replace", replace)
    monitor_actor._replace_file(source, target)
    assert target.read_text() == "new"
