"""End-to-end tests: the real run_live.py node, strategy, monitor and MT5 adapter
against a simulated terminal (tests/fake_mt5.py). Nothing here can reach a broker.

Run:  .venv\\Scripts\\python -m pytest tests/test_live_node.py

Nautilus allows one TradingNode per process, so each scenario runs in its own.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

DOWN = [2300.0 - i for i in range(300)]
UP = [1700.0 + i for i in range(300)]


def wait_for(cond, secs=25.0):
    end = time.monotonic() + secs
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.05)
    return False


# ── Scenarios (run in the child process) ─────────────────────────────────────

def open_by_cross(fake):
    """Push one strong up bar after a decline, which makes the fast EMA cross up."""
    time.sleep(2)  # let the warmup finish
    fake.closes["GOLD"].append(2600.0)
    assert wait_for(lambda: fake.positions), "a new golden cross should open a trade"
    time.sleep(1.5)


def scenario_restart_in_uptrend(fake, _node):
    time.sleep(3)
    fake.closes["GOLD"].append(2001.0)
    time.sleep(3)
    return {"opened": len(fake.positions)}


def scenario_refused_close(fake, _node):
    open_by_cross(fake)
    fake.refuse_closes = 1
    fake.closes["GOLD"].append(1500.0)  # through the stop
    closed = wait_for(lambda: not fake.positions)
    time.sleep(1.5)
    return {"closed": closed, "attempts": fake.close_attempts}


def scenario_shutdown(fake, _node):
    open_by_cross(fake)
    return {}


def scenario_shutdown_refused(fake, _node):
    open_by_cross(fake)
    fake.refuse_closes = 2
    return {}


def stop_of(fake, ticket):
    return fake.positions[ticket].sl


def setup_adopt(fake):
    fake.add_position(501, price=1990.0, volume=0.02, sl=1970.0, tp=2030.0)
    fake.add_position(502, price=1990.0, volume=0.05, sl=1800.0, magic=0)  # opened by hand


def scenario_adopt(fake, _node):
    """An open trade is managed again: breakeven, trailing, and the broker stop follows."""
    time.sleep(3)
    fake.closes["GOLD"].append(2015.0)
    moved = wait_for(lambda: stop_of(fake, 501) == 1995.0, 8)
    fake.positions[501].sl = 1998.0  # moved by hand
    time.sleep(2)
    fake.closes["GOLD"].append(2010.0)
    time.sleep(3)
    return {"moved": moved, "manual_kept": stop_of(fake, 501), "other": stop_of(fake, 502)}


def setup_adopt_after_exit(fake):
    fake.add_position(501, price=2300.0, sl=1500.0, tp=2800.0)


def scenario_adopt_after_exit(fake, _node):
    """The market turned down while the bot was away, so the trade is closed."""
    return {"closed": wait_for(lambda: not fake.positions, 10)}


def scenario_external_close(fake, _node):
    open_by_cross(fake)
    ticket, p = next(iter(fake.positions.items()))
    fake.close_at_broker(ticket, 2550.0, fake.DEAL_REASON_EXPERT, volume=0.01)
    time.sleep(2.5)
    fake.close_at_broker(ticket, 2500.0, fake.DEAL_REASON_SL)
    time.sleep(2.5)
    return {"own_closes": fake.close_attempts}


def setup_costs(fake):
    fake.spread, fake.slip = 0.4, 0.2


def scenario_costs(fake, _node):
    """A trade whose stop is moved by the bot, then by hand, and then hit at the broker."""
    open_by_cross(fake)
    ticket = next(iter(fake.positions))
    start = stop_of(fake, ticket)
    fake.closes["GOLD"].append(2700.0)
    assert wait_for(lambda: stop_of(fake, ticket) > 2600.0, 8), "the bot should trail the stop"
    trailed = stop_of(fake, ticket)
    time.sleep(1.5)
    fake.positions[ticket].sl = 2640.0
    time.sleep(1.5)
    fake.close_at_broker(ticket, 2639.5, fake.DEAL_REASON_SL)
    time.sleep(2.5)
    return {"start": start, "trailed": trailed}


def setup_bot_exit_costs(fake):
    fake.spread, fake.lose_replies = 0.4, 1


def scenario_bot_exit_costs(fake, _node):
    open_by_cross(fake)
    fake.slip = 0.3
    fake.closes["GOLD"].append(1500.0)
    closed = wait_for(lambda: not fake.positions, 15)
    time.sleep(1.5)
    return {"closed": closed}


def scenario_lost_replies(fake, _node):
    fake.lose_replies = 1
    open_by_cross(fake)
    opened = len(fake.positions)
    fake.lose_replies = 1
    fake.closes["GOLD"].append(1500.0)
    closed = wait_for(lambda: not fake.positions, 15)
    time.sleep(2)
    return {"opened": opened, "closed": closed, "attempts": fake.close_attempts}


def scenario_partial_fills(fake, _node):
    fake.partial = 0.02
    open_by_cross(fake)
    volume = next(iter(fake.positions.values())).volume
    fake.partial = 0.01
    fake.closes["GOLD"].append(1500.0)
    closed = wait_for(lambda: not fake.positions, 15)
    time.sleep(1.5)
    return {"volume": volume, "closed": closed, "attempts": fake.close_attempts}


def scenario_bars(fake, _node):
    time.sleep(3)
    fake.closes["GOLD"].extend([2001.0, 2002.0, 2003.0])  # two were missed
    time.sleep(2)
    return {}


def setup_late_history(fake):
    setup_adopt(fake)
    fake.no_history = 1


def scenario_late_history(fake, _node):
    """MT5 answers the first history request with nothing: the open trade must still
    be managed once it arrives, and a bar that closed meanwhile is not counted twice."""
    fake.closes["GOLD"].append(2005.0)
    time.sleep(6)
    fake.closes["GOLD"].append(2015.0)
    return {"moved": wait_for(lambda: stop_of(fake, 501) == 1995.0, 8)}


def scenario_short_refused_close(fake, _node):
    """run_live_short.py: sells the first breakdown after a start, and retries a refused close."""
    time.sleep(2)
    fake.closes["BITCOIN"].append(1900.0)
    assert wait_for(lambda: fake.positions), "a breakdown should open a short"
    time.sleep(1.5)
    side = next(iter(fake.positions.values())).type
    fake.refuse_closes = 1
    fake.closes["BITCOIN"].append(2500.0)  # through the stop
    closed = wait_for(lambda: not fake.positions, 15)
    time.sleep(1)
    return {"side": side, "closed": closed, "attempts": fake.close_attempts}


def scenario_short_shutdown_refused(fake, _node):
    time.sleep(2)
    fake.closes["BITCOIN"].append(1900.0)
    assert wait_for(lambda: fake.positions)
    time.sleep(1.5)
    fake.refuse_closes = 2
    return {}


def setup_stop_too_close(fake):
    fake.min_stop = 90.0  # the bot wants its stop about 66 below the price


def scenario_stop_too_close(fake, _node):
    """The entry goes in with a wider stop; the bot still leaves at its own stop."""
    open_by_cross(fake)
    p = next(iter(fake.positions.values()))
    opened = {"refused": fake.refused_stops, "volume": p.volume, "sl": p.sl}
    fake.closes["GOLD"].append(2620.0)
    time.sleep(3)
    kept = p.sl
    fake.closes["GOLD"].append(2520.0)  # past the bot's stop, not past the broker's
    closed = wait_for(lambda: not fake.positions, 8)
    time.sleep(1.5)
    return {**opened, "kept": kept, "closed": closed}


def setup_stop_never_accepted(fake):
    fake.min_stop = 1000.0


def scenario_stop_never_accepted(fake, _node):
    time.sleep(2)
    fake.closes["GOLD"].append(2600.0)
    time.sleep(3)
    return {"opened": len(fake.positions), "refused": fake.refused_stops}


def setup_short_stop_too_close(fake):
    fake.min_stop, fake.spread = 15.0, 0.4


def scenario_short_stop_too_close(fake, _node):
    time.sleep(2)
    fake.closes["BITCOIN"].append(1900.0)
    assert wait_for(lambda: fake.positions), "a breakdown should open a short"
    p = next(iter(fake.positions.values()))
    return {"refused": fake.refused_stops, "distance": p.sl - 1900.4}


def lost_today(fake, magic, profit):
    """A trade of the bot with this magic number, closed today from the dashboard (no magic)."""
    fake.add_deal(magic, fake.DEAL_ENTRY_IN, 2300.0, 0.1, magic=magic)
    fake.add_deal(magic, fake.DEAL_ENTRY_OUT, 2300.0, 0.1, profit=profit, type=1)
    fake.balance += profit


def scenario_own_loss(fake, _node):
    time.sleep(2)
    fake.closes["GOLD"].append(2600.0)
    wait_for(lambda: fake.positions, 5)
    return {"opened": len(fake.positions)}


def scenario_short_own_loss(fake, _node):
    time.sleep(2)
    fake.closes["BITCOIN"].append(1900.0)
    wait_for(lambda: fake.positions, 5)
    return {"opened": len(fake.positions)}


# Of the 100,000 at the start of the day, the bot lost 7% and the other one 1%, or the reverse.
def setup_own_loss(fake):
    lost_today(fake, 20001, -7_000.0)
    lost_today(fake, 20002, -1_000.0)


def setup_short_own_loss(fake):
    lost_today(fake, 20002, -7_000.0)
    lost_today(fake, 20001, -1_000.0)


setup_other_loss, scenario_other_loss = setup_short_own_loss, scenario_own_loss
setup_short_other_loss, scenario_short_other_loss = setup_own_loss, scenario_short_own_loss


def scenario_short_one_per_market(fake, _node):
    """Falls three times: the second must not open a sell, the third may, after a close."""
    time.sleep(2)
    fake.closes["BITCOIN"].append(1990.0)
    assert wait_for(lambda: fake.positions), "a breakdown should open a short"
    first = next(iter(fake.positions))
    time.sleep(1.5)
    fake.closes["BITCOIN"].append(1985.0)  # not at the target yet
    time.sleep(3)
    held = list(fake.positions)
    fake.close_at_broker(first, 1985.0, fake.DEAL_REASON_SL)
    time.sleep(2.5)
    fake.closes["BITCOIN"].append(1980.0)
    reopened = wait_for(lambda: fake.positions, 6)
    return {"only_first": held == [first], "reopened": reopened}


def setup_short_adopt(fake):
    fake.add_position(601, symbol="BITCOIN", price=2010.0, sl=2100.0, tp=1950.0, magic=20002)
    fake.positions[601].type = fake.POSITION_TYPE_SELL


def scenario_short_adopt(fake, _node):
    """A sell left by a crash blocks a second one, and is closed at its target."""
    time.sleep(3)
    fake.closes["BITCOIN"].append(1990.0)
    time.sleep(3)
    held = list(fake.positions)
    fake.closes["BITCOIN"].append(1940.0)
    return {"held": held, "closed": wait_for(lambda: 601 not in fake.positions, 8)}


def setup_short_unreadable(fake):
    import run_live_short
    run_live_short.STARTUP_DEADLINE_SECS = 20.0
    fake.positions_get = lambda **_kw: None


FALL = [2000.0 - i / 10 for i in range(300)]  # small bars, so every market can be sold


def setup_short_all_markets(fake):
    for sym in ("GOLD", "WTI", "#USNDAQ100", "#USSPX500", "#Japan225"):
        fake.closes[sym] = list(FALL)
    probe = fake.order_calc_profit
    # At 0.01 lot and a stop of 3 or more, gold would lose over 1,000 yen (1%).
    fake.order_calc_profit = lambda *a: 100_000.0 if a[1] == "GOLD" else probe(*a)


def scenario_short_all_markets(fake, _node):
    """Every market breaks down at once: gold is too big, and the indices share 2 places."""
    time.sleep(3)
    for closes in fake.closes.values():
        closes.append(1900.0)
    time.sleep(5)
    return {"sold": sorted(p.symbol for p in fake.positions.values()),
            "sides": sorted({p.type for p in fake.positions.values()})}


def setup_short_no_symbol_data(fake):
    tick = fake.symbol_info_tick
    fake.symbol_info_tick = lambda sym: None if sym == "BITCOIN" and not fake.trading else tick(sym)
    fake.trading = False


def scenario_short_no_symbol_data(fake, node):
    """MT5 had no data for the market at startup, so its risk is unknown."""
    fake.trading = True
    return scenario_short_own_loss(fake, node)


def setup_leave_open(_fake):
    import live_settings
    live_settings.LONG_PARAMS.update(manage_stop=False, close_on_stop=False)


scenario_leave_open = scenario_shutdown


def setup_unreadable(fake):
    import run_live
    run_live.STARTUP_DEADLINE_SECS = 20.0
    fake.positions_get = lambda **_kw: None


def child(name: str, data_dir: Path) -> None:
    sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
    import fake_mt5
    fake = fake_mt5.install()
    fake.closes["GOLD"] = list(UP if name in ("restart_in_uptrend", "adopt", "bars", "late_history") else DOWN)

    import monitor_actor
    monitor_actor._DATA_DIR = data_dir
    monitor_actor._BARS_DIR = data_dir / "bars"
    if name.startswith("short_"):
        import run_live_short as run_live
        fake.closes["BITCOIN"] = list(DOWN)
    else:
        import run_live

    run_live.single_instance.claim = lambda _magic: None  # tests run side by side
    globals().get(f"setup_{name}", lambda _f: None)(fake)

    result = {}
    nodes = []
    real_node = run_live.TradingNode

    def make_node(config):
        nodes.append(real_node(config=config))
        return nodes[0]

    run_live.TradingNode = make_node

    def drive():
        try:
            assert wait_for(lambda: nodes and nodes[0].trader.is_running, 40)
            result.update(globals()[f"scenario_{name}"](fake, nodes[0]))
        except BaseException as exc:
            result["error"] = repr(exc)
        finally:
            # Same path as Ctrl+C / the watchdog: a signal → KeyboardInterrupt.
            import _thread
            import signal
            _thread.interrupt_main(signal.SIGINT)

    threading.Thread(target=drive, daemon=True).start()
    run_live.main()
    result["left_open"] = sum(p.magic != 0 for p in fake.positions.values())
    result["close_attempts"] = fake.close_attempts
    (data_dir / "result.json").write_text(json.dumps(result), encoding="utf-8")


def start(name: str, tmp_path: Path) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, __file__, name, str(tmp_path)], timeout=150,
                          capture_output=True, text=True, encoding="utf-8", errors="replace",
                          env={**os.environ, "PYTHONIOENCODING": "utf-8"})


def run_short(name: str, tmp_path: Path) -> dict:
    """The short bot has no monitor, so there is no trade database to read."""
    proc = start(name, tmp_path)
    out = tmp_path / "result.json"
    assert out.exists(), (proc.stdout + proc.stderr)[-6000:]
    result = json.loads(out.read_text(encoding="utf-8"))
    assert "error" not in result, result
    return result


def run(name: str, tmp_path: Path) -> tuple[dict, list[dict]]:
    import sqlite3
    proc = start(name, tmp_path)
    out = tmp_path / "result.json"
    assert out.exists(), (proc.stdout + proc.stderr)[-6000:]
    result = json.loads(out.read_text(encoding="utf-8"))
    (tmp_path / "log.txt").write_text(proc.stdout + proc.stderr, encoding="utf-8")
    assert "error" not in result, result
    conn = sqlite3.connect(tmp_path / "trading_mt5.db")
    conn.row_factory = sqlite3.Row
    trades = [dict(r) for r in conn.execute("SELECT * FROM trades")]
    conn.close()
    return result, trades


# ── Tests ────────────────────────────────────────────────────────────────────

def test_restart_in_an_uptrend_does_not_buy(tmp_path):
    result, trades = run("restart_in_uptrend", tmp_path)
    assert result["opened"] == 0
    assert trades == []


def test_refused_close_is_retried(tmp_path):
    result, trades = run("refused_close", tmp_path)
    assert result["closed"]
    assert result["attempts"] == 2
    assert [t["exit_reason"] for t in trades] == ["SL"]
    assert trades[0]["close_time"]


def test_shutdown_close_is_recorded(tmp_path):
    result, trades = run("shutdown", tmp_path)
    assert result["left_open"] == 0
    assert result["close_attempts"] == 1
    assert len(trades) == 1
    assert trades[0]["exit_reason"] == "SHUTDOWN"
    assert trades[0]["close_time"] and trades[0]["profit"] is not None


def test_refused_shutdown_close_is_retried_and_recorded(tmp_path):
    result, trades = run("shutdown_refused", tmp_path)
    assert result["left_open"] == 0
    assert result["close_attempts"] == 3
    assert [t["exit_reason"] for t in trades] == ["SHUTDOWN"]


def test_open_trade_is_adopted_after_a_restart(tmp_path):
    result, _ = run("adopt", tmp_path)
    assert result["moved"]                    # trailed, and mirrored to the broker
    assert result["manual_kept"] == 1998.0    # a stop moved by hand is not overwritten
    assert result["other"] == 1800.0          # a trade opened by hand is not touched
    assert result["left_open"] == 0


def test_missed_exit_is_made_up_after_a_restart(tmp_path):
    result, _ = run("adopt_after_exit", tmp_path)
    assert result["closed"]


def test_closes_outside_the_bot_are_recorded(tmp_path):
    result, trades = run("external_close", tmp_path)
    assert result["own_closes"] == 0
    assert len(trades) == 1
    assert trades[0]["exit_reason"] == "SL"
    assert 2500.0 < trades[0]["exit_price"] < 2550.0  # average of both closes


def rows(tmp_path: Path, table: str) -> list[dict]:
    import sqlite3
    conn = sqlite3.connect(tmp_path / "trading_mt5.db")
    conn.row_factory = sqlite3.Row
    out = [dict(r) for r in conn.execute(f"SELECT * FROM {table}")]
    conn.close()
    return out


def test_costs_and_stop_moves_are_recorded(tmp_path):
    result, trades = run("costs", tmp_path)
    ticket = trades[0]["ticket"]
    assert trades[0]["entry_price"] == 2600.6
    assert rows(tmp_path, "trade_costs") == [{
        "ticket": ticket, "spread_entry": 0.4, "slippage_entry": 0.2,
        "spread_exit": None, "slippage_exit": 0.5,  # the stop was at 2640
    }]
    moves = rows(tmp_path, "stop_moves")
    assert {m["ticket"] for m in moves} == {ticket}
    assert moves[0]["source"] == "start"
    # The first bot row can move the stop from the signal price to the real fill price.
    assert result["start"] in [m["sl"] for m in moves[:2]]
    assert [(m["sl"], m["source"]) for m in moves[-2:]] == [
        (result["trailed"], "bot"), (2640.0, "other")]
    assert round(trades[0]["sl"], 2) == result["start"]  # R is still based on the starting stop


def test_costs_of_a_close_by_the_bot_and_after_a_lost_reply(tmp_path):
    result, _ = run("bot_exit_costs", tmp_path)
    assert result["closed"]
    cost, = rows(tmp_path, "trade_costs")
    del cost["ticket"]
    assert cost == {"spread_entry": 0.4, "slippage_entry": 0.0,
                    "spread_exit": 0.4, "slippage_exit": 0.3}


def test_lost_replies_are_checked_against_the_account(tmp_path):
    result, trades = run("lost_replies", tmp_path)
    assert (result["opened"], result["closed"], result["attempts"]) == (1, True, 1)
    assert [t["exit_reason"] for t in trades] == ["SL"]


def test_partial_fills(tmp_path):
    result, trades = run("partial_fills", tmp_path)
    assert result["volume"] == 0.02
    assert result["closed"] and result["attempts"] == 2
    assert len(trades) == 1 and trades[0]["lot_size"] == 0.02


def test_each_bar_is_counted_once_and_missed_bars_arrive(tmp_path):
    run("bars", tmp_path)
    log = (tmp_path / "log.txt").read_text(encoding="utf-8")
    closes = re.findall(r"BAR GOLD\.FXPRO close=([\d.]+)", log)
    assert closes == ["2001.00", "2002.00", "2003.00"]


def test_missing_price_history_is_requested_again(tmp_path):
    result, _ = run("late_history", tmp_path)
    assert result["moved"]
    log = (tmp_path / "log.txt").read_text(encoding="utf-8")
    assert re.findall(r"BAR GOLD\.FXPRO close=([\d.]+)", log) == ["2015.00"]


def test_short_bot_retries_a_refused_close(tmp_path):
    result = run_short("short_refused_close", tmp_path)
    assert result["side"] == 1
    assert result["closed"] and result["attempts"] == 2


def test_short_bot_retries_a_refused_shutdown_close(tmp_path):
    result = run_short("short_shutdown_refused", tmp_path)
    assert result["left_open"] == 0 and result["close_attempts"] == 3


def test_refused_stop_is_widened_without_more_risk(tmp_path):
    result, trades = run("stop_too_close", tmp_path)
    log = (tmp_path / "log.txt").read_text(encoding="utf-8")
    lots, stop = re.search(r"OrderInitialized\(.*quantity=([\d.]+),.*'SL:([\d.]+)'", log).groups()
    wanted, placed = 2600.0 - float(stop), 2600.0 - result["sl"]
    assert result["refused"] >= 2                      # as asked, and 1.25 times as far
    assert round(placed / wanted, 2) == 1.5
    assert result["volume"] * placed <= float(lots) * wanted
    assert result["volume"] * placed > 0.9 * float(lots) * wanted
    assert result["kept"] == result["sl"]
    assert result["closed"]
    assert [t["exit_reason"] for t in trades] == ["SL"]
    assert "changed outside the bot" not in log
    assert [m["source"] for m in rows(tmp_path, "stop_moves")] == ["start"]


def test_entry_is_given_up_when_no_stop_is_accepted(tmp_path):
    result, trades = run("stop_never_accepted", tmp_path)
    assert (result["opened"], result["refused"], trades) == (0, 4, [])
    log = (tmp_path / "log.txt").read_text(encoding="utf-8")
    assert re.search(r"OrderRejected.*10016.*wider stops were refused too", log)


def test_short_bot_widens_a_refused_stop(tmp_path):
    result = run_short("short_stop_too_close", tmp_path)
    assert result["refused"] >= 1
    assert result["distance"] >= 15.0


def test_each_bot_stops_after_its_own_daily_loss_only(tmp_path):
    def opened(name, runner):
        folder = tmp_path / name
        folder.mkdir()
        result = runner(name, folder)
        return (result[0] if isinstance(result, tuple) else result)["opened"]

    assert opened("own_loss", run) == 0
    assert "daily loss limit reached" in (tmp_path / "own_loss" / "log.txt").read_text(encoding="utf-8")
    assert opened("other_loss", run) == 1
    assert opened("short_own_loss", run_short) == 0
    assert opened("short_other_loss", run_short) == 1


def test_short_bot_sells_every_market_it_can_afford(tmp_path):
    result = run_short("short_all_markets", tmp_path)
    assert result["sides"] == [1]
    indices = [s for s in result["sold"] if s.startswith("#")]
    assert len(indices) == 2
    assert [s for s in result["sold"] if s not in indices] == ["BITCOIN", "WTI"]


def test_short_bot_holds_one_sell_per_market(tmp_path):
    result = run_short("short_one_per_market", tmp_path)
    assert result["only_first"] and result["reopened"]


def test_short_bot_remembers_an_open_sell_after_a_restart(tmp_path):
    result = run_short("short_adopt", tmp_path)
    assert result["held"] == [601]
    assert result["closed"]


def test_short_bot_does_not_start_when_positions_are_unreadable(tmp_path):
    proc = start("short_unreadable", tmp_path)
    assert proc.returncode == 1
    assert "did not start trading" in proc.stdout


def test_short_bot_does_not_sell_a_market_it_cannot_size(tmp_path):
    assert run_short("short_no_symbol_data", tmp_path)["opened"] == 0


def test_trades_can_stay_open_on_shutdown(tmp_path):
    result, trades = run("leave_open", tmp_path)
    assert result["left_open"] == 1
    assert trades[0]["close_time"] is None


def test_unreadable_positions_stop_the_start(tmp_path):
    proc = start("unreadable", tmp_path)
    assert proc.returncode == 1
    assert "did not start trading" in proc.stdout


if __name__ == "__main__":
    child(sys.argv[1], Path(sys.argv[2]))
