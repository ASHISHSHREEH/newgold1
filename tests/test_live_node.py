"""End-to-end tests: the real run_live.py node, strategy, monitor and MT5 adapter
against a simulated terminal (tests/fake_mt5.py). Nothing here can reach a broker.

Run:  .venv\\Scripts\\python -m pytest tests/test_live_node.py

Nautilus allows one TradingNode per process, so each scenario runs in its own.
"""
from __future__ import annotations

import json
import os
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


def child(name: str, data_dir: Path) -> None:
    sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
    import fake_mt5
    fake = fake_mt5.install()
    fake.closes["GOLD"] = list(UP if name == "restart_in_uptrend" else DOWN)

    import monitor_actor
    monitor_actor._DATA_DIR = data_dir
    monitor_actor._BARS_DIR = data_dir / "bars"
    import run_live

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
    result["left_open"] = len(fake.positions)
    result["close_attempts"] = fake.close_attempts
    (data_dir / "result.json").write_text(json.dumps(result), encoding="utf-8")


def run(name: str, tmp_path: Path) -> tuple[dict, list[dict]]:
    import sqlite3
    proc = subprocess.run([sys.executable, __file__, name, str(tmp_path)], timeout=150,
                          capture_output=True, text=True, encoding="utf-8", errors="replace",
                          env={**os.environ, "PYTHONIOENCODING": "utf-8"})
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


if __name__ == "__main__":
    child(sys.argv[1], Path(sys.argv[2]))
