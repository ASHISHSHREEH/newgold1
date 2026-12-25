"""The backtest must treat orders as MT5 does. Run: .venv\\Scripts\\python -m pytest tests/test_backtest_engine.py"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]

import fake_mt5  # noqa: E402

fake_mt5.install()

import backtest_engine as bt  # noqa: E402
from strategy.ema_cross import EMACross, EMACrossConfig  # noqa: E402
from strategy.multi_short import MultiShortConfig, MultiShortEMA  # noqa: E402

SPREAD = bt.SPREADS["GOLD"]


def bars(closes, extra=()) -> pd.DataFrame:
    """H1 bars around the closes, then (open, high, low, close) rows from `extra`."""
    rows = [(c, c + 1, c - 1, c) for c in closes] + list(extra)
    index = pd.date_range("2024-01-08", periods=len(rows), freq="h", tz="UTC", name="time")
    return pd.DataFrame(rows, columns=["open", "high", "low", "close"], index=index, dtype=float)


def long_trades(extra, **params):
    config = EMACrossConfig(sl_atr_mult=1.5, tp_atr_mult=3.0, warmup_bars=60, **params)
    decline = [2300.0 - i for i in range(100)]
    data = {"GOLD": bars(decline, [(2201, 2601, 2200, 2600), *extra])}  # crosses up at 2600
    return bt.run(EMACross, config, data, "H1").trades


def test_buy_pays_the_spread_and_stop_fills_inside_the_bar():
    trade, = long_trades([(2600, 2601, 2000, 2590)])  # falls through the stop and recovers
    assert trade["entry"] == pytest.approx(2600 * (1 + SPREAD), abs=0.01)
    assert trade["reason"] == "SL"
    assert trade["r"] == pytest.approx(-1.0, abs=0.01)
    assert trade["exit"] < 2590


def test_target_fills_at_its_price():
    trade, = long_trades([(2600, 2900, 2599, 2850)])
    assert trade["reason"] == "TP"
    assert trade["r"] == pytest.approx(2.0, abs=0.01)


def test_gap_through_the_stop_fills_at_the_open():
    trade, = long_trades([(2400, 2401, 2390, 2395)])
    assert trade["reason"] == "SL"
    assert trade["exit"] == 2400
    assert trade["r"] < -2


def test_trailed_stop_is_the_one_that_fills():
    trade, = long_trades([(2600, 2671, 2599, 2670), (2670, 2671, 2400, 2410)])
    assert trade["reason"] == "SL"
    assert trade["exit"] >= trade["entry"] - 0.01  # moved to breakeven or better


def test_financing_is_charged_per_day():
    flat = [(2600, 2601, 2599, 2600)] * 60
    trade, = long_trades([*flat, (2600, 2900, 2599, 2850)])
    assert trade["r"] < 1.99


def test_risk_sizing_and_equity():
    trade, = long_trades([(2600, 2900, 2599, 2850)], risk_pct=0.10, sizing=bt.sizing(["GOLD"]))
    risk = (trade["exit"] - trade["entry"]) / 2 * trade["lots"] * bt.YEN_PER_PRICE_PER_LOT["GOLD"]
    assert 0 < risk <= 0.10 * bt.START_EQUITY * 1.05
    assert trade["balance"] == pytest.approx(bt.START_EQUITY + trade["yen"])


def test_trade_is_skipped_when_the_smallest_lot_risks_too_much():
    assert long_trades([(2600, 2900, 2599, 2850)], risk_pct=0.02, sizing=bt.sizing(["GOLD"])) == []


def test_short_is_bought_back_at_the_ask():
    config = MultiShortConfig(detectors=("S4",), warmup_bars=60, breakeven_r=1e9, trail_sl=False)
    decline = [2300.0 - i for i in range(100)]
    data = {"GOLD": bars(decline, [(2201, 2202, 2150, 2151), (2151, 2900, 2150, 2160)])}
    trade = bt.run(MultiShortEMA, config, data, "H1").trades[0]
    assert (trade["side"], trade["reason"]) == ("SELL", "SL")
    assert trade["r"] == pytest.approx(-1.0, abs=0.01)


def test_later_bars_do_not_change_earlier_trades():
    rng = np.random.default_rng(3)
    closes = 2000 + rng.normal(0, 3, 3000).cumsum()
    config = EMACrossConfig(sl_atr_mult=1.5, tp_atr_mult=3.0)
    full = bt.run(EMACross, config, {"GOLD": bars(closes)}, "H1").trades
    part = bt.run(EMACross, config, {"GOLD": bars(closes[:1500])}, "H1").trades
    assert len(part) > 5
    for a, b in zip(part, full):
        assert (a["opened"], a["exit"]) == (b["opened"], b["exit"])
