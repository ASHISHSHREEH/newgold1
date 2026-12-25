"""Cleaning of MT5 price history. Run: .venv\\Scripts\\python -m pytest tests/test_price_history.py"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from price_history import check, clean  # noqa: E402


def hourly(start: str, days: int) -> pd.DataFrame:
    """Hourly bars from 01:00 to 23:00 broker time, like FxPro's gold."""
    rng = np.random.default_rng(1)
    time = pd.date_range(start, periods=days * 24, freq="h", tz="UTC")
    time = time[time.hour != 0]
    close = 2000 + rng.normal(0, 2, len(time)).cumsum()
    open_ = np.r_[2000, close[:-1]]
    return pd.DataFrame({
        "time": time, "open": open_, "close": close,
        "high": np.maximum(open_, close) + 1, "low": np.minimum(open_, close) - 1,
        "volume": rng.integers(800, 1200, len(time)),
    })


def with_daily_bars(df: pd.DataFrame) -> pd.DataFrame:
    """Add the fault: a bar at 00:00 that holds the whole day."""
    daily = df.groupby(df["time"].dt.normalize()).agg(
        open=("open", "first"), high=("high", "max"), low=("low", "min"),
        close=("close", "last"), volume=("volume", "sum"),
    ).rename_axis("time").reset_index()
    return pd.concat([df, daily]).sort_values("time", ignore_index=True)


def test_whole_day_bars_are_removed_and_nothing_else():
    good = hourly("2019-01-07", 60)
    cleaned, _ = clean(with_daily_bars(good), "H1")
    pd.testing.assert_series_equal(cleaned["close"], good["close"])
    check(cleaned, "H1")


def test_real_midnight_bars_are_kept():
    df = hourly("2023-01-02", 60)
    midnight = df[df["time"].dt.hour == 1].assign(volume=20)
    midnight["time"] -= pd.Timedelta(hours=1)
    df = pd.concat([df, midnight]).sort_values("time", ignore_index=True)
    cleaned, _ = clean(df, "H1")
    assert len(cleaned) == len(df)


def test_years_with_one_bar_a_day_are_cut_off():
    daily_only = with_daily_bars(hourly("2010-01-04", 200))
    daily_only = daily_only[daily_only["time"].dt.hour == 0]
    cleaned, _ = clean(pd.concat([daily_only, hourly("2016-01-01", 60)]), "H1")
    assert cleaned["time"].iloc[0].year in (2015, 2016)


def test_times_become_utc_in_winter_and_summer():
    cleaned, _ = clean(hourly("2023-01-02", 200), "H1")
    hours = cleaned.set_index("time").index
    assert min(hours[hours.month == 1].hour) == 0
    assert set(range(24)) - set(hours[hours.month == 1].hour) == {22}  # broker midnight, UTC+2
    assert set(range(24)) - set(hours[hours.month == 7].hour) == {21}  # UTC+3


def test_check_refuses_uncleaned_data():
    with pytest.raises(ValueError, match="whole-day bars"):
        check(with_daily_bars(hourly("2019-01-07", 60)), "H1")
