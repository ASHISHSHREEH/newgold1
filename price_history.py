"""
Clean the price history that MT5 returns before anything is tested on it.

FxPro's history has two faults:
  - From late 2017 to 20 October 2022 (BITCOIN: mostly 2019-2020), most days start with
    a bar stamped 00:00 that holds the prices of the WHOLE day. A backtest that reads it
    knows the day's high, low and close in advance.
  - The early years hold only a daily bar per day, whatever timeframe was asked for.
Bar times are broker time, not UTC.

clean() fixes all three; check() refuses data that still looks wrong.
"""

from __future__ import annotations

import pandas as pd

from adapters.broker_time import broker_to_utc

# name → (minutes, Nautilus bar spec without price type)
TIMEFRAMES = {
    "M15": (15, "15-MINUTE"),
    "H1": (60, "1-HOUR"),
}

_SPAN_TOLERANCE = 4e-4   # share of price: both feeds of one day differ by a tick or so
_MIN_DAY_VOLUME = 0.06   # a real hour at midnight holds about 1-4% of the day's volume
_MIN_MONTH_COVERAGE = 0.8  # of 24 hours on 21 days


def daily_bar_mask(df: pd.DataFrame) -> pd.Series:
    """
    True for bars at broker midnight that hold a whole day.

    df needs a UTC-typed DatetimeIndex in broker time and high, low, close, volume.
    """
    midnight = (df.index.hour == 0) & (df.index.minute == 0)
    day = df.index.normalize()
    rest = df[~midnight].groupby(day[~midnight]).agg(
        rest_high=("high", "max"), rest_low=("low", "min"), rest_volume=("volume", "sum")
    )
    first = df[midnight].join(rest)
    tolerance = _SPAN_TOLERANCE * first["close"]
    spans_day = (first["high"] >= first["rest_high"] - tolerance) & (
        first["low"] <= first["rest_low"] + tolerance
    )
    volume_share = first["volume"] / first["rest_volume"]
    alone = first["rest_high"].isna()  # the only bar of its day
    daily = alone | (spans_day & (volume_share >= _MIN_DAY_VOLUME)) | (volume_share > 0.5)
    mask = pd.Series(False, index=df.index)
    mask[daily.index[daily]] = True
    return mask


def clean(df: pd.DataFrame, timeframe: str) -> tuple[pd.DataFrame, str]:
    """
    Raw MT5 bars (columns time, open, high, low, close, volume; broker time) → clean bars
    in UTC with the same columns, plus one line saying what was removed.
    """
    minutes, _ = TIMEFRAMES[timeframe]
    df = df.assign(time=pd.to_datetime(df["time"], utc=True)).set_index("time").sort_index()
    total = len(df)
    df = df[~df.index.duplicated()]
    daily = daily_bar_mask(df)
    df = df[~daily]

    # Start at the first month that has real bars of this timeframe.
    month = df.index.year * 12 + df.index.month
    counts = pd.Series(1, index=month).groupby(level=0).sum()
    covered = counts[counts >= _MIN_MONTH_COVERAGE * 24 * 60 / minutes * 21]
    if covered.empty:
        raise ValueError(f"no month with real {timeframe} bars")
    early = month < covered.index[0]
    df = df[~early]

    df.index = pd.to_datetime([broker_to_utc(t.timestamp()) for t in df.index], unit="s", utc=True)
    df.index.name = "time"
    df = df[~df.index.duplicated()]
    note = (
        f"{len(df):,} of {total:,} bars kept from {df.index[0]:%Y-%m-%d} "
        f"({int(daily.sum()):,} whole-day bars and {int(early.sum()):,} early bars removed)"
    )
    return df.reset_index(), note


def check(df: pd.DataFrame, timeframe: str) -> None:
    """Raise if cleaned bars cannot be trusted."""
    minutes, _ = TIMEFRAMES[timeframe]
    time = df["time"]
    problems = []
    if not time.is_monotonic_increasing or time.duplicated().any():
        problems.append("times are not strictly increasing")
    prices = df[["open", "high", "low", "close"]]
    if prices.isna().any().any() or (prices <= 0).any().any():
        problems.append("missing or non-positive prices")
    if (df["high"] < prices.max(axis=1)).any() or (df["low"] > prices.min(axis=1)).any():
        problems.append("a high or low lies inside its own bar")
    step = time.diff().dt.total_seconds().div(60)
    if step.median() != minutes:
        problems.append(f"bars are {step.median():g} minutes apart, not {minutes}")
    # Whole-day bars hide at one time of day, which then looks far too volatile.
    bar_range = df["high"] - df["low"]
    year = time.dt.year
    groups = bar_range.groupby([year, time.dt.hour])
    by_hour = groups.quantile(0.75)[groups.size() >= 20]
    typical = bar_range.groupby(year).quantile(0.75)
    wild = by_hour > 3 * typical.reindex(by_hour.index.get_level_values(0)).to_numpy()
    if wild.any():
        problems.append(f"whole-day bars left in {sorted({int(y) for y, _ in by_hour.index[wild]})}")
    if problems:
        raise ValueError("; ".join(problems))
