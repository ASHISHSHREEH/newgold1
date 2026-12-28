"""
Export a clean ML training table from the live trading data.

Sources (both written by MonitorActor):
  data/trading_mt5.db   — `trades`: entry features + outcomes per trade,
                          `trade_costs` and `stop_moves`: see monitor_actor.py
  data/bars/*.parquet   — every bar received, for pre-entry market context

Output:
  data/training_data.csv      (human-readable)
  data/training_data.parquet  (typed, for pandas/ML)

Each row = one CLOSED trade with:
  Features (known at entry): fast_ema, slow_ema, atr_entry, ema_gap, ema_gap_atr,
    hour, day_of_week, + pre-entry returns ret_1/ret_4/ret_8 (if bars available)
  Labels (known at exit): profit, is_win, ret, ret_r (R-multiple), mae, mfe,
    mae_r, mfe_r, duration_min, exit_reason, spread_*, slippage_*, cost_r, stop_moves
    (spread_entry and slippage_entry are only known once the order has filled)

Run:
    .venv\\Scripts\\python export_training_data.py
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd

from adapters.broker_time import broker_to_utc
from trade_costs import COST_COLUMNS, cost_r

_DATA_DIR = Path(__file__).parent / "data"
_DB_PATH = _DATA_DIR / "trading_mt5.db"
_BARS_DIR = _DATA_DIR / "bars"
_OUT_CSV = _DATA_DIR / "training_data.csv"
_OUT_PARQUET = _DATA_DIR / "training_data.parquet"


def load_trades() -> pd.DataFrame:
    """Load closed trades from SQLite."""
    if not _DB_PATH.exists():
        raise FileNotFoundError(f"No trades DB at {_DB_PATH}")
    conn = sqlite3.connect(str(_DB_PATH))
    try:
        df = pd.read_sql_query("SELECT * FROM trades", conn)
        tables = {name for (name,) in conn.execute("SELECT name FROM sqlite_master")}
        if "trade_costs" in tables:  # created when the bot first runs with cost recording
            costs = pd.read_sql_query("SELECT * FROM trade_costs", conn)
            moves = pd.read_sql_query(
                "SELECT ticket, SUM(source != 'start') AS stop_moves FROM stop_moves GROUP BY ticket",
                conn,
            )
            df = df.merge(costs, on="ticket", how="left").merge(moves, on="ticket", how="left")
    finally:
        conn.close()
    # Only closed trades have labels.
    df = df[df["close_time"].notna()].copy()
    return df


def load_archive() -> pd.DataFrame | None:
    """All archived bars. `opened` is the open time in UTC seconds, `dt` the close time."""
    if not _BARS_DIR.exists() or not any(_BARS_DIR.glob("*.parquet")):
        return None
    bars = pd.concat([pd.read_parquet(f) for f in _BARS_DIR.glob("*.parquet")], ignore_index=True)
    if bars.empty:
        return None
    opened = bars["ts_event_ns"] / 1e9
    if "is_utc" not in bars:
        bars["is_utc"] = False
    # Older files hold broker time labelled as UTC.
    opened = opened.where(bars["is_utc"].eq(True), opened.map(broker_to_utc))
    # Bars are stamped with their open. A trade may only see bars that have closed.
    step, unit = bars["bar_type"].str.extract(r"-(\d+)-(MINUTE|HOUR|DAY)-").T.values
    secs = pd.Series(step, dtype=float) * pd.Series(unit).map({"MINUTE": 60, "HOUR": 3600, "DAY": 86400})
    bars["opened"] = opened
    bars["dt"] = pd.to_datetime(opened + secs, unit="s", utc=True)
    # De-dup (restarts re-request overlapping warmup bars) and order per symbol.
    return (
        bars.drop_duplicates(subset=["symbol", "dt"])
        .sort_values(["symbol", "dt"])
        .reset_index(drop=True)
    )


def load_bars() -> pd.DataFrame | None:
    """The archived bars, with pre-computed pre-entry returns per symbol."""
    bars = load_archive()
    if bars is None:
        return None
    close = bars.groupby("symbol")["close"]
    bars["ret_1"] = close.pct_change(1)   # last bar's return
    bars["ret_4"] = close.pct_change(4)   # ~1h on M15
    bars["ret_8"] = close.pct_change(8)   # ~2h on M15
    return bars


def add_trade_features(df: pd.DataFrame) -> pd.DataFrame:
    """Derive features/labels computable from the trade record alone."""
    df = df.copy()
    open_dt = pd.to_datetime(df["open_time"], utc=True, errors="coerce")
    df["open_dt"] = open_dt
    df["hour"] = open_dt.dt.hour
    df["day_of_week"] = open_dt.dt.dayofweek

    # Signal strength at entry.
    df["ema_gap"] = df["fast_ema"] - df["slow_ema"]
    df["ema_gap_atr"] = df["ema_gap"] / df["atr_entry"].where(df["atr_entry"] > 0)

    # Risk in price points (long-only: entry - stop). Used to normalize outcomes.
    risk = df["entry_price"] - df["sl"]
    risk = risk.where(risk > 0)
    df["risk"] = risk

    # Labels.
    df["is_win"] = (df["profit"] > 0).astype("Int64")
    df["ret"] = (df["exit_price"] - df["entry_price"]) / df["entry_price"]
    df["ret_r"] = (df["exit_price"] - df["entry_price"]) / risk      # realized R-multiple
    df["mae_r"] = df["mae"] / risk                                  # worst drawdown in R
    df["mfe_r"] = df["mfe"] / risk                                  # best excursion in R
    if "spread_entry" in df:
        rows = df[list(COST_COLUMNS)].astype(object).where(df[list(COST_COLUMNS)].notna(), None)
        df["cost_r"] = [
            cost_r(c, r if r > 0 else None) for c, r in zip(rows.to_dict("records"), risk)
        ]
    df["duration_min"] = df["duration_sec"] / 60.0
    return df


def join_bar_context(trades: pd.DataFrame, bars: pd.DataFrame) -> pd.DataFrame:
    """Attach the last bar that closed at/before each trade's entry (merge_asof)."""
    cols = ["symbol", "dt", "ret_1", "ret_4", "ret_8", "close"]
    right = bars[cols].rename(columns={"close": "bar_close_at_entry"})
    left = trades.dropna(subset=["open_dt"]).sort_values("open_dt")
    right = right.sort_values("dt")
    merged = pd.merge_asof(
        left, right,
        left_on="open_dt", right_on="dt", by="symbol", direction="backward",
    )
    return merged.drop(columns=["dt"])


def main() -> None:
    trades = load_trades()
    if trades.empty:
        print("No closed trades yet — nothing to export. Let the bot run and take some trades first.")
        return

    df = add_trade_features(trades)

    bars = load_bars()
    if bars is not None:
        df = join_bar_context(df, bars)
        print(f"Joined pre-entry bar context from {len(bars):,} archived bars.")
    else:
        print("No bar archive found - exporting trade-only features (ret_1/4/8 omitted).")

    _DATA_DIR.mkdir(parents=True, exist_ok=True)
    df.to_csv(_OUT_CSV, index=False)
    df.to_parquet(_OUT_PARQUET, index=False)

    n = len(df)
    wins = int(df["is_win"].sum()) if n else 0
    print(f"\nExported {n} closed trades")
    print(f"  win rate : {wins}/{n} ({wins / n:.1%})" if n else "  win rate : n/a")
    if df["ret_r"].notna().any():
        print(f"  mean R   : {df['ret_r'].mean():.2f}")
    print(f"  -> {_OUT_CSV}")
    print(f"  -> {_OUT_PARQUET}")


if __name__ == "__main__":
    main()
