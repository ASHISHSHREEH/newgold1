"""
What one trade paid to get in and out: spread and slippage, as saved by MonitorActor
in the trade_costs table. Used by the dashboard and by export_training_data.py.
"""

from __future__ import annotations

COST_COLUMNS = ("spread_entry", "slippage_entry", "spread_exit", "slippage_exit")


def cost_points(costs: dict) -> float | None:
    """Total cost in price units, or None if part of it was not measured.

    Entering and leaving each cost half the spread, plus the slippage. The spread at
    the exit is unknown when the broker's own SL/TP closed the trade; the spread at
    the entry stands in for it.
    """
    entry, slip_in, exit_, slip_out = (costs.get(c) for c in COST_COLUMNS)
    if entry is None or slip_in is None or slip_out is None:
        return None
    return (entry + (entry if exit_ is None else exit_)) / 2 + slip_in + slip_out


def cost_r(costs: dict, risk_points: float | None) -> float | None:
    """The same cost as a share of the trade's starting risk (entry to first SL)."""
    points = cost_points(costs)
    return points / risk_points if points is not None and risk_points else None
