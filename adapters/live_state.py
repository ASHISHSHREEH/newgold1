"""
Names shared by the MT5 execution client and the strategies.

The execution client keeps the state of each position and of the account in the
Nautilus cache, and listens for stop changes. This module does not import
MetaTrader5, so strategies can use it in backtests, where the state is absent.
"""

import json

# msgbus endpoint: send {"ticket": int, "sl": float | None, "tp": float | None}
MODIFY_SLTP_ENDPOINT = "MT5.modify_sltp"

# msgbus topic, once per order that opened or closed (part of) a trade:
# {"ticket": str, "leg": "entry" | "exit", "spread": float | None, "slippage": float}
# In price units. Slippage above 0 means a worse price than expected.
EXECUTION_COST_TOPIC = "mt5.execution_cost"

# msgbus topic, once per poll: {ticket: {"sl", "tp", "profit", "set_by_bot"}} of open trades
POSITION_STATES_TOPIC = "mt5.position_states"

# In account currency: {"equity", "day_start"} of the whole account, now and at broker
# midnight, and "day_pnl" of this bot's own trades, open ones included.
ACCOUNT_KEY = "mt5.account"


def position_key(ticket) -> str:
    """{"sl", "tp", "profit"}: broker levels (None = not set), profit in account currency."""
    return f"mt5.position.{ticket}"


def write_state(cache, key: str, state: dict) -> None:
    cache.add(key, json.dumps(state).encode())


def read_state(cache, key: str) -> dict | None:
    raw = cache.get(key)
    return json.loads(raw) if raw else None
