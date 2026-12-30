"""
What the live bots trade and how. Used by run_live.py and run_live_short.py, and by
the backtests, so that a backtest always tests the settings that really trade.
"""

from __future__ import annotations

# ── Instrument / symbol configuration ────────────────────────────────────────
# These must match the EXACT names in adapters/mt5/instrument.py SYMBOL_SPECS.
# Verify with: .venv\Scripts\python check_symbols.py
SYMBOLS = ("GOLD", "#USNDAQ100", "#USSPX500", "WTI", "BITCOIN", "#Japan225")

BAR_SPEC = "15-MINUTE-LAST-EXTERNAL"

# Fixed lot sizes, only used when RISK_PCT is 0
TRADE_SIZES: dict[str, str] = {
    "GOLD.FXPRO":        "0.01",
    "#USNDAQ100.FXPRO":  "0.03",
    "#USSPX500.FXPRO":   "0.15",
    "WTI.FXPRO":         "0.01",
    "BITCOIN.FXPRO":     "0.01",
    "#Japan225.FXPRO":   "0.03",
}

# ── Risk ──────────────────────────────────────────────────────────────────────
RISK_PCT = 0.02         # share of equity one trade may lose at its stop
DAILY_LOSS_PCT = 0.06   # the long bot opens nothing new after its own trades lost this share in a day
# The stock indices move together, so they share one limit of 2 open trades.
GROUPS = {f"{sym}.FXPRO": "indices" for sym in ("#USNDAQ100", "#USSPX500", "#Japan225")}

# Set to False to leave trades open in MT5 when the bot stops and manage them again
# at the next start. Do that only after a restart with an open trade worked on demo.
CLOSE_ON_STOP = True

# ── Long bot (run_live.py) ────────────────────────────────────────────────────
LONG_PARAMS = dict(
    instruments=tuple(f"{sym}.FXPRO" for sym in SYMBOLS),
    bar_spec=BAR_SPEC,
    oms_type="HEDGING",    # FxPro is a retail hedging account (not netting)
    fast_ema_period=20,
    slow_ema_period=50,
    atr_period=14,
    trade_sizes=TRADE_SIZES,
    warmup_bars=200,
    max_per_instrument=2,
    max_total=10,
    enter_on_trend=False,  # wait for a new cross; True buys every uptrend on each restart
    sl_atr_mult=1.5,       # stop-loss at 1.5× ATR below entry
    tp_atr_mult=3.0,       # take-profit at 3× ATR above entry
    # On shutdown, re-send refused closes once a second for up to 8 s. This must
    # stay below the node's timeout_post_stop (10 s), after which MT5 disconnects.
    manage_stop=CLOSE_ON_STOP,
    close_on_stop=CLOSE_ON_STOP,
    market_exit_interval_ms=1000,
    market_exit_max_attempts=8,
    # Positions found in MT5 at startup belong to this strategy.
    external_order_claims=[f"{sym}.FXPRO" for sym in SYMBOLS],
    risk_pct=RISK_PCT,
    daily_loss_pct=DAILY_LOSS_PCT,
    groups=GROUPS,
    max_per_group=2,
)

# ── Short bot (run_live_short.py) ─────────────────────────────────────────────
# S4 on all markets, to collect demo trades. It loses in the clean backtest
# (docs/short_findings.md, section 9). A trade whose smallest lot risks more than
# SHORT_RISK_PCT is skipped, which on a small account is most of GOLD.
SHORT_BAR_SPEC = "1-HOUR-LAST-EXTERNAL"
SHORT_RISK_PCT = 0.01   # share of equity one short may lose at its stop
SHORT_DAILY_LOSS_PCT = 0.06  # the same daily limit for the short bot, counting only its own trades

# Sizing is merged in at startup.
SHORT_PARAMS = dict(
    instruments=tuple(f"{sym}.FXPRO" for sym in SYMBOLS),
    bar_spec=SHORT_BAR_SPEC,
    oms_type="HEDGING",
    fast_ema_period=20,
    slow_ema_period=50,
    atr_period=14,
    warmup_bars=200,
    max_per_instrument=1,  # no new sell in a market until its last one is closed
    max_total=5,           # three markets and two of the indices
    groups=GROUPS,
    max_per_group=2,
    daily_loss_pct=SHORT_DAILY_LOSS_PCT,
    detectors=("S4",),
    donchian_period=20,
    sl_atr_mult=1.5,
    tp_atr_mult=3.0,
    # Validated exit for S4: pure 1:2 bracket, no breakeven, no trail, no flip.
    breakeven_r=1e9,
    trail_sl=False,
    exit_on_regime_flip=False,
    # Regime filter OFF (the simple one hurt in testing).
    regime_slope_bars=0,
    regime_require_below_slow=False,
    # Sells found in MT5 at startup belong to this strategy.
    external_order_claims=[f"{sym}.FXPRO" for sym in SYMBOLS],
    # On shutdown, re-send refused closes once a second for up to 8 s.
    manage_stop=True,
    market_exit_interval_ms=1000,
    market_exit_max_attempts=8,
)
