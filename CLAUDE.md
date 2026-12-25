# newgold — NautilusTrader + MT5 (FxPro demo)

## Rules
- Nautilus version is 1.231.0. Do NOT write API calls from memory.
  Read the installed package at .venv/Lib/site-packages/nautilus_trader/
  or the reference clone at D:\projects\nautilus-src before using any class.
- Do not modify anything in D:\projects\nautilus-src. Read-only reference.
- Do not vendor or copy Nautilus source into this repo. It's a pip dependency.
- MT5 connection code (adapters/mt5/): aash allowed Claude to change it (2026-12-25).
  Put changes in their own commit and test them on tests/fake_mt5.py, then on demo.

## Broker facts (verified, do not guess)
- Symbol: GOLD  (XAUUSD does not exist on FxPro)
- price_precision = 2, point = 0.01
- Account currency: JPY  (not USD)
- Margin mode: retail hedging -> OmsType.HEDGING (not NETTING)
- Venue: FXPRO
- MT5 times are broker time (EU daylight saving, UTC+2/+3), not UTC.
  Convert with adapters/broker_time.py.

## Data
- Source: MetaTrader5 package, local terminal only
- History: D1 back to 2008-03-11; M1 at least to 2020-12
- FxPro H1 history before Sept 2015 is daily bars only, and late 2017 to 2022-10-20 has
  whole-day bars at midnight. Never test on raw files: price_history.py cleans them.
- copy_rates_range error (-2, 'Terminal: Invalid params') means
  "no data in that range", not a bad call. Prefer copy_rates_from_pos.

## Environment
- Windows, PowerShell, venv at .venv (uv-managed)
- pandas 3.x, numpy 2.x — 2.x-era examples may not work