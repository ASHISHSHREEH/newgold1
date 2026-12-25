"""
Edge-hunt harness for the short strategy (MultiShortEMA).

Goal: hunt for a DURABLE short edge. Loads each instrument's H1 bars ONCE from
catalog_multi, then runs a configurable grid of (detector x exit-mode x regime x
donchian/sl/tp) configs across a set of named time windows, computing
scale-invariant stats (win%, payoff, profit factor, expectancy, drawdown,
losing streak) plus per-run bug checks. Writes results to JSON and prints a
ranked summary.

Scale note: payoff / win% / expectancy_unit / profit_factor are all
scale-invariant, so the WTI/index contract-multiplier caveat (Cfd can't take a
multiplier; WTI PnL x1000 understated) does NOT distort them -- they are the
primary comparables here. GOLD uses multiplier=100 (CurrencyPair, fixable) so
its raw PnL is realistic; sum_pnl across instruments is still only roughly
comparable and is shown for context, not ranking.

Run (examples):
    .venv\\Scripts\\python run_edge_hunt.py --windows years --detectors S4 --exit pure
    .venv\\Scripts\\python run_edge_hunt.py --windows bear,bull --detectors S1,S4 \
        --exit pure --regime none,below,slope50 --out out_stageB.json
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from nautilus_trader.backtest.engine import BacktestEngine, BacktestEngineConfig
from nautilus_trader.common.config import LoggingConfig
from nautilus_trader.model.currencies import JPY, USD
from nautilus_trader.model.enums import AccountType, OmsType
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.objects import Money
from nautilus_trader.persistence.catalog import ParquetDataCatalog
from nautilus_trader.risk.config import RiskEngineConfig

from adapters.mt5.instrument import SYMBOL_SPECS, build_cfd_instrument, build_gold_instrument
from strategy.multi_short import MultiShortEMA, MultiShortConfig

CATALOG_PATH = Path(__file__).parent / "catalog_multi"
VENUE = Venue("FXPRO")
GOLD_MULT = 100

ALL_SYMS = list(SYMBOL_SPECS)  # GOLD, #USNDAQ100, #USSPX500, WTI, BITCOIN, #Japan225

# Curated risk-off ("bear") and risk-on ("bull/holdout") windows. These are
# well-known regime phases; selection bias is acknowledged -- the "years" preset
# below is the unbiased view (every calendar year, no cherry-picking).
BEAR_WINDOWS = {
    "GFC_2008":    ("2008-06-01", "2009-03-09"),
    "EU_2011":     ("2011-07-01", "2011-10-10"),
    "CHINA_2015":  ("2015-06-01", "2016-02-11"),
    "Q4_2018":     ("2018-10-01", "2018-12-26"),
    "COVID_2020":  ("2020-02-19", "2020-04-01"),
    "BEAR_2022":   ("2022-01-01", "2022-12-31"),
}
BULL_WINDOWS = {
    "BULL_2017":   ("2017-01-01", "2017-12-31"),
    "BULL_2019":   ("2019-01-01", "2019-12-31"),
    "BULL_2021":   ("2021-01-01", "2021-12-31"),
    "BULL_2023":   ("2023-01-01", "2023-12-31"),
    "BULL_2024":   ("2024-01-01", "2024-12-31"),
}


def _to_ns(s: str) -> int:
    return int(pd.Timestamp(s, tz="UTC").value)


def _num(x) -> float:
    try:
        return float(str(x).split()[0])
    except (ValueError, IndexError):
        return 0.0


def _instrument(sym: str):
    if SYMBOL_SPECS[sym]["kind"] == "currency_pair":
        return build_gold_instrument(multiplier=GOLD_MULT)
    return build_cfd_instrument(sym)


EXIT_MODES = {
    "pure":     dict(breakeven_r=1e9, trail_sl=False, exit_on_regime_flip=False),
    "flip":     dict(breakeven_r=1e9, trail_sl=False, exit_on_regime_flip=True),
    "baseline": dict(breakeven_r=1.0, trail_sl=True,  exit_on_regime_flip=True),
}


def _parse_regime(tok: str) -> tuple[int, bool]:
    """'none'->(0,F) 'below'->(0,T) 'slope50'->(50,F) 'belowslope50'->(50,T)."""
    below = tok.startswith("below")
    rest = tok[len("below"):] if below else tok
    slope = 0
    if rest.startswith("slope"):
        slope = int(rest[len("slope"):])
    elif rest in ("none", ""):
        slope = 0
    return slope, below


def stats(pos) -> dict:
    """Scale-invariant trade stats + drawdown/streak from a positions report."""
    out = dict(trades=0, wins=0, winpct=0.0, pnl=0.0, ppt=0.0, avg_win=0.0,
               avg_loss=0.0, payoff=0.0, pf=0.0, expect=0.0, maxdd=0.0,
               max_losses=0, sell=0, buy=0, open_left=0, mism=0)
    if pos is None or pos.empty or "realized_pnl" not in pos.columns:
        return out
    # chronological order for streak / drawdown
    tcol = next((c for c in ("ts_opened", "ts_init", "ts_last") if c in pos.columns), None)
    if tcol:
        pos = pos.sort_values(tcol)
    p = pos["realized_pnl"].map(_num).to_numpy()
    n = len(p)
    wins_mask = p > 0
    los_mask = p < 0
    wins = int(wins_mask.sum())
    sum_pnl = float(p.sum())
    aw = float(p[wins_mask].mean()) if wins_mask.any() else 0.0
    al = float(p[los_mask].mean()) if los_mask.any() else 0.0
    sum_w = float(p[wins_mask].sum())
    sum_l = float(p[los_mask].sum())
    payoff = (aw / abs(al)) if al != 0 else 0.0
    pf = (sum_w / abs(sum_l)) if sum_l != 0 else 0.0
    wf = wins / n if n else 0.0
    expect = wf * payoff - (1 - wf)  # expectancy in units of avg_loss
    # max drawdown of the cumulative pnl curve
    cum = 0.0
    peak = 0.0
    maxdd = 0.0
    streak = 0
    max_streak = 0
    for x in p:
        cum += x
        peak = max(peak, cum)
        maxdd = max(maxdd, peak - cum)
        if x < 0:
            streak += 1
            max_streak = max(max_streak, streak)
        else:
            streak = 0
    out.update(trades=n, wins=wins, winpct=100.0 * wf, pnl=sum_pnl,
               ppt=sum_pnl / n if n else 0.0, avg_win=aw, avg_loss=al,
               payoff=payoff, pf=pf, expect=expect, maxdd=maxdd,
               max_losses=max_streak)
    return out


def bug_check(engine, pos) -> dict:
    fills = engine.trader.generate_fills_report()
    n_sell = n_buy = 0
    if fills is not None and not fills.empty:
        n_sell = int((fills["order_side"] == "SELL").sum())
        n_buy = int((fills["order_side"] == "BUY").sum())
    mism = 0
    if pos is not None and not pos.empty and "realized_pnl" in pos.columns:
        p = pos["realized_pnl"].map(_num)
        ec = next((c for c in ("avg_px_open", "avg_px_entry") if c in pos.columns), None)
        xc = next((c for c in ("avg_px_close", "avg_px_exit") if c in pos.columns), None)
        if ec and xc:
            e = pos[ec].map(_num); x = pos[xc].map(_num)
            nz = p.abs() >= 1e-9
            mism = int((((p > 0) != (x < e)) & nz).sum())
    return dict(sell=n_sell, buy=n_buy, mism=mism,
                open_left=len(engine.cache.positions_open()))


def run_one(sym, bars, detector, exit_kw, slope, below, donchian, sl, tp) -> dict:
    engine = BacktestEngine(config=BacktestEngineConfig(
        logging=LoggingConfig(log_level="ERROR"),
        risk_engine=RiskEngineConfig(bypass=True),
    ))
    engine.add_venue(venue=VENUE, oms_type=OmsType.HEDGING, account_type=AccountType.MARGIN,
                     starting_balances=[Money(1_000_000, JPY), Money(100_000, USD)],
                     base_currency=None)
    engine.add_instrument(_instrument(sym))
    engine.add_data(bars)
    dets = (("S1", "S2", "S4") if detector == "COMBO" else (detector,))
    cfg = MultiShortConfig(
        instruments=(f"{sym}.FXPRO",), bar_spec="1-HOUR-LAST-EXTERNAL",
        fast_ema_period=20, slow_ema_period=50, atr_period=14,
        trade_sizes={f"{sym}.FXPRO": "0.01"}, warmup_bars=200,
        sl_atr_mult=sl, tp_atr_mult=tp, detectors=dets,
        pullback_atr=0.25, donchian_period=donchian,
        regime_slope_bars=slope, regime_require_below_slow=below,
        **exit_kw,
    )
    engine.add_strategy(MultiShortEMA(config=cfg))
    engine.run()
    pos = engine.trader.generate_positions_report()
    s = stats(pos)
    s.update(bug_check(engine, pos))
    engine.dispose()
    s["ok"] = (s["sell"] == s["buy"]) and (s["trades"] == s["sell"]) \
        and (s["mism"] == 0) and (s["open_left"] == 0)
    return s


def build_windows(presets: list[str]) -> dict:
    w: dict[str, tuple[str, str]] = {}
    for p in presets:
        if p == "bear":
            w.update(BEAR_WINDOWS)
        elif p == "bull":
            w.update(BULL_WINDOWS)
        elif p == "full":
            w["FULL"] = ("2000-01-01", "2026-12-31")
        elif p == "years":
            for y in range(2008, 2027):
                w[f"Y{y}"] = (f"{y}-01-01", f"{y}-12-31")
    return w


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--windows", default="years")
    ap.add_argument("--instruments", default=",".join(ALL_SYMS))
    ap.add_argument("--detectors", default="S4")
    ap.add_argument("--exit", default="pure")
    ap.add_argument("--regime", default="none")
    ap.add_argument("--donchian", default="20")
    ap.add_argument("--sl", default="1.5")
    ap.add_argument("--tp", default="3.0")
    ap.add_argument("--min-trades", type=int, default=10,
                    help="hide cells with fewer trades from the ranked view")
    ap.add_argument("--out", default="edge_hunt_out.json")
    args = ap.parse_args()

    windows = build_windows(args.windows.split(","))
    syms = [s for s in args.instruments.split(",") if s in SYMBOL_SPECS]
    detectors = args.detectors.split(",")
    exits = args.exit.split(",")
    regimes = args.regime.split(",")
    donchians = [int(x) for x in args.donchian.split(",")]
    sls = [float(x) for x in args.sl.split(",")]
    tps = [float(x) for x in args.tp.split(",")]

    catalog = ParquetDataCatalog(str(CATALOG_PATH))
    win_ns = {k: (_to_ns(a), _to_ns(b)) for k, (a, b) in windows.items()}

    n_cfg = len(detectors) * len(exits) * len(regimes) * len(donchians) * len(sls) * len(tps)
    print(f"instruments={syms}")
    print(f"windows={list(windows)}")
    print(f"grid: det={detectors} exit={exits} regime={regimes} "
          f"donch={donchians} sl={sls} tp={tps}  -> {n_cfg} configs/instrument/window\n")

    results: list[dict] = []
    problems: list[str] = []
    for sym in syms:
        try:
            allbars = catalog.bars(bar_types=[f"{sym}.FXPRO-1-HOUR-LAST-EXTERNAL"])
        except Exception as e:
            print(f"{sym}: no bars ({e})"); continue
        print(f"{sym}: loaded {len(allbars):,} bars")
        for wname, (s_ns, e_ns) in win_ns.items():
            bars = [b for b in allbars if s_ns <= b.ts_event <= e_ns]
            if len(bars) < 300:  # need warmup + some trading room
                continue
            for det in detectors:
                for ex in exits:
                    for reg in regimes:
                        slope, below = _parse_regime(reg)
                        for dc in donchians:
                            for sl in sls:
                                for tp in tps:
                                    r = run_one(sym, bars, det, EXIT_MODES[ex],
                                                slope, below, dc, sl, tp)
                                    r.update(sym=sym, window=wname, det=det,
                                             exit=ex, regime=reg, donchian=dc,
                                             sl=sl, tp=tp, bars=len(bars))
                                    results.append(r)
                                    if not r["ok"]:
                                        problems.append(f"{sym}/{wname}/{det}/{ex}/{reg}")

    Path(args.out).write_text(json.dumps(results, indent=2))

    # ---- ranked summary (by expectancy, min-trades filter) ----
    shown = [r for r in results if r["trades"] >= args.min_trades]
    shown.sort(key=lambda r: r["expect"], reverse=True)
    print("\n" + "=" * 110)
    hdr = (f"{'sym':<11}{'window':<11}{'det':<5}{'exit':<5}{'regime':<12}"
           f"{'dc':>3}{'sl':>4}{'tp':>4}{'trd':>5}{'win%':>6}{'payoff':>7}"
           f"{'PF':>6}{'expect':>7}{'ppt':>9}")
    print(hdr)
    print("-" * 110)
    for r in shown[:60]:
        print(f"{r['sym']:<11}{r['window']:<11}{r['det']:<5}{r['exit']:<5}"
              f"{r['regime']:<12}{r['donchian']:>3}{r['sl']:>4.1f}{r['tp']:>4.1f}"
              f"{r['trades']:>5}{r['winpct']:>5.0f}%{r['payoff']:>7.2f}"
              f"{r['pf']:>6.2f}{r['expect']:>7.2f}{r['ppt']:>9.2f}")
    print("=" * 110)

    # ---- aggregate per config across windows (robustness) ----
    agg: dict[tuple, dict] = {}
    for r in results:
        if r["trades"] < args.min_trades:
            continue
        key = (r["sym"], r["det"], r["exit"], r["regime"], r["donchian"], r["sl"], r["tp"])
        a = agg.setdefault(key, dict(wins=0, tot=0, pnl=0.0, pos_win=0, nwin=0))
        a["tot"] += 1
        a["pnl"] += r["ppt"]
        if r["expect"] > 0:
            a["pos_win"] += 1
    print("\nROBUSTNESS: fraction of qualifying windows with POSITIVE expectancy, per config")
    print(f"{'sym':<11}{'det':<5}{'exit':<5}{'regime':<12}{'dc':>3}{'sl':>4}{'tp':>4}"
          f"{'#win':>6}{'%pos':>7}{'sum_ppt':>10}")
    rows = sorted(agg.items(), key=lambda kv: (kv[1]["pos_win"] / kv[1]["tot"]), reverse=True)
    for key, a in rows[:40]:
        sym, det, ex, reg, dc, sl, tp = key
        pct = 100.0 * a["pos_win"] / a["tot"]
        print(f"{sym:<11}{det:<5}{ex:<5}{reg:<12}{dc:>3}{sl:>4.1f}{tp:>4.1f}"
              f"{a['tot']:>6}{pct:>6.0f}%{a['pnl']:>10.2f}")

    print("\nBUG CHECKS: " + ("ALL OK" if not problems else f"{len(problems)} PROBLEMS: {problems[:10]}"))
    print(f"\nwrote {len(results)} rows -> {args.out}")


if __name__ == "__main__":
    main()
