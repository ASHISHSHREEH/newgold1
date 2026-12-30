"""In-memory stand-in for the MetaTrader5 package, for tests that must not touch a terminal.

Call install() BEFORE importing anything from adapters/, run_live, monitor_actor or
dashboard: it replaces MetaTrader5 in sys.modules, so no real order can be sent.
"""
from __future__ import annotations

import sys
import threading
import time
import types
from datetime import datetime
from types import SimpleNamespace as NS
from zoneinfo import ZoneInfo

BROKER_OFFSET = int(datetime.now(ZoneInfo("Europe/Athens")).utcoffset().total_seconds())


class FakeMT5(types.ModuleType):
    TRADE_ACTION_DEAL, TRADE_ACTION_SLTP = 1, 6
    ORDER_TYPE_BUY, ORDER_TYPE_SELL = 0, 1
    ORDER_TIME_GTC, ORDER_FILLING_IOC = 0, 1
    POSITION_TYPE_BUY, POSITION_TYPE_SELL = 0, 1
    DEAL_TYPE_BUY, DEAL_TYPE_SELL = 0, 1
    TRADE_RETCODE_DONE, TRADE_RETCODE_DONE_PARTIAL = 10009, 10010
    TRADE_RETCODE_NO_CHANGES = 10025
    TRADE_RETCODE_INVALID_STOPS = 10016
    DEAL_ENTRY_IN, DEAL_ENTRY_OUT = 0, 1
    DEAL_REASON_EXPERT, DEAL_REASON_SL, DEAL_REASON_TP = 3, 4, 5

    def __init__(self) -> None:
        super().__init__("MetaTrader5")
        names = ["M1", "M2", "M3", "M4", "M5", "M6", "M10", "M12", "M15", "M20", "M30", "H1",
                 "H2", "H3", "H4", "H6", "H8", "H12", "D1", "W1", "MN1"]
        for i, name in enumerate(names):
            setattr(self, f"TIMEFRAME_{name}", i)
        self.lock = threading.RLock()
        self.min_stop = 0.0      # refuse an SL closer to the price than this (10016)
        self.refused_stops = 0   # orders refused for that
        self.closes: dict[str, list[float]] = {}  # symbol → completed bar closes
        self.positions: dict[int, NS] = {}
        self.deals: list[NS] = []
        self.refuse_closes = 0   # refuse this many closing orders
        self.lose_replies = 0    # execute this many orders but answer "timeout"
        self.no_history = 0      # answer this many price-history requests with nothing
        self.partial = None      # fill only this many lots of the next order
        self.spread = 0.0        # ask minus bid
        self.slip = 0.0          # fill the next order this much worse than quoted
        self.close_attempts = 0
        self.balance = 100_000.0
        self.next_ticket = 1000
        self.now_bar = int(time.time()) // 900 * 900 + BROKER_OFFSET - 900  # newest closed bar

    def initialize(self, **_kw): return True
    def shutdown(self): return True
    def last_error(self): return (1, "Success")

    def terminal_info(self): return NS(connected=True)
    def symbol_select(self, *_a): return True
    def symbol_info(self, _s): return NS(volume_min=0.01, volume_max=50.0, volume_step=0.01, digits=2)
    def order_calc_profit(self, *_a): return 100.0  # yen per 1.0 price move per lot

    def account_info(self):
        return NS(balance=self.balance, equity=self.balance, margin=0.0, currency="JPY", login=1)

    def price(self, symbol): return self.closes[symbol][-1]

    def symbol_info_tick(self, symbol):
        if symbol not in self.closes:
            return None
        p = self.price(symbol)
        return NS(bid=p, ask=p + self.spread, time_msc=int(time.time() * 1000))

    def copy_rates_from_pos(self, symbol, _tf, start, count):
        with self.lock:
            closes = list(self.closes.get(symbol, ()))
            if closes and count > 5 and self.no_history > 0:
                self.no_history -= 1
                return None
        n = self.first_n = getattr(self, "first_n", len(closes))
        t0 = self.now_bar - 900 * (n - 1)
        rows = [dict(time=t0 + 900 * i, open=c, high=c + 1, low=c - 1, close=c, tick_volume=1)
                for i, c in enumerate(closes)]
        end = len(rows) - (start - 1)
        return rows[max(0, end - count):end] or None

    def copy_rates_from(self, symbol, tf, date_from, count):
        rows = self.copy_rates_from_pos(symbol, tf, 1, 100_000) or []
        return [r for r in rows if r["time"] <= date_from][-count:] or None

    def positions_get(self, ticket=None, **_kw):
        return tuple(p for p in self.positions.values() if ticket in (None, p.ticket))

    def history_deals_get(self, *_dates, position=None):
        return tuple(d for d in self.deals if position in (None, d.position_id))

    def add_deal(self, position_id, entry, price, volume, profit=0.0, reason=3, broker_time=None,
                 symbol="GOLD", type=0, magic=0):
        t = broker_time if broker_time is not None else time.time() + BROKER_OFFSET
        self.next_ticket += 1
        d = NS(ticket=self.next_ticket, order=self.next_ticket, position_id=position_id, entry=entry,
               price=price, volume=volume, profit=profit, swap=0.0, commission=0.0, reason=reason,
               time=int(t), time_msc=int(t * 1000), symbol=symbol, comment="", type=type, magic=magic)
        self.deals.append(d)
        return d

    def order_send(self, req):
        reply = self._execute(req)
        if self.lose_replies > 0 and reply.retcode in (10009, 10010) and req["action"] == 1:
            self.lose_replies -= 1
            return NS(retcode=10012, order=0, deal=0, price=0.0, volume=0.0, comment="Request timeout")
        return reply

    def close_at_broker(self, ticket, price, reason, volume=None):
        """The broker's own stop, the dashboard or a manual close."""
        with self.lock:
            p = self.positions[ticket]
            volume = volume or p.volume
            p.volume = round(p.volume - volume, 2)
            if p.volume <= 0:
                del self.positions[ticket]
            self.add_deal(ticket, 1, price, volume, (price - p.price_open) * volume * 100,
                          reason=reason, symbol=p.symbol, type=1)

    def add_position(self, ticket, symbol="GOLD", volume=0.02, price=2000.0, sl=0.0, tp=0.0, magic=20001):
        t = time.time() + BROKER_OFFSET
        self.positions[ticket] = NS(
            ticket=ticket, symbol=symbol, type=0, volume=volume, price_open=price, price_current=price,
            sl=sl, tp=tp, profit=0.0, swap=0.0, comment="", magic=magic, time=int(t), time_msc=int(t * 1000))

    def _stop_too_close(self, req):
        sl = req.get("sl")
        if not sl:
            return False
        if req["action"] == self.TRADE_ACTION_SLTP:
            is_buy = self.positions[req["position"]].type == self.POSITION_TYPE_BUY
        else:
            is_buy = req["type"] == self.ORDER_TYPE_BUY
        bid = self.price(req["symbol"])
        distance = bid - sl if is_buy else sl - (bid + self.spread)
        return distance < self.min_stop

    def _execute(self, req):
        with self.lock:
            if self.min_stop and self._stop_too_close(req):
                self.refused_stops += 1
                return NS(retcode=self.TRADE_RETCODE_INVALID_STOPS, order=0, deal=0, price=0.0,
                          volume=0.0, comment="Invalid stops")
            if req["action"] == self.TRADE_ACTION_SLTP:
                p = self.positions[req["position"]]
                p.sl, p.tp = req.get("sl", 0.0), req.get("tp", 0.0)
                return NS(retcode=self.TRADE_RETCODE_DONE, comment="ok")
            is_buy = req["type"] == self.ORDER_TYPE_BUY
            price, vol, ticket = self.price(req["symbol"]), req["volume"], req.get("position")
            price += self.spread + self.slip if is_buy else -self.slip
            self.slip = 0.0
            done = self.TRADE_RETCODE_DONE
            if self.partial is not None:
                vol, self.partial, done = self.partial, None, self.TRADE_RETCODE_DONE_PARTIAL
            if ticket is None:
                self.next_ticket += 1
                ticket = self.next_ticket
                self.add_position(ticket, req["symbol"], vol, price, req.get("sl", 0.0),
                                  req.get("tp", 0.0), req.get("magic", 0))
                self.positions[ticket].type = req["type"]
                deal = self.add_deal(ticket, 0, price, vol, symbol=req["symbol"], type=req["type"],
                                     magic=req.get("magic", 0))
                return NS(retcode=done, order=ticket, deal=deal.ticket, price=price, volume=vol, comment="ok")
            self.close_attempts += 1
            if self.refuse_closes > 0:
                self.refuse_closes -= 1
                return NS(retcode=10018, order=0, deal=0, price=0.0, volume=0.0, comment="Market closed")
            if ticket not in self.positions:
                return NS(retcode=10036, order=0, deal=0, price=0.0, volume=0.0, comment="Position closed")
            p = self.positions[ticket]
            p.volume = round(p.volume - vol, 2)
            if p.volume <= 0:
                del self.positions[ticket]
            profit = (price - p.price_open) * (1 if p.type == 0 else -1) * vol * 100
            deal = self.add_deal(ticket, 1, price, vol, profit, symbol=req["symbol"], type=req["type"])
            return NS(retcode=done, order=ticket, deal=deal.ticket, price=price, volume=vol, comment="ok")


def install() -> FakeMT5:
    fake = sys.modules.get("MetaTrader5")
    if not isinstance(fake, FakeMT5):
        fake = sys.modules["MetaTrader5"] = FakeMT5()
    return fake
