"""
Convert MT5 timestamps to real UTC.

MT5 returns bar, tick and deal times as seconds since 1970 on the BROKER's clock,
not in UTC. FxPro's clock follows EU daylight saving: UTC+2 in winter, UTC+3 in
summer. (Checked against the H1 history: in the weeks when the US has changed its
clocks and the EU has not, the daily break moves from hour 0 to hour 23.)
"""

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

BROKER_TZ = ZoneInfo("Europe/Athens")


def broker_offset_secs(broker_secs: float) -> int:
    """Seconds the broker clock is ahead of UTC at the given broker time."""
    wall = datetime.fromtimestamp(broker_secs, tz=timezone.utc).replace(tzinfo=BROKER_TZ)
    return int(wall.utcoffset().total_seconds())


def broker_to_utc(broker_secs: float) -> float:
    return broker_secs - broker_offset_secs(broker_secs)


def broker_ms_to_utc_ns(broker_msc: int) -> int:
    return (int(broker_msc) - broker_offset_secs(broker_msc / 1000) * 1000) * 1_000_000


def utc_to_broker(utc_secs: float) -> float:
    return utc_secs + datetime.fromtimestamp(utc_secs, tz=BROKER_TZ).utcoffset().total_seconds()
