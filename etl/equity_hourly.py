"""Equity 1H reconciliation. Preserve original input separately; never invent/re-time bars.

A zero-volume flat quote at the closing instant is only a redundant observation
when it matches a real last interval. A conflicting quote, nonzero close-time
record, duplicate conflicting interval or invalid OHLC quarantines its session.
"""
from __future__ import annotations
from datetime import datetime, timedelta, timezone, time
from functools import lru_cache
import math
from .market_calendar import (
    TZ_NY, TZ_TAIPEI, is_trading_day, session_close_local, prev_trading_day,
    normalize_and_validate_bar_close_ms,
)


@lru_cache(maxsize=100000)
def boundary(market, t):
    return normalize_and_validate_bar_close_ms(market, "1h", t * 1000) // 1000


def zone(market):
    if market not in ("tw", "us"):
        raise ValueError("equities_only")
    return TZ_TAIPEI if market == "tw" else TZ_NY


@lru_cache(maxsize=4096)
def session_opens(market, day):
    z = zone(market)
    if not is_trading_day(market, day):
        return ()
    start = datetime.combine(day, time(9) if market == "tw" else time(9,30), z)
    end = session_close_local(market, day)
    result = []
    while start < end:
        result.append(int(start.timestamp()))
        start += timedelta(hours=1)
    return tuple(result)


def contiguous_hourly_tail(market, bars):
    if not bars:
        return 0
    z = zone(market)
    t = bars[-1][0]
    day = datetime.fromtimestamp(t, z).date()
    opens = session_opens(market, day)
    if t not in opens:
        return 0
    i = opens.index(t)
    count = 0
    for b in reversed(bars):
        if b[0] != opens[i]:
            break
        count += 1
        i -= 1
        if i < 0:
            day = prev_trading_day(market, day)
            opens = session_opens(market, day)
            i = len(opens)-1
    return count


def compact(b):
    if isinstance(b, dict):
        t = b.get("t")
        values = [b.get(k) for k in ("o","h","l","c","v")]
    else:
        if len(b) != 6:
            raise ValueError("row_width")
        t,*values = b
    if type(t) is not int or t <= 0 or t >= 10_000_000_000:
        raise ValueError("invalid_epoch_seconds")
    if not all(type(v) in (int,float) and math.isfinite(v) for v in values):
        raise ValueError("invalid_number")
    return [t,*values]


def valid_prices(b):
    _,o,h,l,c,v = b
    return 0 < l <= min(o,c) <= max(o,c) <= h and v >= 0


def reconcile(market, bars, now, *, daily_closes=None):
    """Return clean compact bars and full rejection evidence. Never mutate input.
    Pending bars and redundant observations do not contaminate a session.
    daily_closes may contain comparable raw prices, never an unknown adjusted series.
    """
    z=zone(market)
    if now.tzinfo is None:
        raise ValueError("timezone_required")
    closed_before=int(now.timestamp())-5
    good={}
    pending=[]
    rejected=[]
    markers=[]
    bad_sessions=set()
    fatal=False
    official_conflicts=[]
    def reject(raw, reason, day=None, *, unresolved=False):
        nonlocal fatal
        rejected.append({"bar":raw,"reason":reason,"session":day.isoformat() if day else None})
        if unresolved:
            if day is None:
                fatal=True
            else:
                bad_sessions.add(day)
    for raw in bars:
        try:
            b=compact(raw)
            day=datetime.fromtimestamp(b[0],z).date()
        except (ValueError, TypeError, OverflowError, OSError):
            reject(raw,"malformed",unresolved=True)
            continue
        if not valid_prices(b):
            reject(raw,"invalid_ohlcv",day,unresolved=True)
            continue
        end=int(session_close_local(market,day).timestamp())
        if is_trading_day(market,day) and b[0]==end:
            if end>closed_before:
                pending.append(raw)
            elif b[5]==0 and len(set(b[1:5]))==1:
                markers.append((day,b,raw))
            else:
                reject(raw,"nonredundant_close_time_record",day,unresolved=True)
            continue
        try:
            close=boundary(market,b[0])
        except ValueError:
            reject(raw,"unaligned_or_off_session",day,unresolved=True)
            continue
        if close>closed_before:
            pending.append(raw)
            continue
        if b[5]==0 and len(set(b[1:5]))==1:
            reject(raw,"unverified_zero_volume_interval",day,unresolved=True)
            continue
        if b[0] in good:
            if good[b[0]] != b:
                reject(raw,"conflicting_duplicate",day,unresolved=True)
            else:
                reject(raw,"identical_duplicate",day)
            continue
        good[b[0]]=b
    for day,b,raw in markers:
        opens=session_opens(market,day)
        final=good.get(opens[-1]) if opens else None
        # Final interval must exist and agree exactly with the quote. The session
        # is not recoverable by treating the quote as a candle or changing a price.
        if final is not None and final[4]==b[4]:
            reject(raw,"redundant_close_observation",day)
        else:
            reject(raw,"unresolved_close_observation",day,unresolved=True)
    for day,close in (daily_closes or {}).items():
        if isinstance(day,str):
            day=datetime.fromisoformat(day).date()
        opens=session_opens(market,day)
        final=good.get(opens[-1]) if opens else None
        if final is not None and (not close or not math.isfinite(close) or abs(final[4]-close)/close>.005):
            bad_sessions.add(day)
            official_conflicts.append({"session":day.isoformat(),"actual":final[4],"official":close})
    clean=[]
    for t,b in sorted(good.items()):
        day=datetime.fromtimestamp(t,z).date()
        if fatal or day in bad_sessions:
            reject(b,"quarantined_session",day)
        else:
            clean.append(b)
    return clean, {"rejected":rejected,"pending":pending,
                   "unresolved_sessions":sorted(d.isoformat() for d in bad_sessions),
                   "fatal":fatal,"official_close_conflicts":official_conflicts,"contiguous_tail":contiguous_hourly_tail(market,clean)}
