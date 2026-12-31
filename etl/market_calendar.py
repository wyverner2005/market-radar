"""Market Radar P0 — Unified Market Trading Calendar, DST, Early-Close & 6-State Freshness Engine.

Supports:
- CRYPTO (Binance USDT-M Perpetuals): 24/7 UTC, exact closed boundaries for 30M, 4H, 1D.
- TW (TWSE + TPEx): Asia/Taipei, 09:00-13:30 regular session, 1H closed bars at
  10:00, 11:00, 12:00, 13:00, 13:30 TST; official Taiwan market holidays (2025-2027).
- US (NYSE + NASDAQ + NYSE American): America/New_York (automatic EST/EDT DST via zoneinfo),
  09:30-16:00 regular session (09:30-13:00 on official early-close days), 1H closed bars at
  10:30, 11:30, 12:30, 13:00 (early close) or 13:30, 14:30, 15:30, 16:00 ET; official US holidays.

6-State Freshness Taxonomy (P0 Contract):
- FRESH: Expected latest closed bar is present with healthy coverage.
- MARKET_CLOSED_EXPECTED: Market is closed (weekend/holiday/off-hours) and last closed session bar is up-to-date.
- NO_NEW_CANDLE: Fetch succeeded cleanly, market watermark matches prior processed closed bar (no new candle closed yet).
- PARTIAL_COVERAGE: Live fetch succeeded and latest bar exists, but per-symbol/per-TF coverage fell below threshold.
- STALE: Expected closed bar is missing past grace window (e.g., 24/7 crypto lagged > 4.5h or missed trading session).
- SOURCE_ERROR: Upstream data source failed (HTTP 451 geo-block, 429, 5xx, timeout, schema error); last valid data preserved.
"""

from __future__ import annotations

import math
from datetime import date, datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

TZ_UTC = timezone.utc
TZ_TAIPEI = ZoneInfo("Asia/Taipei")
TZ_NY = ZoneInfo("America/New_York")

TF_SECONDS: dict[str, int] = {
    "15m": 15 * 60,
    "30m": 30 * 60,
    "1h": 60 * 60,
    "4h": 4 * 60 * 60,
    "1d": 24 * 60 * 60,
}

# LuxAlgo SMC swingLength=50 requires strictly > 51 closed bars (>= 52)
STRUCTURE_MIN_CLOSED_BARS: int = 52

# Official Taiwan Stock Exchange (TWSE/TPEx) holidays (2025-2027)
TW_HOLIDAYS: set[str] = {
    # 2025
    "2025-01-01", "2025-01-23", "2025-01-24", "2025-01-27", "2025-01-28",
    "2025-01-29", "2025-01-30", "2025-01-31", "2025-02-28", "2025-04-03",
    "2025-04-04", "2025-05-01", "2025-05-30", "2025-10-06", "2025-10-10",
    "2025-12-25",
    # 2026
    "2026-01-01", "2026-02-12", "2026-02-13", "2026-02-16", "2026-02-17",
    "2026-02-18", "2026-02-19", "2026-02-20", "2026-02-27", "2026-04-03",
    "2026-04-06", "2026-05-01", "2026-06-19", "2026-07-10",  # TWSE/TPEx typhoon closure; verified TWSE July TAIEX history
    "2026-09-25", "2026-09-28",
    "2026-10-09", "2026-10-26", "2026-12-25",
    # 2027
    "2027-01-01", "2027-02-04", "2027-02-05", "2027-02-08", "2027-02-09",
    "2027-02-10", "2027-02-11", "2027-02-12", "2027-03-01", "2027-04-05",
    "2027-05-03", "2027-06-09", "2027-09-15", "2027-10-11", "2027-12-27",
}

# Official US (NYSE / NASDAQ) full market holidays (2025-2027)
US_HOLIDAYS: set[str] = {
    # 2025
    "2025-01-01", "2025-01-09", "2025-01-20", "2025-02-17", "2025-04-18",
    "2025-05-26", "2025-06-19", "2025-07-04", "2025-09-01", "2025-11-27",
    "2025-12-25",
    # 2026
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25",
    "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
    # 2027
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31",
    "2027-06-18", "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24",
}

# Official US 13:00 ET early-close sessions (day before Independence Day, Black Friday, Christmas Eve)
US_EARLY_CLOSE_DAYS: set[str] = {
    "2025-07-03", "2025-11-28", "2025-12-24",
    "2026-07-02", "2026-11-27", "2026-12-24",
    "2027-07-02", "2027-11-26",
}


def to_utc_iso(dt: datetime) -> str:
    return dt.astimezone(TZ_UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    s = str(ts).strip()
    if not s:
        return None
    if s.endswith(" UTC"):
        s = s[:-4].strip() + "+00:00"
    elif s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=TZ_UTC)
        return dt.astimezone(TZ_UTC)
    except Exception:
        return None


def is_trading_day(market: str, d: date) -> bool:
    m = market.lower()
    if m == "crypto":
        return True
    if d.weekday() >= 5:
        return False
    ds = d.isoformat()
    if m == "tw":
        return ds not in TW_HOLIDAYS
    if m == "us":
        return ds not in US_HOLIDAYS
    return True


def is_early_close_day(market: str, d: date) -> bool:
    return market.lower() == "us" and d.isoformat() in US_EARLY_CLOSE_DAYS


def prev_trading_day(market: str, d: date) -> date:
    cur = d - timedelta(days=1)
    while not is_trading_day(market, cur):
        cur -= timedelta(days=1)
    return cur


def session_close_local(market: str, d: date) -> datetime:
    m = market.lower()
    if m == "tw":
        return datetime.combine(d, time(13, 30), tzinfo=TZ_TAIPEI)
    if m == "us":
        close_t = time(13, 0) if is_early_close_day("us", d) else time(16, 0)
        return datetime.combine(d, close_t, tzinfo=TZ_NY)
    # Crypto UTC daily bar closes at next day 00:00:00 UTC
    return datetime.combine(d + timedelta(days=1), time(0, 0), tzinfo=TZ_UTC)


def daily_close_utc_iso(market: str, trade_date_str: str | None) -> str | None:
    """Convert an exchange trade date ('YYYY-MM-DD') to the exact UTC close timestamp of that 1D bar."""
    if not trade_date_str or len(trade_date_str) < 10:
        return None
    try:
        d = date.fromisoformat(trade_date_str[:10])
    except ValueError:
        return None
    return to_utc_iso(session_close_local(market, d))


def is_market_open(market: str, now_utc: datetime | None = None) -> bool:
    m = market.lower()
    if m == "crypto":
        return True
    now = (now_utc or datetime.now(TZ_UTC)).astimezone(TZ_UTC)
    if m == "tw":
        local = now.astimezone(TZ_TAIPEI)
        if not is_trading_day("tw", local.date()):
            return False
        return time(9, 0) <= local.time() < time(13, 30)
    if m == "us":
        local = now.astimezone(TZ_NY)
        if not is_trading_day("us", local.date()):
            return False
        close_t = time(13, 0) if is_early_close_day("us", local.date()) else time(16, 0)
        return time(9, 30) <= local.time() < close_t
    return False


def normalize_and_validate_bar_close_ms(
    market: str,
    timeframe: str,
    open_time_ms: int,
    explicit_close_ms: int | None = None,
) -> int:
    """Validate strict exchange bar boundary alignment and return canonical UTC close timestamp in ms.

    Rules:
      - CRYPTO (1d, 4h, 30m, 1h, 15m): open_time_ms MUST align to exact UTC step_ms boundary.
        explicit_close_ms (if provided) MUST equal open + step (exact) OR open + step - 1 (Binance ms convention).
      - TW (1d, 1h): trading day required; 1H open MUST be on {09:00, 10:00, 11:00, 12:00, 13:00} TST
        closing at {10:00, 11:00, 12:00, 13:00, 13:30} TST (final half-hour bar 13:00-13:30).
      - US (1d, 1h): trading day required (DST-aware America/New_York); 1H open MUST be on
        {09:30, 10:30, 11:30, 12:30} ET (early close -> final half-hour 12:30-13:00 ET) or
        {09:30, 10:30, 11:30, 12:30, 13:30, 14:30, 15:30} ET (regular -> final half-hour 15:30-16:00 ET).
      - Any non-aligned open_time_ms or mismatched explicit_close_ms raises ValueError.
    """
    if isinstance(open_time_ms, bool) or not isinstance(open_time_ms, int) or open_time_ms <= 0:
        raise ValueError(f"INVALID_OPEN_TIME_MS:{open_time_ms!r}")
    if explicit_close_ms is not None and (isinstance(explicit_close_ms, bool) or not isinstance(explicit_close_ms, int) or explicit_close_ms <= 0):
        raise ValueError(f"INVALID_CLOSE_TIME_MS:{explicit_close_ms!r}")

    m = market.lower()
    tf = timeframe.lower()
    if m == "crypto":
        step = TF_SECONDS.get(tf)
        if not step:
            raise ValueError(f"UNSUPPORTED_CRYPTO_TIMEFRAME:{tf}")
        step_ms = step * 1000
        if open_time_ms % step_ms != 0:
            raise ValueError(f"UNALIGNED_CRYPTO_OPEN_TIME:{tf}:{open_time_ms}")
        expected_close = open_time_ms + step_ms
        if explicit_close_ms is not None:
            # Allow exact boundary or Binance (open + step - 1ms) convention ONLY
            if explicit_close_ms not in (expected_close, expected_close - 1):
                raise ValueError(
                    f"UNALIGNED_CRYPTO_CLOSE_TIME:{tf}:explicit={explicit_close_ms},expected={expected_close}"
                )
        return expected_close

    if m == "tw":
        open_local = datetime.fromtimestamp(open_time_ms / 1000.0, tz=TZ_UTC).astimezone(TZ_TAIPEI)
        if not is_trading_day("tw", open_local.date()):
            raise ValueError(f"NON_TRADING_DAY_TW:{open_local.date().isoformat()}")
        sess_close = session_close_local("tw", open_local.date())
        if tf == "1d":
            expected_close = int(sess_close.timestamp() * 1000)
        elif tf == "1h":
            valid_opens = {time(9, 0), time(10, 0), time(11, 0), time(12, 0), time(13, 0)}
            if open_local.time() not in valid_opens or open_time_ms % 1000 != 0:
                raise ValueError(f"UNALIGNED_TW_1H_OPEN:{open_local.isoformat()}")
            close_dt = min(open_local + timedelta(hours=1), sess_close)
            expected_close = int(close_dt.timestamp() * 1000)
        else:
            raise ValueError(f"UNSUPPORTED_TW_TIMEFRAME:{tf}")
        if explicit_close_ms is not None and explicit_close_ms != expected_close:
            raise ValueError(f"TW_CLOSE_TIME_MISMATCH:explicit={explicit_close_ms},expected={expected_close}")
        return expected_close

    if m == "us":
        open_local = datetime.fromtimestamp(open_time_ms / 1000.0, tz=TZ_UTC).astimezone(TZ_NY)
        if not is_trading_day("us", open_local.date()):
            raise ValueError(f"NON_TRADING_DAY_US:{open_local.date().isoformat()}")
        sess_close = session_close_local("us", open_local.date())
        if tf == "1d":
            expected_close = int(sess_close.timestamp() * 1000)
        elif tf == "1h":
            if is_early_close_day("us", open_local.date()):
                valid_opens = {time(9, 30), time(10, 30), time(11, 30), time(12, 30)}
            else:
                valid_opens = {time(9, 30), time(10, 30), time(11, 30), time(12, 30), time(13, 30), time(14, 30), time(15, 30)}
            if open_local.time() not in valid_opens or open_time_ms % 1000 != 0:
                raise ValueError(f"UNALIGNED_US_1H_OPEN:{open_local.isoformat()}")
            close_dt = min(open_local + timedelta(hours=1), sess_close)
            expected_close = int(close_dt.timestamp() * 1000)
        else:
            raise ValueError(f"UNSUPPORTED_US_TIMEFRAME:{tf}")
        if explicit_close_ms is not None and explicit_close_ms != expected_close:
            raise ValueError(f"US_CLOSE_TIME_MISMATCH:explicit={explicit_close_ms},expected={expected_close}")
        return expected_close

    raise ValueError(f"UNSUPPORTED_MARKET:{market}")


def candle_close_time_ms(market: str, timeframe: str, open_time_ms: int) -> int:
    """Return exact exchange-aligned bar close timestamp in UTC milliseconds."""
    m = market.lower()
    tf = timeframe.lower()
    if m == "crypto":
        return int(open_time_ms) + TF_SECONDS.get(tf, 3600) * 1000
    if m == "tw":
        open_local = datetime.fromtimestamp(open_time_ms / 1000.0, tz=TZ_UTC).astimezone(TZ_TAIPEI)
        sess_close = session_close_local("tw", open_local.date())
        if tf == "1d":
            return int(sess_close.timestamp() * 1000)
        if tf == "1h":
            close_dt = min(open_local + timedelta(hours=1), sess_close)
            return int(close_dt.timestamp() * 1000)
    if m == "us":
        open_local = datetime.fromtimestamp(open_time_ms / 1000.0, tz=TZ_UTC).astimezone(TZ_NY)
        sess_close = session_close_local("us", open_local.date())
        if tf == "1d":
            return int(sess_close.timestamp() * 1000)
        if tf == "1h":
            close_dt = min(open_local + timedelta(hours=1), sess_close)
            return int(close_dt.timestamp() * 1000)
    return int(open_time_ms) + TF_SECONDS.get(tf, 3600) * 1000


def is_candle_closed(
    market: str,
    timeframe: str,
    open_time_ms: int,
    now_utc: datetime | None = None,
    grace_seconds: int = 5,
    explicit_close_ms: int | None = None,
) -> bool:
    now_ms = int((now_utc or datetime.now(TZ_UTC)).timestamp() * 1000)
    close_ms = explicit_close_ms if explicit_close_ms is not None else candle_close_time_ms(market, timeframe, open_time_ms)
    return now_ms >= close_ms + grace_seconds * 1000


def expected_latest_closed_bar_utc(
    market: str,
    timeframe: str,
    now_utc: datetime | None = None,
) -> datetime:
    """Return the exact UTC close timestamp of the latest candle that SHOULD already be closed."""
    now = (now_utc or datetime.now(TZ_UTC)).astimezone(TZ_UTC)
    m = market.lower()
    tf = timeframe.lower()

    if m == "crypto":
        step = TF_SECONDS.get(tf, 14400)
        floored = (int(now.timestamp()) // step) * step
        return datetime.fromtimestamp(floored, tz=TZ_UTC)

    if m == "tw":
        local = now.astimezone(TZ_TAIPEI)
        d = local.date()
        if not is_trading_day("tw", d):
            return session_close_local("tw", prev_trading_day("tw", d)).astimezone(TZ_UTC)
        close_dt = session_close_local("tw", d)
        if tf == "1d":
            if local >= close_dt:
                return close_dt.astimezone(TZ_UTC)
            return session_close_local("tw", prev_trading_day("tw", d)).astimezone(TZ_UTC)
        # 1H closed boundaries: 10:00, 11:00, 12:00, 13:00, 13:30 TST
        boundaries = [time(10, 0), time(11, 0), time(12, 0), time(13, 0), time(13, 30)]
        passed = [b for b in boundaries if local >= datetime.combine(d, b, tzinfo=TZ_TAIPEI)]
        if passed:
            return datetime.combine(d, passed[-1], tzinfo=TZ_TAIPEI).astimezone(TZ_UTC)
        return session_close_local("tw", prev_trading_day("tw", d)).astimezone(TZ_UTC)

    if m == "us":
        local = now.astimezone(TZ_NY)
        d = local.date()
        if not is_trading_day("us", d):
            return session_close_local("us", prev_trading_day("us", d)).astimezone(TZ_UTC)
        close_dt = session_close_local("us", d)
        if tf == "1d":
            if local >= close_dt:
                return close_dt.astimezone(TZ_UTC)
            return session_close_local("us", prev_trading_day("us", d)).astimezone(TZ_UTC)
        if is_early_close_day("us", d):
            boundaries = [time(10, 30), time(11, 30), time(12, 30), time(13, 0)]
        else:
            boundaries = [time(10, 30), time(11, 30), time(12, 30), time(13, 30), time(14, 30), time(15, 30), time(16, 0)]
        passed = [b for b in boundaries if local >= datetime.combine(d, b, tzinfo=TZ_NY)]
        if passed:
            return datetime.combine(d, passed[-1], tzinfo=TZ_NY).astimezone(TZ_UTC)
        return session_close_local("us", prev_trading_day("us", d)).astimezone(TZ_UTC)

    return now


def sanitize_intraday_bars(
    market: str,
    timeframe: str,
    bars: list[dict[str, Any]],
    now_utc: datetime | None = None,
    grace_seconds: int = 5,
    expected_daily_close: float | None = None,
    expected_daily_date: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Filter raw intraday bars to strictly closed, valid exchange-session bars.

    Implements scoring_rules_v2_1.json `yahoo_tw_special_checks` & closed-bar rules:
    - Excludes in-progress unclosed bars (`close_ms > now_ms - grace`).
    - Excludes synthetic zero-volume flat tail bars (`v == 0 and o == h == l == c`).
    - Excludes zero-volume opening artifacts on TW/US.
    - Excludes off-session / weekend / holiday timestamps for TW/US.
    - Checks 1D close vs last closed 1H bar close consistency (<= 0.5% tolerance when same session).
    """
    m = market.lower()
    tf = timeframe.lower()
    now = (now_utc or datetime.now(TZ_UTC)).astimezone(TZ_UTC)
    clean: list[dict[str, Any]] = []
    excluded_unclosed = 0
    excluded_synthetic = 0
    excluded_off_session = 0
    excluded_unaligned = 0

    for b in bars:
        # Support both dict {t,o,h,l,c,v} and compact list [t,o,h,l,c,v]
        if isinstance(b, dict):
            t_raw = b.get("open_time_ms") if "open_time_ms" in b else int(b["t"]) * 1000
            explicit_close = b.get("close_time_ms")
            o, h, l, c, v = float(b.get("open", b.get("o", 0))), float(b.get("high", b.get("h", 0))), float(b.get("low", b.get("l", 0))), float(b.get("close", b.get("c", 0))), float(b.get("volume", b.get("v", 0)))
        else:
            t_raw = int(b[0]) * 1000 if int(b[0]) < 10_000_000_000 else int(b[0])
            explicit_close = None
            o, h, l, c, v = float(b[1]), float(b[2]), float(b[3]), float(b[4]), float(b[5])

        if not all(math.isfinite(x) for x in (o, h, l, c, v)) or c <= 0 or h <= 0 or l <= 0 or o <= 0 or v < 0:
            excluded_synthetic += 1
            continue

        # Check exchange session membership for TW/US
        if m == "tw":
            loc = datetime.fromtimestamp(t_raw / 1000.0, tz=TZ_UTC).astimezone(TZ_TAIPEI)
            if not is_trading_day("tw", loc.date()) or not (time(9, 0) <= loc.time() < time(13, 30)):
                excluded_off_session += 1
                continue
        elif m == "us":
            loc = datetime.fromtimestamp(t_raw / 1000.0, tz=TZ_UTC).astimezone(TZ_NY)
            close_t = time(13, 0) if is_early_close_day("us", loc.date()) else time(16, 0)
            if not is_trading_day("us", loc.date()) or not (time(9, 30) <= loc.time() < close_t):
                excluded_off_session += 1
                continue

        # Strict exchange timestamp boundary alignment check
        try:
            aligned_close_ms = normalize_and_validate_bar_close_ms(m, tf, int(t_raw), explicit_close)
        except ValueError:
            excluded_unaligned += 1
            continue

        # Exclude synthetic zero-volume flat bars & opening zero-vol artifacts on equities
        if m in ("tw", "us") and v <= 0 and abs(h - l) < 1e-9 and abs(o - c) < 1e-9:
            excluded_synthetic += 1
            continue

        if not is_candle_closed(m, tf, t_raw, now_utc=now, grace_seconds=grace_seconds, explicit_close_ms=aligned_close_ms):
            excluded_unclosed += 1
            continue

        clean.append(b)

    # Check 1D vs last closed 1H close consistency (when on same trade date)
    daily_1h_diff_pct: float | None = None
    daily_1h_consistent: bool | None = None
    if clean and expected_daily_close and expected_daily_close > 0 and expected_daily_date and m in ("tw", "us"):
        last = clean[-1]
        lt_ms = (last.get("open_time_ms") if isinstance(last, dict) and "open_time_ms" in last
                 else (int(last["t"]) * 1000 if isinstance(last, dict) else (int(last[0]) * 1000 if int(last[0]) < 10_000_000_000 else int(last[0]))))
        lc = float(last.get("close", last.get("c", 0)) if isinstance(last, dict) else last[4])
        tz = TZ_TAIPEI if m == "tw" else TZ_NY
        last_date = datetime.fromtimestamp(lt_ms / 1000.0, tz=TZ_UTC).astimezone(tz).date().isoformat()
        if last_date == expected_daily_date:
            daily_1h_diff_pct = round(abs(lc - expected_daily_close) / expected_daily_close * 100.0, 3)
            daily_1h_consistent = daily_1h_diff_pct <= 0.5

    return clean, {
        "input_bars": len(bars),
        "closed_valid_bars": len(clean),
        "excluded_unclosed": excluded_unclosed,
        "excluded_synthetic_zero_vol": excluded_synthetic,
        "excluded_off_session": excluded_off_session,
        "excluded_unaligned": excluded_unaligned,
        "daily_1h_diff_pct": daily_1h_diff_pct,
        "daily_1h_consistent": daily_1h_consistent,
    }


def get_session_phase(market: str, now_utc: datetime | None = None) -> dict[str, Any]:
    """Return explicit exchange session phase & whether an intraday bar is currently open/unclosed."""
    now = (now_utc or datetime.now(TZ_UTC)).astimezone(TZ_UTC)
    m = market.lower()
    if m == "crypto":
        return {
            "session_phase": "CONTINUOUS_24_7",
            "market_open_now": True,
            "is_trading_day_today": True,
            "is_early_close_today": False,
            "intraday_bar_pending": False,
            "current_session_close_utc": None,
        }

    tz = TZ_TAIPEI if m == "tw" else TZ_NY
    local = now.astimezone(tz)
    d = local.date()
    open_t = time(9, 0) if m == "tw" else time(9, 30)
    early_close = is_early_close_day(m, d)
    close_dt = session_close_local(m, d)

    if d.weekday() >= 5:
        phase = "MARKET_CLOSED_WEEKEND"
        trading_today = False
    elif not is_trading_day(m, d):
        phase = "MARKET_CLOSED_HOLIDAY"
        trading_today = False
    else:
        trading_today = True
        if open_t <= local.time() < close_dt.time():
            phase = "EARLY_CLOSE_SESSION_OPEN" if early_close else "REGULAR_SESSION_OPEN"
        elif local.time() < open_t:
            phase = "PRE_MARKET_CLOSED"
        else:
            phase = "POST_CLOSE_CLOSED"

    open_now = phase in ("REGULAR_SESSION_OPEN", "EARLY_CLOSE_SESSION_OPEN")
    return {
        "session_phase": phase,
        "market_open_now": open_now,
        "is_trading_day_today": trading_today,
        "is_early_close_today": early_close,
        "intraday_bar_pending": open_now,
        "current_session_close_utc": to_utc_iso(close_dt) if trading_today else None,
    }


def _is_valid_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val))


def _is_strict_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def classify_market_freshness(
    market: str,
    latest_closed_bar_utc: str | None,
    *,
    primary_timeframe: str,
    now_utc: datetime | None = None,
    coverage_pct: float = 100.0,
    fresh_coverage_pct: float | None = None,
    min_coverage_pct: float = 90.0,
    source_error: bool = False,
    prev_watermark_utc: str | None = None,
) -> dict[str, Any]:
    """Classify market health into the strict 6-state P0 taxonomy plus explicit session phase.

    V2.3.2 Fail-Closed Rules:
      - Exact equality against expected latest CLOSED bar (no one-bar tolerance).
      - Future / unclosed timestamps (> now or > expected_dt — ZERO future seconds allowed)
        fail-closed as SOURCE_ERROR with clock_anomaly recorded.
      - Unreasonable or non-numeric coverage (< 0 or > 100 or NaN/bool) fails-closed as SOURCE_ERROR.
      - Freshness gate evaluates `fresh_coverage_pct` (defaults to `coverage_pct`), so 1 latest + 99 stale
        NEVER classifies as FRESH, MARKET_CLOSED_EXPECTED, or NO_NEW_CANDLE.

    States:
      - SOURCE_ERROR
      - STALE
      - PARTIAL_COVERAGE
      - MARKET_CLOSED_EXPECTED
      - NO_NEW_CANDLE
      - FRESH
    """
    now = (now_utc or datetime.now(TZ_UTC)).astimezone(TZ_UTC)
    m = market.lower()
    tf = primary_timeframe.lower()
    expected_dt = expected_latest_closed_bar_utc(m, tf, now_utc=now)
    actual_dt = parse_utc_iso(latest_closed_bar_utc)
    phase_info = get_session_phase(m, now_utc=now)

    cov_valid = _is_valid_number(coverage_pct) and 0.0 <= float(coverage_pct) <= 100.0
    eff_fresh_raw = coverage_pct if fresh_coverage_pct is None else fresh_coverage_pct
    fresh_cov_valid = _is_valid_number(eff_fresh_raw) and 0.0 <= float(eff_fresh_raw) <= 100.0

    lag_hours = round((now - actual_dt).total_seconds() / 3600.0, 2) if actual_dt else None
    behind_expected_hours = round((expected_dt - actual_dt).total_seconds() / 3600.0, 2) if actual_dt else None
    clock_anomaly = bool(actual_dt is not None and actual_dt > now)

    if source_error:
        status = "SOURCE_ERROR"
        reason = "Upstream source fetch failed; last valid snapshot preserved."
    elif not cov_valid or not fresh_cov_valid:
        status = "SOURCE_ERROR"
        reason = f"Unreasonable or invalid coverage values (coverage_pct={coverage_pct!r}, fresh_coverage_pct={eff_fresh_raw!r})."
    elif actual_dt is None:
        status = "STALE"
        reason = "No valid closed candle timestamp recorded."
    elif actual_dt > now:
        status = "SOURCE_ERROR"
        reason = (
            f"Clock anomaly / future {tf.upper()} bar timestamp {to_utc_iso(actual_dt)} exceeds "
            f"current UTC {to_utc_iso(now)} (zero future skew allowed)."
        )
    elif actual_dt > expected_dt:
        status = "SOURCE_ERROR"
        reason = (
            f"Unclosed or future {tf.upper()} bar timestamp {to_utc_iso(actual_dt)} exceeds "
            f"expected closed bar {to_utc_iso(expected_dt)} (now={to_utc_iso(now)})."
        )
    elif actual_dt < expected_dt:
        status = "STALE"
        reason = (
            f"Latest closed {tf.upper()} bar {to_utc_iso(actual_dt)} lags expected "
            f"{to_utc_iso(expected_dt)} by {behind_expected_hours}h."
        )
    elif float(eff_fresh_raw) <= 0.0:
        status = "STALE"
        reason = f"Zero symbols match expected closed {tf.upper()} bar {to_utc_iso(expected_dt)} (fresh_coverage_pct=0.0%)."
    elif float(eff_fresh_raw) < min_coverage_pct:
        status = "PARTIAL_COVERAGE"
        reason = (
            f"Fresh symbol coverage {float(eff_fresh_raw):.2f}% < threshold {min_coverage_pct:.1f}% "
            f"(historical/valid coverage={float(coverage_pct):.2f}%)."
        )
    elif float(coverage_pct) < min_coverage_pct:
        status = "PARTIAL_COVERAGE"
        reason = f"Valid symbol coverage {float(coverage_pct):.2f}% < threshold {min_coverage_pct:.1f}%."
    elif m in ("tw", "us") and not phase_info["market_open_now"] and lag_hours is not None and lag_hours > 2.5:
        status = "MARKET_CLOSED_EXPECTED"
        reason = (
            f"Market closed ({phase_info['session_phase']}); last session close "
            f"{to_utc_iso(actual_dt)} matches expected."
        )
    elif prev_watermark_utc and parse_utc_iso(prev_watermark_utc) == actual_dt:
        status = "NO_NEW_CANDLE"
        reason = f"No new closed {tf.upper()} candle since prior watermark {prev_watermark_utc}."
    else:
        status = "FRESH"
        if phase_info["intraday_bar_pending"]:
            reason = (
                f"Latest closed {tf.upper()} bar {to_utc_iso(actual_dt)} is current "
                f"(active session open; current bar not yet closed)."
            )
        else:
            reason = f"Latest closed {tf.upper()} bar {to_utc_iso(actual_dt)} is current."

    return {
        "freshness_status": status,
        "reason": reason,
        "clock_anomaly": clock_anomaly,
        "session_phase": phase_info["session_phase"],
        "market_open_now": phase_info["market_open_now"],
        "intraday_bar_pending": phase_info["intraday_bar_pending"],
        "current_session_close_utc": phase_info["current_session_close_utc"],
        "expected_latest_closed_bar_utc": to_utc_iso(expected_dt),
        "actual_latest_closed_bar_utc": to_utc_iso(actual_dt) if actual_dt else None,
        "data_lag_hours": round(max(0.0, lag_hours), 2) if (lag_hours is not None and lag_hours >= 0.0) else lag_hours,
        "behind_expected_hours": round(max(0.0, behind_expected_hours), 2) if (behind_expected_hours is not None and behind_expected_hours >= 0.0) else behind_expected_hours,
        "coverage_pct": round(float(coverage_pct), 2) if cov_valid else None,
        "fresh_coverage_pct": round(float(eff_fresh_raw), 2) if fresh_cov_valid else None,
    }


VALID_FRESHNESS_STATES: set[str] = {
    "FRESH",
    "MARKET_CLOSED_EXPECTED",
    "NO_NEW_CANDLE",
    "PARTIAL_COVERAGE",
    "STALE",
    "SOURCE_ERROR",
}
VALID_INTEGRITY_STATES: set[str] = {"PASS", "WARN", "FAIL"}
REQUIRED_TIMEFRAMES_BY_MARKET: dict[str, tuple[str, ...]] = {
    "tw": ("1d", "1h"),
    "us": ("1d", "1h"),
    "crypto": ("1d", "4h", "30m"),
}
TRIGGER_TIMEFRAME_BY_MARKET: dict[str, str] = {
    "tw": "1h",
    "us": "1h",
    "crypto": "4h",
}
RATIO_MATH_TOLERANCE_PCT: float = 0.11


def _extract_consistent_int(
    sources: list[tuple[str, Any]],
    *,
    field_label: str,
    require_present: bool = True,
    require_positive: bool = False,
) -> tuple[int | None, str | None]:
    """Extract a strict non-bool integer across aliases, failing if any alias has wrong type, <0, or contradicts."""
    found: list[tuple[str, int]] = []
    for src_name, val in sources:
        if val is None:
            continue
        if not _is_strict_int(val):
            return None, f"manifest_invalid_int_type:{src_name}"
        if val < 0:
            return None, f"manifest_negative_count:{src_name}={val}"
        found.append((src_name, val))
    if not found:
        if require_present:
            return None, f"manifest_missing_required_count:{field_label}"
        return None, None
    first_src, first_val = found[0]
    for src_name, val in found[1:]:
        if val != first_val:
            return None, f"manifest_contradictory_counts:{field_label}({first_src}={first_val}!={src_name}={val})"
    if require_positive and first_val <= 0:
        return None, f"manifest_invalid_denominator:{field_label}={first_val}<=0"
    return first_val, None


def validate_manifest_entry_fail_closed(
    entry: Any,
    market: str,
    *,
    now_utc: datetime | None = None,
    root_manifest: dict[str, Any] | None = None,
    actual_symbol_set: set[str] | None = None,
) -> dict[str, Any]:
    """Single canonical V2.3.2 fail-closed manifest validator shared by ETL, P1, P2, GHA & Verifier.

    Enforces ALL P0-1 guarantees with ZERO silent fallbacks:
      1. Root & entry timestamps: ZERO future skew allowed (even +1s / +30s / +59s / 2099 fails closed
         with clock_anomaly=True, NEVER FRESH).
      2. Primary market timestamps: ALL present aliases (market_data_as_of_utc, latest_closed_candle_utc,
         as_of_4h_utc, as_of_date, latest_closed_bar_utc[primary_tf], by_timeframe[primary_tf].latest_closed_bar_utc)
         MUST be non-contradictory.
      3. All 5 required integer counts MUST exist, be strict non-bool ints, denominator > 0, semantically bounded,
         and non-contradictory across top-level / counts / timeframe_validation aliases:
           - official_universe_count (> 0)
           - valid_market_data_count (0 <= valid <= official)
           - history_sufficient_count (0 <= hist <= valid)
           - latest_bar_fresh_count (0 <= fresh <= valid)
           - structure_scanned_count (0 <= scanned <= valid and <= min(trigger_tf hist, trigger_tf fresh))
      4. All 4 required ratios MUST exist, be finite non-bool floats in [0, 100], and mathematically consistent
         with (count / official_universe_count * 100):
           - coverage_pct
           - historical_coverage_pct
           - fresh_coverage_pct
           - structure_scan_rate_pct
      5. Nested timeframe_validation.by_timeframe MUST exist for all required TFs (TW/US: 1d+1h; Crypto: 1d+4h+30m)
         with exact count partition (fresh + stale + future == valid), ratio math consistency, zero future anomalies,
         and exact expected closed bar verification.
      6. Optional actual_symbol_set cross-check ensures manifest valid count equals actual exported symbols.
    """
    m = market.lower()
    if m not in REQUIRED_TIMEFRAMES_BY_MARKET:
        return {
            "manifest_valid": False,
            "freshness_status": "SOURCE_ERROR",
            "integrity_status": "FAIL",
            "clock_anomaly": False,
            "reason": f"manifest_unsupported_market:{market}",
            "expected_latest_closed_bar_utc": None,
            "actual_latest_closed_bar_utc": None,
            "per_timeframe": {},
        }

    now = (now_utc or datetime.now(TZ_UTC)).astimezone(TZ_UTC)
    primary_tf = "4h" if m == "crypto" else "1d"
    trigger_tf = TRIGGER_TIMEFRAME_BY_MARKET[m]
    required_tfs = REQUIRED_TIMEFRAMES_BY_MARKET[m]
    expected_dt = expected_latest_closed_bar_utc(m, primary_tf, now_utc=now)
    expected_iso = to_utc_iso(expected_dt)

    def _fail(
        reason: str,
        *,
        actual_bar: Any = None,
        clock_anomaly: bool = False,
        freshness_status: str = "SOURCE_ERROR",
        reported_status: str | None = None,
        integrity_status: str = "FAIL",
        per_timeframe: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return {
            "manifest_valid": False,
            "freshness_status": freshness_status,
            "reported_freshness_status": reported_status,
            "integrity_status": integrity_status,
            "clock_anomaly": clock_anomaly,
            "reason": reason,
            "expected_latest_closed_bar_utc": expected_iso,
            "actual_latest_closed_bar_utc": actual_bar if isinstance(actual_bar, str) else None,
            "per_timeframe": per_timeframe or {},
        }

    # 0. Root manifest validation (timestamps, schema_version)
    root_gen_dts: list[tuple[str, datetime]] = []
    if root_manifest is not None:
        if not isinstance(root_manifest, dict) or not isinstance(root_manifest.get("markets"), dict):
            return _fail("manifest_root_invalid_schema")
        for root_ts_key in ("generated_at_utc", "data_generated_at_utc", "updated_at_utc"):
            if root_ts_key in root_manifest and root_manifest[root_ts_key] is not None:
                raw_rts = root_manifest[root_ts_key]
                if not isinstance(raw_rts, str) or not raw_rts.strip():
                    return _fail(f"manifest_root_invalid_type:{root_ts_key}")
                rts_dt = parse_utc_iso(raw_rts)
                if rts_dt is None:
                    return _fail(f"manifest_root_unparseable_timestamp:{root_ts_key}")
                if rts_dt > now:
                    return _fail(
                        f"manifest_root_future_timestamp:{root_ts_key}={raw_rts}>now={to_utc_iso(now)}",
                        clock_anomaly=True,
                    )
                if root_ts_key in ("generated_at_utc", "data_generated_at_utc"):
                    root_gen_dts.append((root_ts_key, rts_dt))
        if not root_gen_dts:
            return _fail("manifest_root_missing_generated_at_utc")
        if len(root_gen_dts) >= 2:
            # generated_at_utc is minute-precision ("%Y-%m-%d %H:%M UTC") while data_generated_at_utc is second-precision
            if abs((root_gen_dts[0][1] - root_gen_dts[1][1]).total_seconds()) > 60:
                return _fail(
                    f"manifest_root_contradictory_timestamps:{root_gen_dts[0][0]}={to_utc_iso(root_gen_dts[0][1])}"
                    f"!={root_gen_dts[1][0]}={to_utc_iso(root_gen_dts[1][1])}"
                )

    if not isinstance(entry, dict):
        return _fail(f"manifest_market_missing_or_invalid:{m}")

    # 1. Required status & integrity fields
    raw_status = entry.get("freshness_status")
    raw_integrity = entry.get("integrity_status")
    if not isinstance(raw_status, str) or not isinstance(raw_integrity, str):
        return _fail("manifest_invalid_field_types:status_or_integrity")

    reported_status = raw_status.strip().upper()
    integrity_status = raw_integrity.strip().upper()
    if reported_status not in VALID_FRESHNESS_STATES:
        return _fail(f"manifest_invalid_freshness_status:{reported_status or 'EMPTY'}")
    if integrity_status not in VALID_INTEGRITY_STATES:
        return _fail(f"manifest_invalid_integrity_status:{integrity_status or 'EMPTY'}", reported_status=reported_status)

    # 2. Primary market timestamp & strict alias consistency
    primary_alias_keys = ("market_data_as_of_utc", "latest_closed_candle_utc", "as_of_4h_utc") if m == "crypto" else (
        "market_data_as_of_utc", "latest_closed_candle_utc"
    )
    parsed_primary_aliases: list[tuple[str, str, datetime]] = []
    for k in primary_alias_keys:
        if k in entry and entry[k] is not None:
            v = entry[k]
            if not isinstance(v, str) or not v.strip():
                return _fail(f"manifest_invalid_type:{k}", reported_status=reported_status, integrity_status=integrity_status)
            dt_v = parse_utc_iso(v)
            if dt_v is None:
                return _fail(f"manifest_unparseable_timestamp:{k}={v}", actual_bar=v, reported_status=reported_status, integrity_status=integrity_status)
            parsed_primary_aliases.append((k, v.strip(), dt_v))

    if not parsed_primary_aliases:
        return _fail("manifest_missing_required_field:market_data_as_of_utc", reported_status=reported_status, integrity_status=integrity_status)

    first_alias_key, latest_bar, actual_dt = parsed_primary_aliases[0]
    for k, v, dt_v in parsed_primary_aliases[1:]:
        if dt_v != actual_dt:
            return _fail(
                f"manifest_contradictory_primary_timestamps:{first_alias_key}={latest_bar}!={k}={v}",
                actual_bar=latest_bar,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )

    if actual_dt > now:
        return _fail(
            f"manifest_future_timestamp:market_data_as_of_utc={latest_bar}>now={to_utc_iso(now)}",
            actual_bar=latest_bar,
            clock_anomaly=True,
            reported_status=reported_status,
            integrity_status=integrity_status,
        )
    if actual_dt > expected_dt:
        return _fail(
            f"manifest_unclosed_or_future_bar:{latest_bar}>expected={expected_iso}",
            actual_bar=latest_bar,
            reported_status=reported_status,
            integrity_status=integrity_status,
        )

    # Check as_of_date consistency if present
    if "as_of_date" in entry and entry["as_of_date"] is not None:
        raw_aod = entry["as_of_date"]
        if not isinstance(raw_aod, str) or len(raw_aod.strip()) != 10:
            return _fail("manifest_invalid_type:as_of_date", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        aod = raw_aod.strip()
        try:
            aod_date = date.fromisoformat(aod)
        except ValueError:
            return _fail(f"manifest_unparseable_as_of_date:{aod}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        if m in ("tw", "us"):
            exp_from_aod = daily_close_utc_iso(m, aod)
            if exp_from_aod is None or parse_utc_iso(exp_from_aod) != actual_dt:
                return _fail(
                    f"manifest_contradictory_as_of_date:as_of_date={aod}({exp_from_aod})!=primary={latest_bar}",
                    actual_bar=latest_bar,
                    reported_status=reported_status,
                    integrity_status=integrity_status,
                )
        else:
            delta_days = (actual_dt.date() - aod_date).days
            if delta_days not in (0, 1):
                return _fail(
                    f"manifest_contradictory_as_of_date:crypto as_of_date={aod} vs primary={latest_bar}",
                    actual_bar=latest_bar,
                    reported_status=reported_status,
                    integrity_status=integrity_status,
                )

    # 3. Generation & update timestamps (ZERO future skew allowed)
    raw_gen = entry.get("data_generated_at_utc")
    if not isinstance(raw_gen, str) or not raw_gen.strip():
        return _fail("manifest_missing_required_field:data_generated_at_utc", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    gen_dt = parse_utc_iso(raw_gen)
    if gen_dt is None:
        return _fail(f"manifest_unparseable_timestamp:data_generated_at_utc={raw_gen}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    if gen_dt > now:
        return _fail(
            f"manifest_future_timestamp:data_generated_at_utc={raw_gen}>now={to_utc_iso(now)}",
            actual_bar=latest_bar,
            clock_anomaly=True,
            reported_status=reported_status,
            integrity_status=integrity_status,
        )

    raw_last_ok = entry.get("last_successful_update_utc")
    last_ok_dt: datetime | None = None
    if raw_last_ok is None:
        if reported_status != "SOURCE_ERROR" or integrity_status != "FAIL":
            return _fail("manifest_missing_required_field:last_successful_update_utc", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    else:
        if not isinstance(raw_last_ok, str) or not raw_last_ok.strip():
            return _fail("manifest_invalid_type:last_successful_update_utc", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        last_ok_dt = parse_utc_iso(raw_last_ok)
        if last_ok_dt is None:
            return _fail(f"manifest_unparseable_timestamp:last_successful_update_utc={raw_last_ok}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        if last_ok_dt > now:
            return _fail(
                f"manifest_future_timestamp:last_successful_update_utc={raw_last_ok}>now={to_utc_iso(now)}",
                actual_bar=latest_bar,
                clock_anomaly=True,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )

    for opt_ts_key in ("updated_at_utc", "last_attempt_utc", "last_1h_refresh_utc"):
        if opt_ts_key in entry and entry[opt_ts_key] is not None:
            val = entry[opt_ts_key]
            if not isinstance(val, str) or not val.strip():
                return _fail(f"manifest_invalid_type:{opt_ts_key}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
            opt_dt = parse_utc_iso(val)
            if opt_dt is None:
                return _fail(f"manifest_unparseable_timestamp:{opt_ts_key}={val}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
            if opt_dt > now:
                return _fail(
                    f"manifest_future_timestamp:{opt_ts_key}={val}>now={to_utc_iso(now)}",
                    actual_bar=latest_bar,
                    clock_anomaly=True,
                    reported_status=reported_status,
                    integrity_status=integrity_status,
                )

    if actual_dt > gen_dt:
        return _fail(
            f"manifest_contradictory_timestamps:bar={latest_bar}>generated={raw_gen}",
            actual_bar=latest_bar,
            reported_status=reported_status,
            integrity_status=integrity_status,
        )
    if root_gen_dts and actual_dt > max(dt for _, dt in root_gen_dts):
        return _fail(
            f"manifest_contradictory_root_timestamp:bar={latest_bar}>root_generated={to_utc_iso(max(dt for _, dt in root_gen_dts))}",
            actual_bar=latest_bar,
            reported_status=reported_status,
            integrity_status=integrity_status,
        )
    if last_ok_dt is not None:
        if actual_dt > last_ok_dt:
            return _fail(
                f"manifest_contradictory_timestamps:bar={latest_bar}>last_successful_update={raw_last_ok}",
                actual_bar=latest_bar,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )
        if reported_status in ("FRESH", "MARKET_CLOSED_EXPECTED", "NO_NEW_CANDLE") and last_ok_dt > gen_dt:
            return _fail(
                f"manifest_contradictory_timestamps:last_successful_update={raw_last_ok}>generated={raw_gen}",
                actual_bar=latest_bar,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )

    # 4. Required timeframe_validation & counts structures
    tf_val = entry.get("timeframe_validation")
    if not isinstance(tf_val, dict):
        return _fail("manifest_missing_required_field:timeframe_validation", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    by_tf = tf_val.get("by_timeframe")
    if not isinstance(by_tf, dict):
        return _fail("manifest_missing_required_field:timeframe_validation.by_timeframe", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    counts_obj = entry.get("counts")
    if counts_obj is not None and not isinstance(counts_obj, dict):
        return _fail("manifest_invalid_type:counts", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    counts_dict = counts_obj if isinstance(counts_obj, dict) else {}

    prim_tf_obj = by_tf.get(primary_tf)
    trig_tf_obj = by_tf.get(trigger_tf)
    if not isinstance(prim_tf_obj, dict):
        return _fail(f"manifest_missing_required_timeframe:{primary_tf}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    if not isinstance(trig_tf_obj, dict):
        return _fail(f"manifest_missing_required_timeframe:{trigger_tf}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    # Extract & cross-check all 5 mandatory integer counts (ZERO silent fallbacks)
    official_cnt, err = _extract_consistent_int(
        [
            ("counts.official_universe_count", counts_dict.get("official_universe_count")),
            ("counts.official_universe", counts_dict.get("official_universe")),
            ("official_universe_count", entry.get("official_universe_count")),
            ("symbols_requested", entry.get("symbols_requested")),
            ("timeframe_validation.official_universe_count", tf_val.get("official_universe_count")),
        ],
        field_label="official_universe_count",
        require_present=True,
        require_positive=True,
    )
    if err or official_cnt is None:
        return _fail(err or "manifest_missing_official_universe_count", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    valid_cnt, err = _extract_consistent_int(
        [
            ("counts.valid_market_data_count", counts_dict.get("valid_market_data_count")),
            ("valid_market_data_count", entry.get("valid_market_data_count")),
            ("symbols_succeeded", entry.get("symbols_succeeded")),
            ("timeframe_validation.valid_market_data_count", tf_val.get("valid_market_data_count")),
            (f"by_timeframe.{primary_tf}.valid_symbols", prim_tf_obj.get("valid_symbols")),
        ],
        field_label="valid_market_data_count",
        require_present=True,
    )
    if err or valid_cnt is None:
        return _fail(err or "manifest_missing_valid_market_data_count", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    hist_cnt, err = _extract_consistent_int(
        [
            ("counts.history_sufficient_count", counts_dict.get("history_sufficient_count")),
            ("history_sufficient_count", entry.get("history_sufficient_count")),
            ("timeframe_validation.history_sufficient_count", tf_val.get("history_sufficient_count")),
            (f"by_timeframe.{primary_tf}.history_sufficient_symbols", prim_tf_obj.get("history_sufficient_symbols")),
        ],
        field_label="history_sufficient_count",
        require_present=True,
    )
    if err or hist_cnt is None:
        return _fail(err or "manifest_missing_history_sufficient_count", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    fresh_cnt, err = _extract_consistent_int(
        [
            ("counts.latest_bar_fresh_count", counts_dict.get("latest_bar_fresh_count")),
            ("counts.latest_data_fresh", counts_dict.get("latest_data_fresh")),
            ("latest_bar_fresh_count", entry.get("latest_bar_fresh_count")),
            ("timeframe_validation.latest_bar_fresh_count", tf_val.get("latest_bar_fresh_count")),
            (f"by_timeframe.{primary_tf}.fresh_symbols", prim_tf_obj.get("fresh_symbols")),
        ],
        field_label="latest_bar_fresh_count",
        require_present=True,
    )
    if err or fresh_cnt is None:
        return _fail(err or "manifest_missing_latest_bar_fresh_count", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    scanned_cnt, err = _extract_consistent_int(
        [
            ("counts.structure_scanned_count", counts_dict.get("structure_scanned_count")),
            ("structure_scanned_count", entry.get("structure_scanned_count")),
            ("timeframe_validation.structure_scanned_count", tf_val.get("structure_scanned_count")),
            (f"by_timeframe.{trigger_tf}.structure_scannable_symbols", trig_tf_obj.get("structure_scannable_symbols")),
            (f"by_timeframe.{trigger_tf}.structure_scanned_symbols", trig_tf_obj.get("structure_scanned_symbols")),
        ],
        field_label="structure_scanned_count",
        require_present=True,
    )
    if err or scanned_cnt is None:
        return _fail(err or "manifest_missing_structure_scanned_count", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    stale_cnt, err = _extract_consistent_int(
        [
            ("counts.stale", counts_dict.get("stale")),
            ("counts.stale_symbols", counts_dict.get("stale_symbols")),
            ("timeframe_validation.stale_symbols", tf_val.get("stale_symbols")),
            (f"by_timeframe.{primary_tf}.stale_symbols", prim_tf_obj.get("stale_symbols")),
        ],
        field_label="stale_symbols",
        require_present=False,
    )
    if err:
        return _fail(err, actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    # Semantic integer bounds
    if valid_cnt > official_cnt:
        return _fail(f"manifest_count_out_of_bounds:valid={valid_cnt}>official={official_cnt}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    if hist_cnt > valid_cnt:
        return _fail(f"manifest_count_out_of_bounds:history_sufficient={hist_cnt}>valid={valid_cnt}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    if fresh_cnt > valid_cnt:
        return _fail(f"manifest_count_out_of_bounds:fresh={fresh_cnt}>valid={valid_cnt}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    if scanned_cnt > valid_cnt:
        return _fail(f"manifest_count_out_of_bounds:structure_scanned={scanned_cnt}>valid={valid_cnt}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    if stale_cnt is not None and fresh_cnt + stale_cnt > valid_cnt:
        return _fail(f"manifest_count_partition_invalid:fresh({fresh_cnt})+stale({stale_cnt})>valid({valid_cnt})", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    # Optional actual symbol set verification
    if actual_symbol_set is not None and len(actual_symbol_set) != valid_cnt:
        return _fail(
            f"manifest_actual_symbol_set_mismatch:manifest_valid_count={valid_cnt}!=actual_symbols={len(actual_symbol_set)}",
            actual_bar=latest_bar,
            reported_status=reported_status,
            integrity_status=integrity_status,
        )

    # 5. All 4 required ratios (ZERO missing, ZERO fallback, strict math & alias consistency)
    ratio_specs = [
        ("coverage_pct", valid_cnt),
        ("historical_coverage_pct", hist_cnt),
        ("fresh_coverage_pct", fresh_cnt),
        ("structure_scan_rate_pct", scanned_cnt),
    ]
    ratios: dict[str, float] = {}
    for ratio_key, numerator in ratio_specs:
        if ratio_key not in entry or entry[ratio_key] is None:
            return _fail(f"manifest_missing_required_field:{ratio_key}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        raw_r = entry[ratio_key]
        if not _is_valid_number(raw_r):
            return _fail(f"manifest_invalid_type:{ratio_key}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        r_val = float(raw_r)
        if r_val < 0.0 or r_val > 100.0:
            return _fail(f"manifest_unreasonable_coverage:{ratio_key}={r_val}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        expected_r = 100.0 * numerator / official_cnt
        if abs(r_val - expected_r) > RATIO_MATH_TOLERANCE_PCT:
            return _fail(
                f"manifest_ratio_count_mismatch:{ratio_key}={r_val:.2f}%!=expected({numerator}/{official_cnt}={expected_r:.2f}%)",
                actual_bar=latest_bar,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )
        # All preserved nested coverage aliases (timeframe_validation.*, counts.*) MUST agree with top-level!
        for alias_label, alias_val in (
            (f"timeframe_validation.{ratio_key}", tf_val.get(ratio_key)),
            (f"counts.{ratio_key}", counts_dict.get(ratio_key)),
        ):
            if alias_val is not None:
                if not _is_valid_number(alias_val) or float(alias_val) < 0.0 or float(alias_val) > 100.0:
                    return _fail(
                        f"manifest_invalid_nested_ratio:{alias_label}={alias_val!r}",
                        actual_bar=latest_bar,
                        reported_status=reported_status,
                        integrity_status=integrity_status,
                    )
                if abs(float(alias_val) - r_val) > 0.02 or abs(float(alias_val) - expected_r) > RATIO_MATH_TOLERANCE_PCT:
                    return _fail(
                        f"manifest_contradictory_nested_ratio:{alias_label}={float(alias_val):.2f}%!=top_level({r_val:.2f}%)",
                        actual_bar=latest_bar,
                        reported_status=reported_status,
                        integrity_status=integrity_status,
                    )
        ratios[ratio_key] = r_val

    if "fresh_pct" in tf_val and tf_val["fresh_pct"] is not None:
        if not _is_valid_number(tf_val["fresh_pct"]) or abs(float(tf_val["fresh_pct"]) - ratios["fresh_coverage_pct"]) > 0.02:
            return _fail(
                f"manifest_contradictory_nested_ratio:timeframe_validation.fresh_pct={tf_val['fresh_pct']!r}!=top_level({ratios['fresh_coverage_pct']:.2f}%)",
                actual_bar=latest_bar,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )

    # Semantic ratio bounds
    if ratios["fresh_coverage_pct"] > ratios["coverage_pct"] + RATIO_MATH_TOLERANCE_PCT:
        return _fail(f"manifest_inconsistent_coverage:fresh={ratios['fresh_coverage_pct']}>valid={ratios['coverage_pct']}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    if ratios["historical_coverage_pct"] > ratios["coverage_pct"] + RATIO_MATH_TOLERANCE_PCT:
        return _fail(f"manifest_inconsistent_coverage:historical={ratios['historical_coverage_pct']}>valid={ratios['coverage_pct']}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
    if ratios["structure_scan_rate_pct"] > ratios["coverage_pct"] + RATIO_MATH_TOLERANCE_PCT:
        return _fail(f"manifest_inconsistent_coverage:scan_rate={ratios['structure_scan_rate_pct']}>valid={ratios['coverage_pct']}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    # 6. Validate ALL required timeframes in timeframe_validation.by_timeframe
    lcb_map = entry.get("latest_closed_bar_utc")
    if lcb_map is not None and not isinstance(lcb_map, dict):
        return _fail("manifest_invalid_type:latest_closed_bar_utc", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

    status_severity: dict[str, int] = {
        "FRESH": 0,
        "NO_NEW_CANDLE": 1,
        "MARKET_CLOSED_EXPECTED": 1,
        "PARTIAL_COVERAGE": 2,
        "STALE": 3,
        "SOURCE_ERROR": 4,
    }

    per_tf_results: dict[str, Any] = {}
    for tf_name in required_tfs:
        t_obj = by_tf.get(tf_name)
        if not isinstance(t_obj, dict):
            return _fail(f"manifest_missing_required_timeframe:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

        t_exp_raw = t_obj.get("expected_closed_bar_utc")
        if not isinstance(t_exp_raw, str) or not t_exp_raw.strip():
            return _fail(f"manifest_tf_missing_expected_close:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        t_exp_dt = parse_utc_iso(t_exp_raw)
        if t_exp_dt is None:
            return _fail(f"manifest_tf_unparseable_expected_close:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        if t_exp_dt > now:
            return _fail(f"manifest_tf_future_expected_close:{tf_name}={t_exp_raw}", actual_bar=latest_bar, clock_anomaly=True, reported_status=reported_status, integrity_status=integrity_status)
        cal_exp_tf_dt = expected_latest_closed_bar_utc(m, tf_name, now_utc=now)
        exp_tf_at_gen = expected_latest_closed_bar_utc(m, tf_name, now_utc=gen_dt)
        if t_exp_dt != exp_tf_at_gen:
            return _fail(
                f"manifest_tf_expected_close_mismatch:{tf_name}:recorded={t_exp_raw}!=expected_at_gen={to_utc_iso(exp_tf_at_gen)}",
                actual_bar=latest_bar,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )
        if t_exp_dt > cal_exp_tf_dt:
            return _fail(
                f"manifest_tf_expected_close_exceeds_now:{tf_name}:recorded={t_exp_raw}>expected_now={to_utc_iso(cal_exp_tf_dt)}",
                actual_bar=latest_bar,
                clock_anomaly=True,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )

        t_stat_raw = t_obj.get("tf_freshness_status")
        if not isinstance(t_stat_raw, str) or t_stat_raw.strip().upper() not in VALID_FRESHNESS_STATES:
            return _fail(f"manifest_tf_invalid_status:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        t_reported_status = t_stat_raw.strip().upper()

        # Required TF integer counts
        tf_int_vals: dict[str, int] = {}
        for ck in ("valid_symbols", "history_sufficient_symbols", "fresh_symbols", "stale_symbols", "future_anomaly_symbols"):
            cv = t_obj.get(ck)
            if not _is_strict_int(cv) or cv < 0:
                return _fail(f"manifest_tf_invalid_count:{tf_name}.{ck}={cv!r}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
            tf_int_vals[ck] = cv

        tv = tf_int_vals["valid_symbols"]
        th = tf_int_vals["history_sufficient_symbols"]
        tf_fresh_n = tf_int_vals["fresh_symbols"]
        ts_stale = tf_int_vals["stale_symbols"]
        tf_fut = tf_int_vals["future_anomaly_symbols"]

        if tv > official_cnt or th > tv or tf_fresh_n > tv or ts_stale > tv:
            return _fail(f"manifest_tf_count_out_of_bounds:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
        if tf_fresh_n + ts_stale + tf_fut != tv:
            return _fail(
                f"manifest_tf_count_partition_invalid:{tf_name}:fresh({tf_fresh_n})+stale({ts_stale})+future({tf_fut})!=valid({tv})",
                actual_bar=latest_bar,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )

        # Required TF ratios + math consistency
        tf_ratio_vals: dict[str, float] = {}
        for rk, num_v in (
            ("coverage_pct", tv),
            ("historical_coverage_pct", th),
            ("fresh_coverage_pct", tf_fresh_n),
        ):
            rv = t_obj.get(rk)
            if not _is_valid_number(rv) or float(rv) < 0.0 or float(rv) > 100.0:
                return _fail(f"manifest_tf_invalid_ratio:{tf_name}.{rk}={rv!r}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
            rv_f = float(rv)
            exp_tf_r = 100.0 * num_v / official_cnt
            if abs(rv_f - exp_tf_r) > RATIO_MATH_TOLERANCE_PCT:
                return _fail(
                    f"manifest_tf_ratio_count_mismatch:{tf_name}.{rk}={rv_f:.2f}%!=expected({num_v}/{official_cnt}={exp_tf_r:.2f}%)",
                    actual_bar=latest_bar,
                    reported_status=reported_status,
                    integrity_status=integrity_status,
                )
            if tf_name == primary_tf and abs(rv_f - ratios[rk]) > 0.02:
                return _fail(
                    f"manifest_contradictory_primary_tf_ratio:{tf_name}.{rk}={rv_f:.2f}%!=top_level({ratios[rk]:.2f}%)",
                    actual_bar=latest_bar,
                    reported_status=reported_status,
                    integrity_status=integrity_status,
                )
            tf_ratio_vals[rk] = rv_f

        if "fresh_pct" in t_obj and t_obj["fresh_pct"] is not None:
            if not _is_valid_number(t_obj["fresh_pct"]) or abs(float(t_obj["fresh_pct"]) - tf_ratio_vals["fresh_coverage_pct"]) > 0.02:
                return _fail(f"manifest_tf_contradictory_fresh_pct:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

        if tf_name == trigger_tf:
            if scanned_cnt > min(th, tf_fresh_n):
                return _fail(
                    f"manifest_structure_scanned_exceeds_eligible:{tf_name}:scanned={scanned_cnt}>min(hist={th},fresh={tf_fresh_n})",
                    actual_bar=latest_bar,
                    reported_status=reported_status,
                    integrity_status=integrity_status,
                )
            if "structure_scan_rate_pct" in t_obj and t_obj["structure_scan_rate_pct"] is not None:
                if not _is_valid_number(t_obj["structure_scan_rate_pct"]) or abs(float(t_obj["structure_scan_rate_pct"]) - ratios["structure_scan_rate_pct"]) > 0.02:
                    return _fail(f"manifest_tf_contradictory_scan_rate:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

        # Latest closed bar timestamp for this TF
        t_act_raw = t_obj.get("latest_closed_bar_utc")
        t_act_dt: datetime | None = None
        if t_act_raw is not None:
            if not isinstance(t_act_raw, str) or not t_act_raw.strip():
                return _fail(f"manifest_tf_invalid_latest_close:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
            t_act_dt = parse_utc_iso(t_act_raw)
            if t_act_dt is None:
                return _fail(f"manifest_tf_unparseable_latest_close:{tf_name}={t_act_raw}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
            if t_act_dt > now:
                return _fail(
                    f"manifest_tf_future_latest_close:{tf_name}={t_act_raw}>now={to_utc_iso(now)}",
                    actual_bar=latest_bar,
                    clock_anomaly=True,
                    reported_status=reported_status,
                    integrity_status=integrity_status,
                )
            if t_act_dt > cal_exp_tf_dt:
                return _fail(
                    f"manifest_tf_unclosed_bar:{tf_name}={t_act_raw}>expected={to_utc_iso(cal_exp_tf_dt)}",
                    actual_bar=latest_bar,
                    reported_status=reported_status,
                    integrity_status=integrity_status,
                )
        elif tv > 0:
            return _fail(f"manifest_tf_missing_latest_close_with_valid_symbols:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

        # Cross-check latest_closed_bar_utc map on entry if present
        if isinstance(lcb_map, dict) and tf_name in lcb_map and lcb_map[tf_name] is not None:
            lcb_v = lcb_map[tf_name]
            if not isinstance(lcb_v, str) or parse_utc_iso(lcb_v) is None:
                return _fail(f"manifest_invalid_latest_closed_bar_utc:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)
            if t_act_dt is None or parse_utc_iso(lcb_v) != t_act_dt:
                return _fail(f"manifest_contradictory_tf_timestamp:{tf_name}", actual_bar=latest_bar, reported_status=reported_status, integrity_status=integrity_status)

        if tf_name == primary_tf and (t_act_dt is None or t_act_dt != actual_dt):
            return _fail(
                f"manifest_contradictory_primary_tf_timestamp:{primary_tf}={t_act_raw}!=primary={latest_bar}",
                actual_bar=latest_bar,
                reported_status=reported_status,
                integrity_status=integrity_status,
            )

        tf_min_cov = 90.0 if m == "crypto" else (85.0 if tf_name == "1d" else 20.0)
        tf_recomp = classify_market_freshness(
            m,
            to_utc_iso(t_act_dt) if t_act_dt else None,
            primary_timeframe=tf_name,
            now_utc=now,
            coverage_pct=tf_ratio_vals["coverage_pct"],
            fresh_coverage_pct=tf_ratio_vals["fresh_coverage_pct"],
            min_coverage_pct=tf_min_cov,
            source_error=(tf_fut > 0),
        )
        # Reconcile reported vs recomputed TF status: ALWAYS take the worse status (never hide degraded TF!)
        tf_recomp_status = tf_recomp["freshness_status"]
        tf_effective_status = max((tf_recomp_status, t_reported_status), key=lambda s: status_severity.get(s, 4))
        tf_reason = tf_recomp["reason"]
        if tf_effective_status != tf_recomp_status:
            tf_reason = f"Reported {tf_name.upper()} status {t_reported_status} overrides recomputed {tf_recomp_status}: {tf_reason}"

        per_tf_results[tf_name] = {
            "expected_latest_closed_bar_utc": to_utc_iso(cal_exp_tf_dt),
            "expected_closed_bar_at_gen_utc": to_utc_iso(exp_tf_at_gen),
            "actual_latest_closed_bar_utc": to_utc_iso(t_act_dt) if t_act_dt else None,
            "reported_status": t_reported_status,
            "recomputed_status": tf_recomp_status,
            "freshness_status": tf_effective_status,
            "status_contradiction": (t_reported_status != tf_recomp_status),
            "coverage_pct": tf_ratio_vals["coverage_pct"],
            "historical_coverage_pct": tf_ratio_vals["historical_coverage_pct"],
            "fresh_coverage_pct": tf_ratio_vals["fresh_coverage_pct"],
            "future_anomaly_symbols": tf_fut,
            "reason": tf_reason,
        }
        if tf_fut > 0:
            return _fail(
                f"manifest_tf_future_anomaly:{tf_name}:future_anomaly_symbols={tf_fut}",
                actual_bar=latest_bar,
                reported_status=reported_status,
                integrity_status=integrity_status,
                per_timeframe=per_tf_results,
            )

    # 7. Final market-level freshness recomputation
    min_cov = 90.0 if m == "crypto" else 85.0
    recomputed = classify_market_freshness(
        m,
        latest_bar,
        primary_timeframe=primary_tf,
        now_utc=now,
        coverage_pct=ratios["coverage_pct"],
        fresh_coverage_pct=ratios["fresh_coverage_pct"],
        min_coverage_pct=min_cov,
        source_error=(reported_status == "SOURCE_ERROR" or integrity_status == "FAIL"),
    )
    effective_status = recomputed["freshness_status"]
    effective_reason = recomputed["reason"]

    # Primary TF effective status (including reported TF degradation) MUST NEVER be hidden at market level
    prim_eff = per_tf_results[primary_tf]["freshness_status"]
    if status_severity.get(prim_eff, 4) > status_severity.get(effective_status, 0):
        effective_status = prim_eff
        effective_reason = f"{m.upper()} primary {primary_tf.upper()} degraded ({prim_eff}): {per_tf_results[primary_tf]['reason']}"

    # Any required TF explicitly reporting or recomputing SOURCE_ERROR MUST NOT be hidden by a healthy peer TF
    # (Preserves TW/US 1D FRESH + 1H STALE independence while blocking 1H SOURCE_ERROR from masquerading as FRESH!)
    source_err_tfs = [
        (tfn, per_tf_results[tfn]["reason"])
        for tfn in required_tfs
        if per_tf_results[tfn]["freshness_status"] == "SOURCE_ERROR"
    ]
    if source_err_tfs:
        err_tf, err_rsn = source_err_tfs[0]
        effective_status = "SOURCE_ERROR"
        effective_reason = f"{m.upper()} {err_tf.upper()} SOURCE_ERROR: {err_rsn}"

    # Crypto requires ALL 3 timeframes (1D, 4H, 30M) healthy! (4H fresh + 30M stale/partial/error MUST fail crypto gate)
    if m == "crypto":
        degraded_tfs = [
            (tfn, per_tf_results[tfn]["freshness_status"], per_tf_results[tfn]["reason"])
            for tfn in required_tfs
            if per_tf_results[tfn]["freshness_status"] not in ("FRESH", "NO_NEW_CANDLE")
        ]
        if degraded_tfs:
            worst_tf, worst_st, worst_rsn = max(degraded_tfs, key=lambda x: status_severity.get(x[1], 0))
            if status_severity.get(worst_st, 0) > status_severity.get(effective_status, 0):
                effective_status = worst_st
            effective_reason = f"Crypto {worst_tf.upper()} gate failed ({worst_st}): {worst_rsn}"

    if status_severity.get(reported_status, 0) > status_severity.get(effective_status, 0):
        effective_status = reported_status
        effective_reason = f"Reported market status {reported_status} overrides recomputed status: {effective_reason}"

    valid = (
        integrity_status == "PASS"
        and effective_status in ("FRESH", "MARKET_CLOSED_EXPECTED", "NO_NEW_CANDLE")
    )
    return {
        "manifest_valid": valid,
        "freshness_status": effective_status,
        "reported_freshness_status": reported_status,
        "integrity_status": integrity_status,
        "clock_anomaly": False,
        "reason": effective_reason,
        "session_phase": recomputed["session_phase"],
        "intraday_bar_pending": recomputed["intraday_bar_pending"],
        "expected_latest_closed_bar_utc": recomputed["expected_latest_closed_bar_utc"],
        "actual_latest_closed_bar_utc": recomputed["actual_latest_closed_bar_utc"],
        "data_lag_hours": recomputed["data_lag_hours"],
        "behind_expected_hours": recomputed["behind_expected_hours"],
        "coverage_pct": ratios["coverage_pct"],
        "historical_coverage_pct": ratios["historical_coverage_pct"],
        "fresh_coverage_pct": ratios["fresh_coverage_pct"],
        "structure_scan_rate_pct": ratios["structure_scan_rate_pct"],
        "counts": {
            "official_universe_count": official_cnt,
            "valid_market_data_count": valid_cnt,
            "history_sufficient_count": hist_cnt,
            "latest_bar_fresh_count": fresh_cnt,
            "structure_scanned_count": scanned_cnt,
        },
        "per_timeframe": per_tf_results,
    }


def validate_manifest_fail_closed(
    manifest_path: Any,
    market: str,
    now_utc: datetime | None = None,
    *,
    actual_symbol_set: set[str] | None = None,
) -> dict[str, Any]:
    """Fail-closed manifest file reader & unified validator."""
    import json
    from pathlib import Path

    m = market.lower()
    now = (now_utc or datetime.now(TZ_UTC)).astimezone(TZ_UTC)
    primary_tf = "4h" if m == "crypto" else "1d"
    expected_iso = to_utc_iso(expected_latest_closed_bar_utc(m, primary_tf, now_utc=now))
    p = Path(manifest_path)

    def _fail(reason: str) -> dict[str, Any]:
        return {
            "manifest_valid": False,
            "freshness_status": "SOURCE_ERROR",
            "reported_freshness_status": None,
            "integrity_status": "FAIL",
            "clock_anomaly": False,
            "reason": reason,
            "expected_latest_closed_bar_utc": expected_iso,
            "actual_latest_closed_bar_utc": None,
            "per_timeframe": {},
        }

    if not p.exists():
        return _fail(f"manifest_missing:{p.name}")
    try:
        obj = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(obj, dict) or not isinstance(obj.get("markets"), dict):
            raise ValueError("missing markets object")
    except Exception as exc:
        return _fail(f"manifest_parse_error:{exc}")

    entry = obj["markets"].get(m)
    if not isinstance(entry, dict):
        return _fail(f"manifest_market_missing:{m}")

    return validate_manifest_entry_fail_closed(
        entry,
        m,
        now_utc=now,
        root_manifest=obj,
        actual_symbol_set=actual_symbol_set,
    )

