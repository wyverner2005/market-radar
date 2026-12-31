"""Market Radar P1 — Pure Programmatic Market Structure Engine (CHoCH / BOS).

Bit-for-bit Python port of RS Scanner's deployed `market_structure.js`
(`luxalgo-smc-v1.0`, default `swingLength=50`, `internalLength=5`).

Design guarantees:
1. Closed-candle close-price break only (no wick fakeout, no intrabar repaint).
2. Strict anti-lookahead: tracks `pivotTime`, `confirmedTime`, `breakTime`, and `breakCloseTime`.
3. Safe insufficient-data handling: returns `status="INSUFFICIENT_DATA"` when `closedCandles <= swingLength + 1`.
4. O(N) sliding-window monotonic deque identical to `market_structure.js`.
5. Zero LLM tokens, deterministic, and cross-verified 1-to-1 against Node `market_structure.js`.
"""

from __future__ import annotations

import math
from collections import deque
from typing import Any

ALGORITHM_VERSION = "luxalgo-smc-v1.0"
BULLISH = 1
BEARISH = -1
NEUTRAL = 0
BEARISH_LEG = 0
BULLISH_LEG = 1

DEFAULT_SWING_LENGTH = 50
DEFAULT_INTERNAL_LENGTH = 5

TF_MS_MAP: dict[str, int] = {
    "1m": 60 * 1000,
    "3m": 3 * 60 * 1000,
    "5m": 5 * 60 * 1000,
    "15m": 15 * 60 * 1000,
    "30m": 30 * 60 * 1000,
    "1h": 60 * 60 * 1000,
    "2h": 2 * 60 * 60 * 1000,
    "4h": 4 * 60 * 60 * 1000,
    "6h": 6 * 60 * 60 * 1000,
    "12h": 12 * 60 * 60 * 1000,
    "1d": 24 * 60 * 60 * 1000,
    "1w": 7 * 24 * 60 * 60 * 1000,
}


def _clamp_int(val: Any, min_v: int, max_v: int, fallback: int) -> int:
    if val is None or isinstance(val, bool):
        return fallback
    try:
        f = float(val)
        if not math.isfinite(f):
            return fallback
        n = int(math.floor(f + 0.5)) if f >= 0 else int(math.ceil(f - 0.5))
    except (TypeError, ValueError):
        return fallback
    return max(min_v, min(max_v, n))


def _is_finite_num(v: Any) -> bool:
    if v is None or isinstance(v, bool):
        return False
    try:
        return math.isfinite(float(v))
    except (TypeError, ValueError):
        return False


def infer_candle_close_time(candle: dict[str, Any] | None, tf: str = "", market_code: str = "") -> int:
    """Estimate candle closeTime in ms when explicit `closeTime` is absent (exact JS parity)."""
    if not candle:
        return 0
    ct = candle.get("closeTime")
    if ct is None:
        ct = candle.get("close_time_ms")
    if _is_finite_num(ct) and float(ct) > 0:
        return int(float(ct))
    t = int(float(candle.get("time", candle.get("open_time_ms", 0)) or 0))
    norm_tf = str(tf or "").lower()
    mkt = str(market_code or "").upper()
    if norm_tf == "1d":
        if mkt == "TW":
            return t + round(4.5 * 3600 * 1000)
        if mkt == "US":
            return t + round(6.5 * 3600 * 1000)
        return t + TF_MS_MAP["1d"]
    return t + TF_MS_MAP.get(norm_tf, TF_MS_MAP["4h"])


def normalize_market_radar_bars(
    raw_bars: list[Any],
    *,
    tf: str,
    market_code: str,
) -> list[dict[str, Any]]:
    """Convert Market Radar SQLite dicts or shard compact arrays `[t, o, h, l, c, v]` into JS-compatible candle dicts."""
    out: list[dict[str, Any]] = []
    norm_tf = tf.lower()
    mkt = market_code.upper()
    step_ms = TF_MS_MAP.get(norm_tf, TF_MS_MAP["1h"])
    for b in raw_bars:
        if isinstance(b, dict):
            if "time" in b:
                t_ms = int(float(b["time"]))
                if t_ms < 10_000_000_000:
                    t_ms *= 1000
            elif "open_time_ms" in b:
                t_ms = int(b["open_time_ms"])
            elif "t" in b:
                t_val = int(b["t"])
                t_ms = t_val * 1000 if t_val < 10_000_000_000 else t_val
            else:
                continue
            close_t = b.get("closeTime")
            if close_t is None:
                close_t = b.get("close_time_ms")
            if close_t is not None and _is_finite_num(close_t):
                # Binance stores open + step - 1ms; keep exact ms for JS parity
                ct_ms = int(float(close_t))
            else:
                ct_ms = t_ms + step_ms
            o = float(b.get("open", b.get("o", 0)))
            h = float(b.get("high", b.get("h", 0)))
            l = float(b.get("low", b.get("l", 0)))
            c = float(b.get("close", b.get("c", 0)))
            v = float(b.get("volume", b.get("v", 0)))
            out.append({"time": t_ms, "closeTime": ct_ms, "open": o, "high": h, "low": l, "close": c, "volume": v})
        elif isinstance(b, (list, tuple)) and len(b) >= 5:
            t_raw = b[0]
            if isinstance(t_raw, str):
                # Daily YYYY-MM-DD string not used for intraday trigger, skip if non-numeric
                continue
            t_int = int(t_raw)
            t_ms = t_int * 1000 if t_int < 10_000_000_000 else t_int
            # For TW final 1H bar starting 13:00 TST (05:00 UTC), session closes at 13:30 TST (30m)
            # For US final 1H bar starting 15:30 ET, session closes at 16:00 ET (30m)
            ct_ms = infer_candle_close_time({"time": t_ms}, tf=norm_tf, market_code=mkt)
            v = float(b[5]) if len(b) >= 6 else 0.0
            out.append({
                "time": t_ms,
                "closeTime": ct_ms,
                "open": float(b[1]),
                "high": float(b[2]),
                "low": float(b[3]),
                "close": float(b[4]),
                "volume": v,
            })
    # Ensure strictly ascending time order and deduplicate identical open timestamps
    if len(out) > 1:
        by_t: dict[int, dict[str, Any]] = {}
        for item in out:
            by_t[item["time"]] = item
        out = [by_t[k] for k in sorted(by_t.keys())]
    return out


def select_closed_candles(
    candles: list[dict[str, Any]],
    *,
    only_closed_bars: bool = True,
    as_of_time: int | float | None = None,
    now_ms: int | float | None = None,
    tf: str = "",
    market_code: str = "",
) -> list[dict[str, Any]]:
    """Filter candles to strictly closed bars <= effective cutoff (exact JS parity)."""
    if not isinstance(candles, list) or not candles:
        return []
    has_as_of = _is_finite_num(as_of_time)
    if has_as_of:
        cutoff_ms = float(as_of_time)  # type: ignore[arg-type]
    elif _is_finite_num(now_ms):
        cutoff_ms = float(now_ms)  # type: ignore[arg-type]
    else:
        import time as _t
        cutoff_ms = _t.time() * 1000.0

    out: list[dict[str, Any]] = []
    for i, c in enumerate(candles):
        if not isinstance(c, dict):
            continue
        if not (_is_finite_num(c.get("high")) and _is_finite_num(c.get("low")) and _is_finite_num(c.get("close"))):
            continue
        close_time = infer_candle_close_time(c, tf, market_code)
        if (only_closed_bars or has_as_of) and close_time > cutoff_ms:
            continue
        out.append({
            "origIndex": i,
            "time": int(float(c.get("time", 0) or 0)),
            "closeTime": close_time,
            "open": float(c.get("open", c["close"])),
            "high": float(c["high"]),
            "low": float(c["low"]),
            "close": float(c["close"]),
        })
    return out


def _run_structure_pass(
    bars: list[dict[str, Any]],
    size: int,
    tier: str,
    *,
    track_active_levels: bool = False,
    swing_high_at_bar: list[float | None] | None = None,
    swing_low_at_bar: list[float | None] | None = None,
) -> dict[str, Any]:
    """Core LuxAlgo SMC `leg(size)` + close-crossover CHoCH / BOS pass (exact JS parity)."""
    n = len(bars)
    if n <= size + 1:
        return {
            "status": "INSUFFICIENT_DATA",
            "events": [],
            "trend": NEUTRAL,
            "activeHigh": None,
            "activeLow": None,
            "activeHighAtBar": [None] * n if track_active_levels else None,
            "activeLowAtBar": [None] * n if track_active_levels else None,
        }

    active_high_at_bar: list[float | None] | None = [None] * n if track_active_levels else None
    active_low_at_bar: list[float | None] | None = [None] * n if track_active_levels else None

    max_deque: deque[int] = deque()
    min_deque: deque[int] = deque()

    # Seed deques with indices [1 .. size - 1]
    for j in range(1, size):
        h = bars[j]["high"]
        while max_deque and bars[max_deque[-1]]["high"] <= h:
            max_deque.pop()
        max_deque.append(j)

        l = bars[j]["low"]
        while min_deque and bars[min_deque[-1]]["low"] >= l:
            min_deque.pop()
        min_deque.append(j)

    leg = BEARISH_LEG
    trend = NEUTRAL
    pivot_high: dict[str, Any] = {
        "level": None, "index": -1, "origIndex": -1, "time": None,
        "confirmedIndex": -1, "confirmedOrigIndex": -1, "confirmedTime": None, "crossed": False,
    }
    pivot_low: dict[str, Any] = {
        "level": None, "index": -1, "origIndex": -1, "time": None,
        "confirmedIndex": -1, "confirmedOrigIndex": -1, "confirmedTime": None, "crossed": False,
    }
    events: list[dict[str, Any]] = []

    for i in range(size, n):
        window_start = i - size + 1
        while max_deque and max_deque[0] < window_start:
            max_deque.popleft()
        while min_deque and min_deque[0] < window_start:
            min_deque.popleft()

        hi = bars[i]["high"]
        while max_deque and bars[max_deque[-1]]["high"] <= hi:
            max_deque.pop()
        max_deque.append(i)

        lo = bars[i]["low"]
        while min_deque and bars[min_deque[-1]]["low"] >= lo:
            min_deque.pop()
        min_deque.append(i)

        max_h = bars[max_deque[0]]["high"]
        min_l = bars[min_deque[0]]["low"]
        ref_idx = i - size
        ref_bar = bars[ref_idx]

        new_leg_high = ref_bar["high"] > max_h
        new_leg_low = ref_bar["low"] < min_l
        prev_leg = leg
        if new_leg_high:
            leg = BEARISH_LEG
        elif new_leg_low:
            leg = BULLISH_LEG

        change = leg - prev_leg
        if change == 1:
            pivot_low = {
                "level": ref_bar["low"],
                "index": ref_idx,
                "origIndex": ref_bar["origIndex"],
                "time": ref_bar["time"],
                "confirmedIndex": i,
                "confirmedOrigIndex": bars[i]["origIndex"],
                "confirmedTime": bars[i]["closeTime"],
                "crossed": False,
            }
        elif change == -1:
            pivot_high = {
                "level": ref_bar["high"],
                "index": ref_idx,
                "origIndex": ref_bar["origIndex"],
                "time": ref_bar["time"],
                "confirmedIndex": i,
                "confirmedOrigIndex": bars[i]["origIndex"],
                "confirmedTime": bars[i]["closeTime"],
                "crossed": False,
            }

        if track_active_levels and active_high_at_bar is not None and active_low_at_bar is not None:
            active_high_at_bar[i] = pivot_high["level"]
            active_low_at_bar[i] = pivot_low["level"]

        prev_close = bars[i - 1]["close"]
        curr_close = bars[i]["close"]

        # Bullish close crossover
        if (
            pivot_high["level"] is not None
            and not pivot_high["crossed"]
            and prev_close <= pivot_high["level"]
            and curr_close > pivot_high["level"]
        ):
            dup_with_swing = (
                swing_high_at_bar is not None
                and swing_high_at_bar[i] is not None
                and swing_high_at_bar[i] == pivot_high["level"]
            )
            if not dup_with_swing:
                ev_type = "CHoCH" if trend == BEARISH else "BOS"
                pivot_high["crossed"] = True
                trend = BULLISH
                events.append({
                    "id": f"{tier}:BULLISH:{ev_type}:{pivot_high['time']}:{bars[i]['time']}",
                    "tier": tier,
                    "type": ev_type,
                    "direction": "BULLISH",
                    "level": pivot_high["level"],
                    "pivotIndex": pivot_high["origIndex"],
                    "pivotTime": pivot_high["time"],
                    "confirmedIndex": pivot_high["confirmedOrigIndex"],
                    "confirmedTime": pivot_high["confirmedTime"],
                    "breakIndex": bars[i]["origIndex"],
                    "breakTime": bars[i]["time"],
                    "breakCloseTime": bars[i]["closeTime"],
                    "breakClose": curr_close,
                    "isClosedBreak": True,
                    "length": size,
                })

        # Bearish close crossunder
        if (
            pivot_low["level"] is not None
            and not pivot_low["crossed"]
            and prev_close >= pivot_low["level"]
            and curr_close < pivot_low["level"]
        ):
            dup_with_swing = (
                swing_low_at_bar is not None
                and swing_low_at_bar[i] is not None
                and swing_low_at_bar[i] == pivot_low["level"]
            )
            if not dup_with_swing:
                ev_type = "CHoCH" if trend == BULLISH else "BOS"
                pivot_low["crossed"] = True
                trend = BEARISH
                events.append({
                    "id": f"{tier}:BEARISH:{ev_type}:{pivot_low['time']}:{bars[i]['time']}",
                    "tier": tier,
                    "type": ev_type,
                    "direction": "BEARISH",
                    "level": pivot_low["level"],
                    "pivotIndex": pivot_low["origIndex"],
                    "pivotTime": pivot_low["time"],
                    "confirmedIndex": pivot_low["confirmedOrigIndex"],
                    "confirmedTime": pivot_low["confirmedTime"],
                    "breakIndex": bars[i]["origIndex"],
                    "breakTime": bars[i]["time"],
                    "breakCloseTime": bars[i]["closeTime"],
                    "breakClose": curr_close,
                    "isClosedBreak": True,
                    "length": size,
                })

    return {
        "status": "OK",
        "events": events,
        "trend": trend,
        "activeHigh": {
            "level": pivot_high["level"],
            "pivotIndex": pivot_high["origIndex"],
            "pivotTime": pivot_high["time"],
            "confirmedIndex": pivot_high["confirmedOrigIndex"],
            "confirmedTime": pivot_high["confirmedTime"],
            "crossed": pivot_high["crossed"],
        } if pivot_high["level"] is not None else None,
        "activeLow": {
            "level": pivot_low["level"],
            "pivotIndex": pivot_low["origIndex"],
            "pivotTime": pivot_low["time"],
            "confirmedIndex": pivot_low["confirmedOrigIndex"],
            "confirmedTime": pivot_low["confirmedTime"],
            "crossed": pivot_low["crossed"],
        } if pivot_low["level"] is not None else None,
        "activeHighAtBar": active_high_at_bar,
        "activeLowAtBar": active_low_at_bar,
    }


def compute_market_structure(
    candles: list[dict[str, Any]],
    *,
    swing_length: int = DEFAULT_SWING_LENGTH,
    internal_length: int = DEFAULT_INTERNAL_LENGTH,
    include_internal: bool = True,
    only_closed_bars: bool = True,
    as_of_time: int | float | None = None,
    now_ms: int | float | None = None,
    tf: str = "",
    market_code: str = "",
) -> dict[str, Any]:
    """Compute LuxAlgo-aligned Swing & (optional) Internal market structure (exact JS parity)."""
    s_len = _clamp_int(swing_length, 5, 200, DEFAULT_SWING_LENGTH)
    i_len = _clamp_int(internal_length, 2, 50, DEFAULT_INTERNAL_LENGTH)
    bars = select_closed_candles(
        candles,
        only_closed_bars=only_closed_bars,
        as_of_time=as_of_time,
        now_ms=now_ms,
        tf=tf,
        market_code=market_code,
    )

    swing_pass = _run_structure_pass(bars, s_len, "SWING", track_active_levels=include_internal)
    if include_internal:
        internal_pass = _run_structure_pass(
            bars,
            i_len,
            "INTERNAL",
            swing_high_at_bar=swing_pass["activeHighAtBar"],
            swing_low_at_bar=swing_pass["activeLowAtBar"],
        )
    else:
        internal_pass = {"status": "SKIPPED", "events": [], "trend": NEUTRAL, "activeHigh": None, "activeLow": None}

    last_closed = bars[-1] if bars else None
    swing_events = swing_pass["events"]
    internal_events = internal_pass["events"]

    return {
        "algorithmVersion": ALGORITHM_VERSION,
        "status": swing_pass["status"],
        "swingLength": s_len,
        "internalLength": i_len,
        "totalCandles": len(candles) if isinstance(candles, list) else 0,
        "closedCandles": len(bars),
        "asOfTime": int(as_of_time) if _is_finite_num(as_of_time) else None,
        "lastClosedTime": last_closed["closeTime"] if last_closed else None,
        "swingTrend": swing_pass["trend"],
        "internalTrend": internal_pass["trend"],
        "swingEvents": swing_events,
        "internalEvents": internal_events,
        "latestSwingEvent": swing_events[-1] if swing_events else None,
        "latestInternalEvent": internal_events[-1] if internal_events else None,
        "activeSwingHigh": swing_pass["activeHigh"],
        "activeSwingLow": swing_pass["activeLow"],
    }
