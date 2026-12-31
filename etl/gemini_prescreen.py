"""Market Radar P2 V2.1 — Event-Driven Gemini Pattern Study (`02_Gemini_Scan`).

V2.1 Hardened Guarantees:
1. Event-Driven Only: Consumes ONLY unstudied qualifying CHoCH/BOS structural events emitted
   by P1 (`etl/structure_scanner.py`). Zero new events => `llm_calls = 0`, zero empty candidate files.
2. Fail-Closed Freshness Gate: Missing, corrupt, or incomplete `manifest.json` ALWAYS fails
   closed (`SOURCE_ERROR`) — NEVER defaults to `FRESH`.
3. Runtime Contract Fidelity + SHA-256 Audit: Reads active `scoring_rules_v2_1.json` and
   `scan_trigger_rules_v1_20261227.json` at runtime and records version + SHA-256 in every output.
4. Dual-TF Freshness & Sufficiency Verification: Checks both HTF/LTF candle counts AND latest
   closed bar alignment against the triggering event's `closed_bar_time`. Missing or lagged
   dual-TF data is marked `RETRY_PENDING` (`INSUFFICIENT_DATA_PENDING`) — NEVER fabricates a
   completed pattern comparison.
5. Two-Phase Safe Delivery & Overflow Retention:
   - Candidates exceeding `max_candidates` remain `PENDING_STUDY` (NEVER marked `STUDIED_HANDOFF`).
   - Selected candidates are ONLY marked `STUDIED_HANDOFF` AFTER Drive upload, `latest_manifest.json`
     update, AND post-upload verification succeed!
   - Upload / manifest / verification failures mark attempted candidates `RETRY_PENDING` with error
     details so ZERO events are ever lost.
6. Complete Shard URLs: `chart_reference` uses full `/data/charts/{market}/s{sh}.json` paths and
   full public URLs.
7. Strict Governance Gate: Always emits `schema_version: "1.0.0"` with `review_status: "PENDING_GPT_REVIEW"`
   and all 7 `trigger_evidence` fields. NEVER writes to `04_AI_Selection`.
"""

from __future__ import annotations

import argparse
import json
import hashlib
import math
import os
import fcntl
import subprocess
import tempfile
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Callable

from .config import SITE_DATA_DIR
from .contracts import load_active_contracts
from .crypto_db import CRYPTO_DB_PATH, get_crypto_conn, load_klines_bulk
from .db import DB_PATH, get_conn, load_1h_cache_meta
from .market_calendar import (
    to_utc_iso,
    candle_close_time_ms,
    daily_close_utc_iso,
    expected_latest_closed_bar_utc,
    sanitize_intraday_bars,
    validate_manifest_fail_closed,
)
from .structure_scanner import (
    _parse_ts_to_ms,
    _read_market_manifest_fail_closed,
    hydrate_sqlite_from_durable_state,
    export_durable_state,
    mark_structure_events_studied,
)

SCHEMA_VERSION = "1.0.0"

HUB_FOLDERS = {
    "00_Config": "1fA0FM68754NV8VeEVYRrmzOQVmTxz_Ff",
    "01_TV_Alerts": "1-Y4uiNtzbEtgcvWIeSl1P6fkdCH1dluv",
    "02_Gemini_Scan": "1A4njMhNEdhCIqJSLOeaXwyXRj5eJH4bW",
    "03_GPT_Review": "1UO1AnTnaPKbBeFk0QgOq2uLKIzeyv0rP",
    "04_AI_Selection": "1yiIauW_cw736MsugIETpSh9AjjSBLac0",
    "05_Feedback": "16u4bbM4xfbfDubIkZqGE7CmBH-DxIr-E",
    "06_Logs": "1_3Uzfq49RxbQratKgayUTJFMtu9B6SZU",
}

FORBIDDEN_SECRET_KEYS = {
    "sessionid", "cookie", "api_secret", "private_key",
    "password", "position_size", "account_balance", "pnl",
}

MARKET_RADAR_BASE = "https://wyverner2005.github.io/market-radar"
RS_SCANNER_BASE = "https://wyverner2005.github.io/knowledge-planet/trading-in-the-zone/rs_30m_4h_1d.html"

STATE_TO_CONTRACT_LABEL: dict[str, str] = {
    "持續領先": "主流強勢",
    "主流強勢": "主流強勢",
    "新興強勢": "新興轉強",
    "族群萌芽": "新興轉強",
    "動能加速": "新興轉強",
    "新興轉強": "新興轉強",
    "強勢整理": "強勢整理",
    "普通": "普通",
    "強勢轉弱": "轉弱",
    "轉弱": "轉弱",
}


def _sma(vals: list[float], period: int) -> float | None:
    if len(vals) < period:
        return None
    return sum(vals[-period:]) / period


def _assert_no_secrets(obj: Any, path: str = "") -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            kl = str(k).lower()
            if kl in FORBIDDEN_SECRET_KEYS:
                raise ValueError(f"Security guardrail blocked forbidden key '{path}.{k}'")
            _assert_no_secrets(v, f"{path}.{k}")
    elif isinstance(obj, list):
        for i, it in enumerate(obj):
            _assert_no_secrets(it, f"{path}[{i}]")


def _extract_ohlcv(bars: list[Any]) -> tuple[list[float], list[float], list[float], list[float], list[float]]:
    opens, highs, lows, closes, vols = [], [], [], [], []
    for b in bars:
        if isinstance(b, dict):
            opens.append(float(b.get("open", b.get("o", 0))))
            highs.append(float(b.get("high", b.get("h", 0))))
            lows.append(float(b.get("low", b.get("l", 0))))
            closes.append(float(b.get("close", b.get("c", 0))))
            vols.append(float(b.get("volume", b.get("v", 0))))
        elif isinstance(b, (list, tuple)) and len(b) >= 6:
            opens.append(float(b[1]))
            highs.append(float(b[2]))
            lows.append(float(b[3]))
            closes.append(float(b[4]))
            vols.append(float(b[5]))
    return opens, highs, lows, closes, vols


def _extract_last_bar_close_ms(bars: list[Any], default_step_ms: int) -> int | None:
    if not bars:
        return None
    last = bars[-1]
    if isinstance(last, dict):
        ct = last.get("closeTime") or last.get("close_time_ms")
        if ct is not None:
            return _parse_ts_to_ms(ct)
        ot = last.get("time") or last.get("open_time_ms") or last.get("t")
        ot_ms = _parse_ts_to_ms(ot)
        return (ot_ms + default_step_ms) if ot_ms is not None else None
    if isinstance(last, (list, tuple)) and len(last) >= 5:
        t0 = last[0]
        if isinstance(t0, str) and len(t0) == 10 and t0[4] == "-":
            # YYYY-MM-DD daily bar -> end of day UTC upper bound
            dt = datetime.fromisoformat(t0 + "T23:59:59+00:00")
            return int(dt.timestamp() * 1000)
        ot_ms = _parse_ts_to_ms(t0)
        return (ot_ms + default_step_ms) if ot_ms is not None else None
    return None


def _compute_chop_index(highs: list[float], lows: list[float], closes: list[float], lookback: int = 12) -> float:
    if len(closes) < lookback + 1:
        return 5.0
    sub_h = highs[-lookback:]
    sub_l = lows[-lookback:]
    net_move = abs(closes[-1] - closes[-lookback])
    bar_ranges = sum(max(1e-9, h - l) for h, l in zip(sub_h, sub_l))
    if net_move <= 1e-9:
        return 12.0
    return round(min(20.0, bar_ranges / net_move), 2)


def _closed_evidence(bars, market, tf, now):
    """Normalize verified exchange closes; reject unknown/invalid/duplicate timestamps."""
    result, stamps = [], []
    now_ms = int(now.timestamp()*1000)
    step = {"4h":14400000, "30m":1800000, "1d":86400000, "1h":3600000}[tf]
    for b in bars or []:
        if isinstance(b, dict):
            raw = b.get("time", b.get("open_time_ms", b.get("t")))
            explicit = b.get("closeTime", b.get("close_time_ms"))
        elif isinstance(b, (list, tuple)) and len(b) >= 6:
            raw, explicit = b[0], None
        else:
            raise ValueError("INVALID_BAR")
        ot = _parse_ts_to_ms(raw)
        if ot is None or ot <= 0:
            raise ValueError("MISSING_BAR_TIME")
        if tf == "1d" and market != "crypto":
            day = str(raw) if isinstance(raw, str) and len(raw) == 10 else datetime.fromtimestamp(ot/1000, timezone.utc).date().isoformat()
            close = _parse_ts_to_ms(daily_close_utc_iso(market, day))
        else:
            close = candle_close_time_ms(market, tf, ot)
        if not close:
            raise ValueError("INVALID_CLOSE")
        if market == "crypto" and ot % step:
            raise ValueError("UNALIGNED_CRYPTO_BAR")
        if explicit is not None:
            ct = _parse_ts_to_ms(explicit)
            if ct is None or abs(ct-close)>1:
                raise ValueError("CLOSE_TIME_MISMATCH")
        o,h,l,c,v = (x[0] for x in _extract_ohlcv([b]))
        if not all(math.isfinite(x) for x in (o,h,l,c,v)) or min(o,h,l,c)<=0 or v<0 or h<max(o,l,c) or l>min(o,h,c):
            raise ValueError("INVALID_OHLCV")
        if close > now_ms:
            continue
        if market != "crypto" and tf == "1h":
            verified, _ = sanitize_intraday_bars(market, tf, [{"open_time_ms":ot,"open":o,"high":h,"low":l,"close":c,"volume":v}], now_utc=now, grace_seconds=0)
            if not verified or v == 0:
                continue
        if stamps and close <= stamps[-1]:
            raise ValueError("BAR_ORDER_OR_DUPLICATE")
        if market == "crypto" and stamps and close-stamps[-1] != step:
            raise ValueError("CRYPTO_BAR_GAP")
        result.append(b); stamps.append(close)
    expected = int(expected_latest_closed_bar_utc(market, tf, now).timestamp()*1000)
    if not stamps or stamps[-1] != expected:
        raise ValueError(f"STALE_{tf}:actual={stamps[-1] if stamps else None},expected={expected}")
    return result, stamps[-1]


def _pending_evidence(reason):
    return {"insufficient_data": True, "comparison_mode": "INSUFFICIENT_DATA_PENDING",
            "provisional_grade": "PENDING_DATA", "conditions_passed": 0, "conditions_total": 7,
            "condition_checks": {}, "failure_patterns": [], "volume_archetype": "UNKNOWN",
            "pattern_type": "STRUCTURE_BREAK_PENDING_DATA", "reason": reason, "metrics": {}}


def evaluate_scoring_contract_v21(
    *,
    htf_bars: list[Any],
    ltf_bars: list[Any],
    bg_1d_bars: list[Any] | None,
    broken_level: float,
    is_crypto: bool,
    event_break_close_ms: int | None = None,
    image_verified: bool = False,
    market: str | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Evaluate a P1 CHoCH/BOS event strictly against `scoring_rules_v2_1.json`.

    Checks BOTH dual-TF bar counts AND timestamp alignment against `event_break_close_ms`.
    Missing or stale dual-TF bars return `insufficient_data=True` (`INSUFFICIENT_DATA_PENDING`)
    so the caller marks `RETRY_PENDING` and NEVER fabricates a completed comparison.
    """
    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    market = market or ("crypto" if is_crypto else "")
    try:
        if market not in ("crypto", "tw", "us") or not event_break_close_ms or not math.isfinite(broken_level) or broken_level <= 0:
            raise ValueError("MISSING_EVENT_IDENTITY_OR_TIME")
        htf_bars, htf_last_ms = _closed_evidence(htf_bars, market, "4h" if is_crypto else "1d", now)
        ltf_bars, ltf_last_ms = _closed_evidence(ltf_bars, market, "30m" if is_crypto else "1h", now)
        if event_break_close_ms > int(now.timestamp()*1000) or ltf_last_ms < event_break_close_ms or (is_crypto and htf_last_ms < event_break_close_ms):
            raise ValueError("EVENT_AFTER_EVIDENCE")
        if is_crypto:
            bg_1d_bars, bg_ms = _closed_evidence(bg_1d_bars, market, "1d", now)
            if len(bg_1d_bars) < 60:
                raise ValueError("INSUFFICIENT_1D_BACKGROUND")
        elif htf_last_ms == ltf_last_ms:
            dc = _extract_ohlcv(htf_bars)[3][-1]
            ic = _extract_ohlcv(ltf_bars)[3][-1]
            if abs(dc-ic)/dc > 0.005:
                raise ValueError("DAILY_INTRADAY_CLOSE_MISMATCH")
    except (ValueError, TypeError, KeyError, IndexError, OverflowError) as exc:
        return _pending_evidence(str(exc))

    ho, hh, hl, hc, hv = _extract_ohlcv(htf_bars)
    lo, lh, ll, lc, lv = _extract_ohlcv(ltf_bars)

    if len(hc) < 65 or len(lc) < 62:
        return {
            "insufficient_data": True,
            "comparison_mode": "INSUFFICIENT_DATA_PENDING",
            "provisional_grade": "PENDING_DATA",
            "conditions_passed": 0,
            "conditions_total": 7,
            "condition_checks": {},
            "failure_patterns": [],
            "volume_archetype": "UNKNOWN",
            "pattern_type": "STRUCTURE_BREAK_PENDING_DATA",
            "reason": f"雙週期歷史資料不足待重試（HTF={len(hc)}根, LTF={len(lc)}根）",
            "metrics": {"bars_htf": len(hc), "bars_ltf": len(lc)},
        }

    last_c = hc[-1]
    prev_c = hc[-2]
    last_o = ho[-1]
    single_bar_pct = abs(last_c / prev_c - 1.0) * 100.0 if prev_c > 0 else 0.0
    gap_pct = abs(last_o / prev_c - 1.0) * 100.0 if prev_c > 0 else 0.0
    ret_5bar_pct = (hc[-1] / hc[-6] - 1.0) * 100.0 if len(hc) >= 6 and hc[-6] > 0 else 0.0

    sma30 = _sma(hc, 30) or last_c
    sma45 = _sma(hc, 45) or last_c
    sma60 = _sma(hc, 60) or last_c
    prev_sma30 = _sma(hc[:-3], 30) or sma30
    prev_sma45 = _sma(hc[:-3], 45) or sma45

    htf_dist_sma30 = (last_c / sma30 - 1.0) * 100.0 if sma30 > 0 else 0.0
    htf_ma_spread = ((max(sma30, sma45, sma60) - min(sma30, sma45, sma60)) / max(1e-9, last_c)) * 100.0
    avg_hv = _sma(hv[:-1], 20) or 1.0
    rvol_htf = hv[-1] / avg_hv if avg_hv > 0 else 1.0
    htf_rng = max(1e-9, hh[-1] - hl[-1])
    htf_close_pos = (last_c - hl[-1]) / htf_rng

    # LTF SMA 30/45/60 & equidistant spacing
    l30 = _sma(lc, 30) or lc[-1]
    l45 = _sma(lc, 45) or lc[-1]
    l60 = _sma(lc, 60) or lc[-1]
    pl30 = _sma(lc[:-4], 30) or l30
    pl45 = _sma(lc[:-4], 45) or l45
    pl60 = _sma(lc[:-4], 60) or l60

    ltf_aligned_bars = 0
    for back in range(6):
        end = len(lc) - back
        a30 = _sma(lc[:end], 30)
        a45 = _sma(lc[:end], 45)
        a60 = _sma(lc[:end], 60)
        if a30 and a45 and a60 and a30 > a45 > a60:
            ltf_aligned_bars += 1

    gap_30_45 = max(1e-9, abs(l30 - l45))
    gap_45_60 = max(1e-9, abs(l45 - l60))
    ltf_spacing_ratio = round(gap_30_45 / gap_45_60, 2)
    ltf_band_pct = ((max(l30, l45, l60) - min(l30, l45, l60)) / max(1e-9, lc[-1])) * 100.0
    ltf_dist_sma30 = (lc[-1] / l30 - 1.0) * 100.0 if l30 > 0 else 0.0
    ltf_chop = _compute_chop_index(lh, ll, lc, lookback=12)
    avg_lv = _sma(lv[:-1], 20) or 1.0
    rvol_ltf = lv[-1] / avg_lv if avg_lv > 0 else 1.0
    ltf_sudden_vol = any((lv[-k] / avg_lv) >= 2.0 for k in (1, 2, 3)) if avg_lv > 0 else False
    ltf_rng = max(1e-9, lh[-1] - ll[-1])
    ltf_lower_wick = (min(lo[-1], lc[-1]) - ll[-1]) / ltf_rng
    ltf_pin_reclaim = (min(ll[-3:]) <= l30 * 1.015) and (lc[-1] > l30) and (ltf_lower_wick >= 0.30 or lc[-1] > lo[-1])

    bg_1d_trend = "N/A"
    if is_crypto and bg_1d_bars:
        _, _, _, bc, _ = _extract_ohlcv(bg_1d_bars)
        if len(bc) >= 60:
            b30, b45, b60 = _sma(bc, 30), _sma(bc, 45), _sma(bc, 60)
            if b30 and b45 and b60:
                if bc[-1] > b30 > b45 > b60:
                    bg_1d_trend = "BULLISH_ALIGNED"
                elif bc[-1] > b30:
                    bg_1d_trend = "ABOVE_SMA30"
                else:
                    bg_1d_trend = "BELOW_SMA30"

    failure_patterns: list[str] = []
    if single_bar_pct > 8.5 or gap_pct > 5.5:
        failure_patterns.append("FAIL_01_VERTICAL_SPIKE_OR_GAP")
    if htf_dist_sma30 > 9.5 or ret_5bar_pct > 20.0:
        failure_patterns.append("FAIL_02_SEVERE_OVEREXTENSION")
    if last_c < min(sma30, sma45, sma60) and sma30 < prev_sma30:
        failure_patterns.append("FAIL_03_BROKEN_HTF_STRUCTURE")
    if rvol_htf > 4.5 and htf_close_pos < 0.35:
        failure_patterns.append("FAIL_04_CLIMAX_EXHAUSTION_WICK")

    dist_broken_pct = (last_c / broken_level - 1.0) * 100.0 if broken_level > 0 else 0.0
    if -0.5 <= dist_broken_pct <= 2.5 and (hl[-1] <= broken_level * 1.01 or ltf_pin_reclaim) and rvol_htf <= 1.6:
        vol_archetype = "RETEST"
        cond5_vol_ok = (last_c >= broken_level * 0.995) and (htf_close_pos >= 0.45 or ltf_pin_reclaim)
    elif (rvol_htf >= 1.8 or ltf_sudden_vol) and htf_close_pos >= 0.55 and hl[-1] <= sma30 * 1.01 and last_c > sma30:
        vol_archetype = "RECLAIM"
        cond5_vol_ok = True
    elif (rvol_htf >= 1.8 or rvol_ltf >= 2.0 or ltf_sudden_vol) and htf_close_pos >= 0.50:
        vol_archetype = "BREAKOUT"
        cond5_vol_ok = True
    else:
        vol_archetype = "TREND_EXTENSION"
        cond5_vol_ok = (0.60 <= ltf_spacing_ratio <= 1.70) and (htf_dist_sma30 <= 5.5) and (ltf_dist_sma30 <= 2.5) and (rvol_htf <= 3.5)

    htf_aligned = (sma30 > sma45 > sma60) and (sma30 > prev_sma30) and (sma45 >= prev_sma45 * 0.999)
    htf_coiled = (htf_ma_spread <= 3.5) and (last_c > max(sma30, sma45, sma60)) and (sma30 >= prev_sma30)
    c1 = (htf_aligned or htf_coiled) and (single_bar_pct <= 8.5) and (gap_pct <= 5.5)

    c2 = (
        (-0.5 <= dist_broken_pct <= 6.5)
        or (vol_archetype == "TREND_EXTENSION" and -0.5 <= htf_dist_sma30 <= 5.5 and last_c >= broken_level * 0.99)
    )

    ltf_slopes_pos = (l30 > pl30) and (l45 >= pl45 * 0.999) and (l60 >= pl60 * 0.999)
    c3 = (
        ltf_aligned_bars >= 5
        and ltf_slopes_pos
        and (0.55 <= ltf_spacing_ratio <= 1.85)
        and (ltf_band_pct <= 4.5)
        and (ltf_chop <= 10.0)
    )

    c4 = (-0.5 <= htf_dist_sma30 <= 6.5) and (-0.8 <= ltf_dist_sma30 <= 3.5) and (ret_5bar_pct <= 15.0)
    c5 = bool(cond5_vol_ok)

    prior_low = min(hl[-10:])
    invalidation_candidates = [x for x in (prior_low, sma45, broken_level * 0.985) if 0 < x < last_c]
    invalidation_level = max(invalidation_candidates) if invalidation_candidates else 0.0
    risk_pct = (1.0 - invalidation_level / last_c) * 100.0 if last_c > 0 else 0.0
    c6 = bool(invalidation_candidates) and 1.2 <= risk_pct <= 9.0
    c7 = len(failure_patterns) == 0 and (c1 or c2) and (c4 or c5)

    checks = {
        "1_htf_clear_direction_structure": c1,
        "2_key_level_meaningful": c2,
        "3_ltf_preference_gradual_ma": c3,
        "4_not_overextended": c4,
        "5_closed_candle_confirmation": c5,
        "6_clear_invalidation_level": c6,
        "7_pattern_ref_logic_aligned": c7,
    }
    passed_cnt = sum(1 for v in checks.values() if v)

    if failure_patterns or passed_cnt < 3:
        provisional_grade = "Reject"
    elif passed_cnt == 7:
        provisional_grade = "S"
    elif passed_cnt >= 5 and c1 and c4:
        provisional_grade = "A"
    else:
        provisional_grade = "B"

    pat_map = {
        "BREAKOUT": "STRUCT_BREAKOUT",
        "RETEST": "STRUCT_PULLBACK_RETEST",
        "RECLAIM": "STRUCT_RECLAIM",
        "TREND_EXTENSION": "STRUCT_TREND_EXTENSION",
    }
    pattern_type = pat_map.get(vol_archetype, "STRUCT_BREAKOUT")
    comparison_mode = "COMPLETED_IMAGE_COMPARISON" if image_verified else "TEXT_STRUCTURE_ONLY"

    reasons = [
        f"觸發結構突破（破位 {broken_level:.6g}，距破位 {dist_broken_pct:+.2f}%）",
        f"突兀量分型：{vol_archetype}（HTF RVOL {rvol_htf:.2f}x / LTF {rvol_ltf:.2f}x）",
        f"LTF SMA30/45/60 排列 {ltf_aligned_bars}/6 根（間距比 {ltf_spacing_ratio:.2f}，帶寬 {ltf_band_pct:.2f}%，chop {ltf_chop:.1f}）",
        f"延伸檢核：HTF 距 SMA30 {htf_dist_sma30:+.2f}%、LTF {ltf_dist_sma30:+.2f}%、失效距離 {risk_pct:.2f}%",
        f"S級必要條件通過 {passed_cnt}/7（預評 {provisional_grade}，比對模式：{comparison_mode}）",
    ]
    if is_crypto:
        reasons.append(f"1D背景：{bg_1d_trend}")
    if failure_patterns:
        reasons.append("觸發排除：" + ",".join(failure_patterns))

    base_score = passed_cnt * 12.0 + (10.0 if c3 else 0.0) + (6.0 if c5 else 0.0) - (25.0 if failure_patterns else 0.0)

    return {
        "insufficient_data": False,
        "comparison_mode": comparison_mode,
        "provisional_grade": provisional_grade,
        "conditions_passed": passed_cnt,
        "conditions_total": 7,
        "condition_checks": checks,
        "failure_patterns": failure_patterns,
        "volume_archetype": vol_archetype,
        "pattern_type": pattern_type,
        "invalidation_level": round(invalidation_level, 8),
        "risk_pct": round(risk_pct, 2),
        "base_score": round(max(0.0, base_score), 2),
        "reason": "；".join(reasons),
        "metrics": {
            "rvol_htf": round(rvol_htf, 2),
            "rvol_ltf": round(rvol_ltf, 2),
            "dist_sma30_pct": round(htf_dist_sma30, 2),
            "ltf_dist_sma30_pct": round(ltf_dist_sma30, 2),
            "ma_spread_pct": round(htf_ma_spread, 2),
            "ltf_spacing_ratio": ltf_spacing_ratio,
            "ltf_band_pct": round(ltf_band_pct, 2),
            "ltf_chop": ltf_chop,
            "ret_5bar_pct": round(ret_5bar_pct, 2),
            "single_bar_pct": round(single_bar_pct, 2),
            "dist_broken_level_pct": round(dist_broken_pct, 2),
            "bg_1d_trend": bg_1d_trend,
            "bars_htf": len(hc),
            "bars_ltf": len(lc),
            "htf_last_close_ms": htf_last_ms,
            "ltf_last_close_ms": ltf_last_ms,
        },
    }


def _resolve_sector_multiplier(
    market: str,
    stock_meta: dict[str, Any],
    concepts_state_by_id: dict[str, str],
    sector_state_by_name: dict[str, str],
    contract_multipliers: dict[str, float],
) -> tuple[float, str]:
    """Single highest multiplier from active scoring contract across multi-concept memberships (NO stacking)."""
    if market == "crypto":
        return 1.0, "N/A"
    best_mult = 1.0
    best_status = "普通"
    cids = stock_meta.get("concepts") or []
    for cid in cids:
        raw_st = concepts_state_by_id.get(cid, "")
        label = STATE_TO_CONTRACT_LABEL.get(raw_st, "普通")
        mult = float(contract_multipliers.get(label, 1.0))
        if mult > best_mult or (best_status == "普通" and raw_st):
            best_mult = mult
            best_status = label
    sec_name = stock_meta.get("sector") or ""
    raw_sec = sector_state_by_name.get(sec_name, "")
    sec_label = STATE_TO_CONTRACT_LABEL.get(raw_sec, "普通")
    sec_mult = float(contract_multipliers.get(sec_label, 1.0))
    if sec_mult > best_mult:
        best_mult = sec_mult
        best_status = sec_label
    return best_mult, best_status


def _load_shard_cache(market: str, site_data_dir: Path) -> dict[int, dict[str, Any]]:
    cache: dict[int, dict[str, Any]] = {}
    chart_dir = site_data_dir / "charts" / market
    if not chart_dir.exists():
        return cache
    for p in sorted(chart_dir.glob("s*.json")):
        stem = p.stem[1:]
        if stem.isdigit():
            try:
                cache[int(stem)] = json.loads(p.read_text(encoding="utf-8"))
            except Exception:
                pass
    return cache


def _load_event_bars(
    market: str,
    symbol: str,
    stock_meta: dict[str, Any],
    *,
    shards: dict[int, dict[str, Any]],
    conn: Any,
) -> tuple[list[Any], list[Any], list[Any] | None]:
    is_crypto = market == "crypto"
    if is_crypto:
        if conn is not None:
            b4h = load_klines_bulk(conn, [symbol], "4h", max_bars=200).get(symbol, [])
            b30m = load_klines_bulk(conn, [symbol], "30m", max_bars=180).get(symbol, [])
            b1d = load_klines_bulk(conn, [symbol], "1d", max_bars=120).get(symbol, [])
            if b4h:
                return b4h, b30m, b1d
        sh = stock_meta.get("sh")
        ch = shards.get(sh, {}).get(symbol) if sh is not None else None
        if ch:
            return ch.get("h4") or [], ch.get("m30") or [], ch.get("d1") or []
        return [], [], []

    sh = stock_meta.get("sh")
    ch = shards.get(sh, {}).get(symbol) if sh is not None else None
    htf = (ch.get("d1") or []) if ch else []
    ltf = (ch.get("h1") or []) if ch else []
    if not ltf and conn is not None and stock_meta.get("yahoo_symbol"):
        c1h = load_1h_cache_meta(conn, [stock_meta["yahoo_symbol"]]).get(stock_meta["yahoo_symbol"])
        if c1h:
            ltf = c1h.get("bars") or []
    return htf, ltf, None


def _check_market_freshness_gate(
    market: str,
    site_data_dir: Path,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Fail-closed P0 freshness gate using the single unified manifest validator."""
    entry = validate_manifest_fail_closed(site_data_dir / "manifest.json", market, now_utc=now_utc)
    fs = entry["freshness_status"]
    integ = entry["integrity_status"]
    reasons: list[str] = []
    if not entry.get("manifest_valid"):
        reasons.append(str(entry.get("reason") or "MANIFEST_INVALID"))
    if fs in ("SOURCE_ERROR", "STALE", "PARTIAL_COVERAGE"):
        reasons.append(f"manifest.freshness_status={fs} ({entry.get('reason') or fs})")
    if integ != "PASS":
        reasons.append(f"manifest.integrity_status={integ}")

    return {
        "allowed": len(reasons) == 0,
        "freshness_status": fs,
        "data_lag_hours": entry.get("data_lag_hours"),
        "reasons": reasons,
    }


def study_structure_events(
    market: str,
    *,
    site_data_dir: Path = SITE_DATA_DIR,
    db_path: Path | None = None,
    contracts_dir: Path | None = None,
    max_candidates: int | None = None,
    now_utc: datetime | None = None,
    enforce_freshness_gate: bool = True,
    llm_study_hook: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    events_override: list[dict[str, Any]] | None = None,
    bars_override: dict[str, tuple[list[Any], list[Any], list[Any] | None]] | None = None,
) -> dict[str, Any]:
    """P2 V2.2 Event-Driven Gemini Study (Phase 1: Study & Prepare Batch — DOES NOT mark STUDIED_HANDOFF yet!).

    - Only marks `STUDIED_REJECT` (contract-rejected) and `RETRY_PENDING` (missing/lagged dual-TF) locally.
    - Selected candidates (`items`) remain `PENDING_STUDY` until `deliver_prescreen_batch()` confirms
      Drive upload + `latest_manifest.json` update + post-upload verification!
    - Overflow candidates beyond `max_candidates` strictly remain `PENDING_STUDY` for the next cycle!
    """
    m = market.lower()
    mkt_code = m.upper()
    is_crypto = m == "crypto"
    now_dt = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    now_iso = to_utc_iso(now_dt)

    # Load active contracts + SHA-256 audit at runtime
    contracts = load_active_contracts(contracts_dir)
    scoring_contract = contracts["scoring_rules"]
    contract_audit = contracts["contract_audit"]
    rules_version = contract_audit["scoring_rules"]["rules_version"]
    contract_multipliers = (scoring_contract.get("sector_momentum_weighting") or {}).get("multipliers") or {
        "主流強勢": 1.25, "新興轉強": 1.20, "強勢整理": 1.10, "普通": 1.00, "轉弱": 0.80,
    }
    if max_candidates is None:
        alloc = (scoring_contract.get("sector_momentum_weighting") or {}).get("priority_allocation_per_market_max_15") or {}
        max_candidates = int(
            alloc.get("mainstream_and_strong_consolidation", 8)
            + alloc.get("emerging_strengthening", 4)
            + alloc.get("non_mainstream_high_pattern_fit", 3)
        ) or 15

    # 1. Fail-closed freshness gate
    gate = _check_market_freshness_gate(m, site_data_dir, now_dt)
    if enforce_freshness_gate and not gate["allowed"]:
        envelope = {
            "schema_version": SCHEMA_VERSION,
            "rules_version": rules_version,
            "contract_audit": contract_audit,
            "mode": "EVENT_DRIVEN_P2_V2.2",
            "run_id": f"{now_dt.strftime('%Y%m%dT%H%M%SZ')}_{m}_gemini_p2",
            "market": mkt_code,
            "generated_at_utc": now_iso,
            "watermark_as_of_utc": now_iso,
            "has_new_events": False,
            "should_emit_candidate_file": False,
            "skipped_reason": "MARKET_DATA_STALE_OR_MISSING_MANIFEST",
            "freshness_status": gate["freshness_status"],
            "data_lag_hours": gate["data_lag_hours"],
            "stale_details": gate["reasons"],
            "llm_calls": 0,
            "pending_handoff_event_ids": [],
            "overflow_deferred_event_ids": [],
            "stats": {
                "p1_pending_events_input": 0,
                "ai_studied_count": 0,
                "emitted_count": 0,
                "overflow_deferred_count": 0,
                "rejected_count": 0,
                "retry_pending_count": 0,
                "llm_calls": 0,
            },
            "items": [],
        }
        _assert_no_secrets(envelope)
        return envelope

    # 2. Load P1 unstudied qualifying CHoCH/BOS events (SQLite hydrated from durable checkpoint first)
    struct_path = site_data_dir / f"structure_events_{m}.json"
    struct_payload: dict[str, Any] = {}
    conn = None
    if events_override is not None:
        pending_events = list(events_override)
    else:
        conn = get_crypto_conn(db_path or CRYPTO_DB_PATH) if is_crypto else get_conn(db_path or DB_PATH)
        hydrate_sqlite_from_durable_state(conn, m, site_data_dir)
        rows = conn.execute(
            """
            SELECT payload_json, study_status, retry_count, last_error
            FROM structure_events
            WHERE market = ? AND study_status IN ('PENDING_STUDY', 'RETRY_PENDING')
            ORDER BY break_close_time_ms ASC, event_id ASC
            """,
            (mkt_code,),
        ).fetchall()
        pending_events = []
        for r in rows:
            try:
                obj = json.loads(r["payload_json"])
                obj["study_status"] = r["study_status"]
                obj["retry_count"] = r["retry_count"]
                obj["last_error"] = r["last_error"]
                pending_events.append(obj)
            except Exception:
                continue
    latest_path = site_data_dir / f"latest_{m}.json"
    latest_data = json.loads(latest_path.read_text(encoding="utf-8")) if latest_path.exists() else {}
    data_as_of = (
        latest_data.get("market_data_as_of_utc")
        or latest_data.get("as_of_4h_utc")
        or (f"{latest_data.get('as_of_date')}T00:00:00Z" if latest_data.get("as_of_date") else now_iso)
    )

    # 3. Zero-Event Short-Circuit: 0 LLM calls, ZERO empty candidate files!
    if not pending_events:
        if conn is not None:
            conn.close()
        envelope = {
            "schema_version": SCHEMA_VERSION,
            "rules_version": rules_version,
            "contract_audit": contract_audit,
            "mode": "EVENT_DRIVEN_P2_V2.2",
            "run_id": f"{now_dt.strftime('%Y%m%dT%H%M%SZ')}_{m}_gemini_p2",
            "market": mkt_code,
            "generated_at_utc": now_iso,
            "watermark_as_of_utc": data_as_of,
            "idempotency_key": f"gemini_p2:{mkt_code}:{data_as_of}:zero",
            "has_new_events": False,
            "should_emit_candidate_file": False,
            "skipped_reason": "NO_NEW_STRUCTURE_EVENTS",
            "freshness_status": gate["freshness_status"],
            "llm_calls": 0,
            "pending_handoff_event_ids": [],
            "overflow_deferred_event_ids": [],
            "stats": {
                "p1_pending_events_input": 0,
                "ai_studied_count": 0,
                "emitted_count": 0,
                "overflow_deferred_count": 0,
                "rejected_count": 0,
                "retry_pending_count": 0,
                "llm_calls": 0,
            },
            "items": [],
        }
        _assert_no_secrets(envelope)
        return envelope

    stocks_by_code = {str(s.get("code") or "").upper(): s for s in (latest_data.get("stocks") or []) if s.get("code")}
    concepts_state_by_id: dict[str, str] = {}
    sector_state_by_name: dict[str, str] = {}
    if not is_crypto:
        cpath = site_data_dir / f"concepts_{m}.json"
        if cpath.exists():
            try:
                cdata = json.loads(cpath.read_text(encoding="utf-8"))
                for c in cdata.get("concepts") or []:
                    if c.get("concept_id"):
                        concepts_state_by_id[c["concept_id"]] = str(c.get("state") or "")
            except Exception:
                pass
        for sec in latest_data.get("sectors") or []:
            if sec.get("name"):
                sector_state_by_name[sec["name"]] = str(sec.get("state") or "")

    shards = _load_shard_cache(m, site_data_dir)
    try:
        if conn is None and bars_override is None:
            conn = get_crypto_conn(db_path or CRYPTO_DB_PATH) if is_crypto else get_conn(db_path or DB_PATH)

        tf_pair = ["4H", "30M"] if is_crypto else ["1D", "1H"]
        scored_items: list[tuple[float, dict[str, Any]]] = []
        immediate_status_updates: list[dict[str, Any]] = []
        rejected_count = 0
        retry_pending_count = 0
        llm_calls = 0

        for ev in pending_events:
            sym = str(ev.get("symbol") or "").upper()
            st = stocks_by_code.get(sym) or {}
            if bars_override is not None and sym in bars_override:
                htf, ltf, bg1d = bars_override[sym]
            else:
                htf, ltf, bg1d = _load_event_bars(m, sym, st, shards=shards, conn=conn)

            broken_level = float(ev.get("broken_level") or (ev.get("trigger_evidence") or {}).get("broken_structure_level") or 0.0)
            ev_close_ms = _parse_ts_to_ms(ev.get("break_close_time_utc") or (ev.get("trigger_evidence") or {}).get("closed_bar_time"))

            evidence_sha = _canonical_payload_sha({"htf":htf,"ltf":ltf,"bg":bg1d,"rules":contract_audit["scoring_rules"]["sha256"]})
            if ev.get("study_status")=="RETRY_PENDING" and str(ev.get("last_error","")).startswith(f"evidence:{evidence_sha}:"):
                retry_pending_count += 1
                continue
            study = evaluate_scoring_contract_v21(
                htf_bars=htf,
                ltf_bars=ltf,
                bg_1d_bars=bg1d,
                broken_level=broken_level,
                is_crypto=is_crypto,
                event_break_close_ms=ev_close_ms,
                image_verified=False,
                market=m, now_utc=now_dt,
            )

            llm_note = None
            if study["insufficient_data"]:
                retry_pending_count += 1
                immediate_status_updates.append({
                    "event_id": ev["event_id"],
                    "study_status": "RETRY_PENDING",
                    "last_error": f"evidence:{evidence_sha}:{study['reason']}",
                })
                continue

            if study["provisional_grade"] == "Reject":
                rejected_count += 1
                immediate_status_updates.append({
                    "event_id": ev["event_id"],
                    "study_status": "STUDIED_REJECT",
                    "last_error": ",".join(study["failure_patterns"]),
                })
                continue

            sec_mult, sec_status = _resolve_sector_multiplier(
                m, st, concepts_state_by_id, sector_state_by_name, contract_multipliers
            )
            rs_aux = float((st.get("rs_4h") if is_crypto else st.get("rs")) or (ev.get("auxiliary_context") or {}).get("rs") or 50.0)
            rank_score = round(study["base_score"] * sec_mult + rs_aux * 0.15, 2)

            inst_id = ev["instrument_id"]
            exch = ev.get("exchange") or (inst_id.split(":")[0] if ":" in inst_id else ("BINANCE" if is_crypto else "NASDAQ"))
            sh = st.get("sh")
            shard_rel = f"/data/charts/{m}/s{sh}.json" if sh is not None else None
            shard_url = f"{MARKET_RADAR_BASE}{shard_rel}" if shard_rel else None
            if not shard_url:
                retry_pending_count += 1
                immediate_status_updates.append({"event_id": ev["event_id"], "study_status":"RETRY_PENDING", "last_error":"MISSING_CHART_SHARD"})
                continue
            trig_ev = ev.get("trigger_evidence") or {
                "instrument_id": inst_id,
                "event_id": ev["event_id"],
                "trigger_type": f"BULLISH_{ev.get('event_type', 'BOS')}",
                "trigger_timeframe": ev.get("timeframe", "4H" if is_crypto else "1H"),
                "closed_bar_time": ev.get("break_close_time_utc") or data_as_of,
                "broken_structure_level": broken_level,
                "source": ev.get("source", "market_radar_p1_structure"),
            }

            item: dict[str, Any] = {
                "schema_version": SCHEMA_VERSION,
                "market": mkt_code,
                "instrument_id": inst_id,
                "display_symbol": sym,
                "name": ev.get("name") or st.get("name") or sym,
                "exchange": exch,
                "contract_type": ev.get("contract_type") or ("USDT_PERPETUAL" if is_crypto else "SPOT_EQUITY"),
                "scan_time": now_iso,
                "data_as_of": to_utc_iso(datetime.fromtimestamp(study["metrics"]["ltf_last_close_ms"]/1000, timezone.utc)),
                "source": "gemini_event_driven_p2",
                "event_id": ev["event_id"],
                "idempotency_key": ev.get("fingerprint") or ev["event_id"],
                "provisional_grade": study["provisional_grade"],
                "prescreen_score": rank_score,
                "candidate_reason": llm_note or study["reason"],
                "pattern_type": study["pattern_type"],
                "volume_archetype": study["volume_archetype"],
                "comparison_mode": study["comparison_mode"],
                "scoring_contract": {
                    "rules_version": rules_version,
                    "rules_sha256": contract_audit["scoring_rules"]["sha256"],
                    "conditions_passed": study["conditions_passed"],
                    "conditions_total": 7,
                    "condition_checks": study["condition_checks"],
                    "failure_patterns": study["failure_patterns"],
                    "invalidation_level": study["invalidation_level"],
                    "risk_pct": study["risk_pct"],
                    "sector_momentum_status": sec_status,
                    "sector_momentum_multiplier": sec_mult,
                },
                "trigger_evidence": trig_ev,
                "chart_reference": {
                    "timeframes": tf_pair,
                    "background_timeframe": "1D" if is_crypto else None,
                    "market_radar_shard": shard_url,
                    "market_radar_shard_url": shard_url,
                    "shard_path": shard_rel,
                    "shard_symbol_key": sym,
                    "rs_scanner_link": f"{RS_SCANNER_BASE}?tab=ai_selection&symbol={inst_id}",
                    "tradingview_url": f"https://www.tradingview.com/chart/?symbol={inst_id}",
                },
                "metrics_snapshot": {
                    **study["metrics"],
                    "rs_1d": st.get("rs"),
                    "rs_4h": st.get("rs_4h") if is_crypto else None,
                    "quote_vol_24h": st.get("quote_vol_24h") if is_crypto else st.get("turnover"),
                    "oi_chg_24h_pct": st.get("oi_chg_24h_pct") if is_crypto else None,
                    "funding_rate_pct": st.get("funding_rate_pct") if is_crypto else None,
                },
                "data_quality": {
                    "status": "OK",
                    "closed_candles_only": True,
                    "bars_htf": study["metrics"]["bars_htf"],
                    "bars_ltf": study["metrics"]["bars_ltf"],
                },
                # STRICT GOVERNANCE: Gemini NEVER self-approves!
                "review_status": "PENDING_GPT_REVIEW",
            }
            scored_items.append((rank_score, item))
    finally:
        if conn is not None:
            conn.close()

    scored_items.sort(key=lambda x: (-x[0], -(x[1]["metrics_snapshot"].get("rs_1d") or 0)))
    top_items = [it for _, it in scored_items[:max_candidates]]
    overflow_items = [it for _, it in scored_items[max_candidates:]]
    if llm_study_hook:
        for item in top_items:
            llm_calls += 1
            llm_res = llm_study_hook({"event": item, "study": item["scoring_contract"]})
            if isinstance(llm_res,dict) and isinstance(llm_res.get("summary"),str):
                item["candidate_reason"] = llm_res["summary"]

    # Phase 1 commit: ONLY commit RETRY_PENDING and STUDIED_REJECT here.
    # Selected `top_items` stay PENDING_STUDY until delivery & verification succeed!
    # Overflow `overflow_items` STRICTLY remain PENDING_STUDY for subsequent rounds!
    if immediate_status_updates and (events_override is None or db_path is not None):
        mark_structure_events_studied(m, immediate_status_updates, db_path=db_path, site_data_dir=site_data_dir)

    envelope = {
        "schema_version": SCHEMA_VERSION,
        "rules_version": rules_version,
        "contract_audit": contract_audit,
        "mode": "EVENT_DRIVEN_P2_V2.2",
        "run_id": f"{now_dt.strftime('%Y%m%dT%H%M%SZ')}_{m}_gemini_p2",
        "market": mkt_code,
        "generated_at_utc": now_iso,
        "watermark_as_of_utc": data_as_of,
        "idempotency_key": f"gemini_p2:{mkt_code}:{data_as_of}:{len(top_items)}",
        "has_new_events": len(top_items) > 0,
        "should_emit_candidate_file": len(top_items) > 0,
        "freshness_status": gate["freshness_status"],
        "llm_calls": llm_calls,
        "pending_handoff_event_ids": [it["event_id"] for it in top_items],
        "overflow_deferred_event_ids": [it["event_id"] for it in overflow_items],
        "stats": {
            "p1_pending_events_input": len(pending_events),
            "ai_studied_count": len(top_items) + rejected_count,
            "emitted_count": len(top_items),
            "overflow_deferred_count": len(overflow_items),
            "rejected_count": rejected_count,
            "retry_pending_count": retry_pending_count,
            "llm_calls": llm_calls,
        },
        "items": top_items,
    }
    _assert_no_secrets(envelope)
    return envelope


def scan_market(market: str, max_candidates: int = 15) -> dict[str, Any]:
    return study_structure_events(market, max_candidates=max_candidates)


class _DefaultGdriveAdapter:
    """Default Google Drive CLI adapter with read-back verification support."""

    def list_files(self, folder_id: str) -> list[dict[str, Any]]:
        out = subprocess.check_output(["gdrive", "--json", "readonly", "ls", folder_id], text=True)
        data = json.loads(out)
        return data if isinstance(data, list) else data.get("files", [])

    def download_json(self, file_id: str) -> dict[str, Any]:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "dl.json"
            subprocess.check_call(["gdrive", "readonly", "download", file_id, "--out", str(p)], stdout=subprocess.DEVNULL)
            return json.loads(p.read_text(encoding="utf-8"))

    def upsert_json(self, folder_id: str, filename: str, payload: dict[str, Any]) -> str:
        _assert_no_secrets(payload)
        files = {f["name"]: f["id"] for f in self.list_files(folder_id)}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / filename
            path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            if filename in files:
                fid = files[filename]
                subprocess.check_call(
                    ["gdrive", "mutate", "update", fid, str(path), "--mime-type", "application/json"],
                    stdout=subprocess.DEVNULL,
                )
                return fid
            out = subprocess.check_output(
                ["gdrive", "--json", "mutate", "upload", str(path), "--parent", folder_id, "--mime-type", "application/json"],
                text=True,
            )
            obj = json.loads(out)
            return obj.get("id") or obj.get("file", {}).get("id") or ""


def _canonical_payload_sha(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def deliver_prescreen_batch(
    envelope: dict[str, Any],
    *,
    db_path: Path | None = None,
    site_data_dir: Path = SITE_DATA_DIR,
    drive_adapter: Any | None = None,
    update_health_log: bool = True,
) -> dict[str, Any]:
    """Phase 2 Safe Delivery: Upload -> Update Manifest -> Verify Read-Back -> Commit `STUDIED_HANDOFF`.

    Guarantees:
    - ZERO empty candidate files uploaded when `items` is empty.
    - ONLY marks selected `items` as `STUDIED_HANDOFF` AFTER upload, manifest update, AND
      read-back verification ALL succeed.
    - Overflow events (not in `envelope["items"]`) are NEVER marked `STUDIED_HANDOFF`.
    - Any upload/manifest/verification failure marks attempted items `RETRY_PENDING` with error
      details so ZERO events are lost and retries succeed cleanly.
    """
    adapter = drive_adapter or _DefaultGdriveAdapter()
    folder_id = HUB_FOLDERS["02_Gemini_Scan"]
    logs_id = HUB_FOLDERS["06_Logs"]
    mkt = str(envelope["market"]).upper()
    m_lower = mkt.lower()
    watermark = envelope["watermark_as_of_utc"]
    items = envelope.get("items") or []

    if not envelope.get("should_emit_candidate_file") or not items:
        action = (
            "skipped_market_stale"
            if str(envelope.get("skipped_reason") or "").startswith("MARKET_DATA_STALE")
            else "skipped_zero_new_events"
        )
        if update_health_log:
            try:
                _update_drive_health_log(adapter, logs_id, envelope, mkt, watermark, action)
            except Exception:
                pass
        return {
            "verified": True,
            "action": action,
            "market": mkt,
            "file": None,
            "items": 0,
            "handoff_committed_count": 0,
        }

    uploaded_file: str | None = None
    try:
        # 1. Read existing latest_manifest.json
        files = {f["name"]: f["id"] for f in adapter.list_files(folder_id)}
        manifest: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "stage": "02_Gemini_Scan",
            "updated_at_utc": envelope["generated_at_utc"],
            "markets": {"CRYPTO": None, "TW": None, "US": None},
        }
        if "latest_manifest.json" in files:
            manifest = adapter.download_json(files["latest_manifest.json"])

        event_ids = [it.get("event_id") for it in items]
        if None in event_ids or len(set(event_ids)) != len(items):
            raise ValueError("INVALID_OR_DUPLICATE_EVENT_IDS")
        digest = _canonical_payload_sha(envelope)
        # Immutable content-addressed files avoid minute-level overwrite/collision.
        uploaded_file = f"gemini_{m_lower}_{digest[:24]}.json"
        file_id = files.get(uploaded_file)
        if file_id:
            if _canonical_payload_sha(adapter.download_json(file_id)) != digest:
                raise RuntimeError("EXISTING_IMMUTABLE_BATCH_MISMATCH")
        else:
            file_id = adapter.upsert_json(folder_id, uploaded_file, envelope)
        if not file_id:
            raise RuntimeError("Drive upload returned empty file_id")

        if _canonical_payload_sha(adapter.download_json(file_id)) != digest:
            raise RuntimeError("Post-upload candidate content mismatch")
        # Refresh manifest just before merge (deploy only with one private writer/lock).
        files = {f["name"]: f["id"] for f in adapter.list_files(folder_id)}
        if "latest_manifest.json" in files:
            manifest = adapter.download_json(files["latest_manifest.json"])
        if not isinstance(manifest.get("markets"), dict):
            raise ValueError("INVALID_DRIVE_MANIFEST")
        # 3. Update latest_manifest.json
        manifest["updated_at_utc"] = envelope["generated_at_utc"]
        manifest["latest_file"] = uploaded_file
        manifest["latest_run_id"] = envelope["run_id"]
        manifest["watermark_as_of_utc"] = watermark
        manifest["item_count"] = len(items)
        manifest["contract_audit"] = envelope.get("contract_audit")
        batch_record = {
            "latest_file": uploaded_file,
            "file_id": file_id,
            "run_id": envelope["run_id"],
            "payload_sha256": digest,
            "watermark_as_of_utc": watermark,
            "item_count": len(items),
            "updated_at_utc": envelope["generated_at_utc"],
        }
        old_market = manifest["markets"].get(mkt) or {}
        if str(old_market.get("watermark_as_of_utc") or "") > str(watermark):
            raise RuntimeError("OLDER_BATCH_REQUIRES_RECONCILIATION; IMMUTABLE_FILE_RETAINED")
        manifest["markets"][mkt] = batch_record
        manifest_id = adapter.upsert_json(folder_id, "latest_manifest.json", manifest)
        if not manifest_id:
            raise RuntimeError("Manifest update returned empty file_id")

        # 4. Post-upload verification: read back both manifest and uploaded candidate file!
        verify_manifest = adapter.download_json(manifest_id)
        vm_mkt = (verify_manifest.get("markets") or {}).get(mkt) or {}
        if vm_mkt != manifest["markets"][mkt] or verify_manifest.get("markets") != manifest.get("markets"):
            raise RuntimeError(f"Post-upload manifest verification mismatch: expected run_id={envelope['run_id']}, got {vm_mkt}")

        verify_payload = adapter.download_json(file_id)
        if _canonical_payload_sha(verify_payload) != digest:
            raise RuntimeError("Post-upload candidate file verification mismatch")

        # 5. Verified! NOW and ONLY NOW mark ONLY the delivered `items` as STUDIED_HANDOFF!
        handoff_updates = [
            {"event_id": it["event_id"], "study_status": "STUDIED_HANDOFF", "last_error": ""}
            for it in items
        ]
        committed = mark_structure_events_studied(m_lower, handoff_updates, db_path=db_path, site_data_dir=site_data_dir)
        if committed != len(handoff_updates):
            raise RuntimeError(f"LOCAL_HANDOFF_COUNT_MISMATCH:{committed}/{len(handoff_updates)}")

        # Update ai_studied_count inside site/data/structure_events_{m}.json
        sp = site_data_dir / f"structure_events_{m_lower}.json"
        if sp.exists():
            try:
                sp_obj = json.loads(sp.read_text(encoding="utf-8"))
                prev_studied = int((sp_obj.get("counts") or {}).get("ai_studied_count") or 0)
                sp_obj.setdefault("counts", {})["ai_studied_count"] = prev_studied + len(items)
                sp.write_text(json.dumps(sp_obj, ensure_ascii=False, indent=2), encoding="utf-8")
            except Exception:
                pass

        if update_health_log:
            try:
                _update_drive_health_log(adapter, logs_id, envelope, mkt, watermark, "uploaded_manifest_and_verified")
            except Exception:
                pass

        return {
            "verified": True,
            "action": "uploaded_manifest_and_verified",
            "market": mkt,
            "file": uploaded_file,
            "file_id": file_id,
            "manifest_id": manifest_id,
            "items": len(items),
            "handoff_committed_count": len(handoff_updates),
            "overflow_retained_pending": len(envelope.get("overflow_deferred_event_ids") or []),
        }

    except Exception as exc:
        # Delivery failed -> mark attempted items RETRY_PENDING so ZERO events are lost!
        retry_updates = [
            {"event_id": it["event_id"], "study_status": "RETRY_PENDING", "last_error": f"delivery_failed:{exc}"}
            for it in items
        ]
        try:
            retry_count = mark_structure_events_studied(m_lower, retry_updates, db_path=db_path, site_data_dir=site_data_dir)
        except Exception:
            retry_count = 0
        return {
            "verified": False,
            "action": "delivery_failed_retry_pending",
            "market": mkt,
            "file": uploaded_file,
            "items": len(items),
            "handoff_committed_count": 0,
            "retry_marked_count": retry_count,
            "error": str(exc),
        }


def _update_drive_health_log(
    adapter: Any,
    logs_id: str,
    envelope: dict[str, Any],
    mkt: str,
    watermark: str,
    action: str,
) -> None:
    log_files = {f["name"]: f["id"] for f in adapter.list_files(logs_id)}
    health: dict[str, Any] = {"schema_version": SCHEMA_VERSION, "stages": {}}
    if "health_latest.json" in log_files:
        health = adapter.download_json(log_files["health_latest.json"])
    health["updated_at_utc"] = envelope["generated_at_utc"]
    is_stale_skip = str(envelope.get("skipped_reason") or "").startswith("MARKET_DATA_STALE")
    health["status"] = "DEGRADED_STALE" if is_stale_skip else "HEALTHY"
    health.setdefault("stages", {})["02_Gemini_Scan"] = {
        "status": "SKIPPED_STALE" if is_stale_skip else "OK",
        "mode": "EVENT_DRIVEN_P2_V2.2",
        "last_sync_utc": envelope["generated_at_utc"],
        "last_market": mkt,
        "watermark_utc": watermark,
        "last_action": action,
        "emitted_candidates": len(envelope.get("items") or []),
        "overflow_deferred": len(envelope.get("overflow_deferred_event_ids") or []),
        "llm_calls": envelope.get("llm_calls", 0),
        "contract_audit": envelope.get("contract_audit"),
    }
    adapter.upsert_json(logs_id, "health_latest.json", health)


# Backward-compatible alias
def upload_prescreen_to_drive(envelope: dict[str, Any]) -> dict[str, Any]:
    return deliver_prescreen_batch(envelope)


def main() -> int:
    parser = argparse.ArgumentParser(description="Market Radar P2 V2.2 event-driven private handoff")
    parser.add_argument("--market", choices=["crypto","tw","us","all"],default="all")
    parser.add_argument("--max-candidates",type=int,default=15)
    parser.add_argument("--out-dir",default="")
    parser.add_argument("--private-state-dir",default=os.environ.get("MARKET_RADAR_PRIVATE_STATE_DIR",""))
    parser.add_argument("--upload-drive",action="store_true")
    args=parser.parse_args()
    if not 1 <= args.max_candidates <= 15:
        parser.error("max-candidates must be 1..15")
    if args.upload_drive and not args.private_state_dir:
        parser.error("Drive handoff requires a persistent private state/outbox directory")
    private=Path(args.private_state_dir).resolve() if args.private_state_dir else None
    if private and (private == SITE_DATA_DIR.resolve() or SITE_DATA_DIR.resolve() in private.parents):
        parser.error("private state cannot be within public site/data")
    lock=None
    if private:
        private.mkdir(mode=0o700,parents=True,exist_ok=True)
        lock=(private/"p2-writer.lock").open("a")
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    try:
        summary=[]
        failed=False
        for m in (["crypto","tw","us"] if args.market=="all" else [args.market]):
            outbox=private/f"p2_outbox_{m}.json" if private else None
            if private:
                conn = get_crypto_conn(CRYPTO_DB_PATH) if m == "crypto" else get_conn(DB_PATH)
                try:
                    hydrate_sqlite_from_durable_state(conn, m, SITE_DATA_DIR)
                    hydrate_sqlite_from_durable_state(conn, m, private)
                    conn.commit()
                finally:
                    conn.close()
            if args.upload_drive and outbox.exists():
                env=json.loads(outbox.read_text())
                # An interrupted delivery resumes exact immutable bytes, never creates a new batch.
            else:
                env=study_structure_events(m,max_candidates=args.max_candidates)
                if args.upload_drive and env.get("should_emit_candidate_file"):
                    tmp=outbox.with_suffix(".tmp")
                    tmp.write_text(json.dumps(env,ensure_ascii=False,indent=2))
                    tmp.chmod(0o600)
                    tmp.replace(outbox)
            if args.out_dir and env.get("should_emit_candidate_file"):
                out=Path(args.out_dir);out.mkdir(parents=True,exist_ok=True)
                (out/f"gemini_{m}_latest.json").write_text(json.dumps(env,ensure_ascii=False,indent=2))
            drive_res=deliver_prescreen_batch(env,update_health_log=False) if args.upload_drive else None
            if private:
                conn = get_crypto_conn(CRYPTO_DB_PATH) if m == "crypto" else get_conn(DB_PATH)
                try:
                    export_durable_state(conn, m, private)
                finally:
                    conn.close()
            if drive_res:
                if drive_res.get("verified"):
                    outbox.unlink(missing_ok=True)
                else:
                    failed=True
            summary.append({"market":m,"stats":env["stats"],"drive":drive_res,"skipped_reason":env.get("skipped_reason")})
        print(json.dumps(summary,ensure_ascii=False,indent=2))
        return int(failed)
    finally:
        if lock: lock.close()


if __name__ == "__main__":
    raise SystemExit(main())
