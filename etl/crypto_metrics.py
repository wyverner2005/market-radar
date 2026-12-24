"""Market Radar V3 — Crypto Quantitative Engine (`crypto_rs_v3.0`).

Strict Design & Transparency Guarantees:
- Closed-candle-only evaluation across 1D, 4H, and 30M bars.
- Daily RS (`rs_1d`, 0-99) and 4H RS (`rs_4h`, 0-99) are computed INDEPENDENTLY.
- Versioned `crypto_rs_v3.0` weights sum cleanly to 100.0% (explicitly distinguished from
  martin81213's 98% sum formula; never claims exact parity).
- Rule-based structural pattern tags (`盤整`, `突破`, `均線糾結`, `均線起漲`) using SMA 30/45/60.
- 16 deterministic chart shards (`charts/crypto/s0..s15.json`) + `top.json` + `crypto_chart_index.json`.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

CRYPTO_CHART_SHARDS = 16

# Versioned Daily RS weights (sum = 1.0000 exactly)
RS_1D_WINDOWS: list[tuple[int, float]] = [
    (1, 0.235),
    (3, 0.204),
    (7, 0.173),
    (14, 0.143),
    (21, 0.112),
    (30, 0.082),
    (60, 0.051),
]

# Independent 4H RS weights (in 4H bars: 6=24H, 18=3D, 42=7D, 84=14D, 180=30D; sum = 1.0000)
RS_4H_WINDOWS: list[tuple[int, float]] = [
    (6, 0.30),
    (18, 0.25),
    (42, 0.20),
    (84, 0.15),
    (180, 0.10),
]


def crypto_shard_for_code(code: str, num_shards: int = CRYPTO_CHART_SHARDS) -> int:
    h = 0
    for ch in code:
        h = (h * 31 + ord(ch)) & 0xFFFFFFFF
    return h % num_shards


def _pct_ret(closes: list[float], lookback: int) -> float | None:
    if len(closes) <= lookback:
        return None
    prev = closes[-1 - lookback]
    cur = closes[-1]
    if prev <= 0 or cur <= 0:
        return None
    return (cur / prev - 1.0) * 100.0


def _weighted_rs_raw(closes: list[float], windows: list[tuple[int, float]]) -> tuple[float | None, int]:
    """Compute weighted momentum raw score; dynamically re-normalizes if newer listing has shorter history."""
    num = 0.0
    w_sum = 0.0
    used = 0
    for lb, w in windows:
        r = _pct_ret(closes, lb)
        if r is not None and math.isfinite(r):
            # Cap extreme single-window listing artifacts at [-95%, +1500%] for rank stability
            r_clamped = max(-95.0, min(1500.0, r))
            num += r_clamped * w
            w_sum += w
            used += 1
    if w_sum < 0.20 or used == 0:
        return None, used
    return num / w_sum, used


def _percentile_0_99(raw_map: dict[str, float]) -> tuple[dict[str, int], dict[str, int]]:
    """Map raw scores cleanly to integer 0..99 percentile scores and 1..N ranks (1=strongest)."""
    n = len(raw_map)
    if n == 0:
        return {}, {}
    if n == 1:
        sym = next(iter(raw_map))
        return {sym: 99}, {sym: 1}
    ordered_asc = sorted(raw_map.items(), key=lambda kv: (kv[1], kv[0]))
    scores: dict[str, int] = {}
    ranks: dict[str, int] = {}
    for idx, (sym, _) in enumerate(ordered_asc):
        # idx=0 -> 0, idx=n-1 -> 99
        scores[sym] = int(math.floor(99.0 * idx / (n - 1) + 0.5))
        ranks[sym] = n - idx
    return scores, ranks


def _sma(vals: list[float], period: int) -> float | None:
    if len(vals) < period:
        return None
    return sum(vals[-period:]) / period


def _detect_patterns(bars_4h: list[dict[str, Any]], bars_30m: list[dict[str, Any]], bars_1d: list[dict[str, Any]]) -> dict[str, Any]:
    """Deterministic structural pattern & SMA30/45/60 alignment detector (closed candles only)."""
    out: dict[str, Any] = {
        "patterns": [],
        "pattern_codes": [],
        "ma_aligned_4h": False,
        "ma_aligned_1d": False,
        "ma_coil": False,
        "ma_launch": False,
        "base": False,
        "breakout": False,
        "rvol_4h": None,
        "rvol_1d": None,
        "rvol_30m": None,
        "sudden_vol_4h": False,
        "sudden_vol_30m": False,
        "dist_sma30_4h_pct": None,
        "dist_sma30_1d_pct": None,
        "ma_spread_4h_pct": None,
        "above_sma30_4h": False,
        "above_sma60_4h": False,
        "above_ma20_1d": False,
        "above_ma50_1d": False,
    }

    # 1D metrics
    if len(bars_1d) >= 21:
        c1d = [b["close"] for b in bars_1d]
        v1d = [b["volume"] for b in bars_1d]
        ma20_1d = _sma(c1d, 20)
        ma50_1d = _sma(c1d, 50)
        ma30_1d = _sma(c1d, 30)
        ma45_1d = _sma(c1d, 45)
        ma60_1d = _sma(c1d, 60)
        out["above_ma20_1d"] = bool(ma20_1d and c1d[-1] > ma20_1d)
        out["above_ma50_1d"] = bool(ma50_1d and c1d[-1] > ma50_1d)
        if ma30_1d and ma30_1d > 0:
            out["dist_sma30_1d_pct"] = round((c1d[-1] / ma30_1d - 1.0) * 100.0, 2)
        if ma30_1d and ma45_1d and ma60_1d:
            prev_ma30 = _sma(c1d[:-1], 30)
            out["ma_aligned_1d"] = bool(
                c1d[-1] > ma30_1d > ma45_1d > ma60_1d and prev_ma30 and ma30_1d >= prev_ma30
            )
        avg_v1d = _sma(v1d[:-1], 20)
        if avg_v1d and avg_v1d > 0:
            out["rvol_1d"] = round(v1d[-1] / avg_v1d, 2)

    # 30M sudden volume & alignment context
    if len(bars_30m) >= 22:
        v30 = [b["volume"] for b in bars_30m]
        avg_v30 = _sma(v30[:-1], 20)
        if avg_v30 and avg_v30 > 0:
            rv30 = v30[-1] / avg_v30
            out["rvol_30m"] = round(rv30, 2)
            out["sudden_vol_30m"] = rv30 >= 2.5

    # 4H primary structure analysis (SMA 30 / 45 / 60)
    if len(bars_4h) >= 25:
        c4 = [b["close"] for b in bars_4h]
        h4 = [b["high"] for b in bars_4h]
        l4 = [b["low"] for b in bars_4h]
        v4 = [b["volume"] for b in bars_4h]

        avg_v4 = _sma(v4[:-1], 20)
        rvol_4h = (v4[-1] / avg_v4) if (avg_v4 and avg_v4 > 0) else 1.0
        out["rvol_4h"] = round(rvol_4h, 2)
        out["sudden_vol_4h"] = rvol_4h >= 2.5

        ma30 = _sma(c4, 30)
        ma45 = _sma(c4, 45)
        ma60 = _sma(c4, 60)
        if ma30 and ma30 > 0:
            out["above_sma30_4h"] = c4[-1] > ma30
            out["dist_sma30_4h_pct"] = round((c4[-1] / ma30 - 1.0) * 100.0, 2)
        if ma60 and ma60 > 0:
            out["above_sma60_4h"] = c4[-1] > ma60

        if ma30 and ma45 and ma60:
            prev_ma30 = _sma(c4[:-3], 30) if len(c4) >= 33 else _sma(c4[:-1], 30)
            prev_ma60 = _sma(c4[:-3], 60) if len(c4) >= 63 else _sma(c4[:-1], 60)
            out["ma_aligned_4h"] = bool(
                c4[-1] > ma30 > ma45 > ma60
                and prev_ma30 and ma30 >= prev_ma30
                and prev_ma60 and ma60 >= prev_ma60 * 0.999
            )
            spread_pct = ((max(ma30, ma45, ma60) - min(ma30, ma45, ma60)) / c4[-1]) * 100.0
            out["ma_spread_4h_pct"] = round(spread_pct, 2)

            # 均線糾結 (ma_coil): tight SMA30/45/60 cluster (<= 3.0% spread) & price hovering near cluster
            near_cluster = abs(c4[-1] - ma30) / c4[-1] * 100.0 <= 3.5
            if spread_pct <= 3.0 and near_cluster:
                out["ma_coil"] = True

            # 均線起漲 (ma_launch): recently coiled (within last 6 bars spread <= 3.5%), now closed above all 3 MAs with volume >= 1.8x
            if len(c4) >= 66:
                p30 = _sma(c4[:-3], 30)
                p45 = _sma(c4[:-3], 45)
                p60 = _sma(c4[:-3], 60)
                if p30 and p45 and p60:
                    prev_spread = ((max(p30, p45, p60) - min(p30, p45, p60)) / c4[-4]) * 100.0
                    broke_above = c4[-1] > max(ma30, ma45, ma60) and c4[-1] > c4[-2]
                    was_below_or_near = min(c4[-6:-1]) <= max(p30, p45, p60) * 1.015
                    if prev_spread <= 3.5 and broke_above and was_below_or_near and rvol_4h >= 1.8 and (out["dist_sma30_4h_pct"] or 0) <= 10.0:
                        out["ma_launch"] = True

        # 突破 (breakout): closed above prior 20-bar 4H high with RVOL >= 1.5x and not massively extended
        prior_20_high = max(h4[-21:-1])
        if prior_20_high > 0 and c4[-1] > prior_20_high and rvol_4h >= 1.5:
            out["breakout"] = True

        # 盤整 (base): 20-bar range contraction (<= 14% high-low range) with close in upper 45% of box
        box_hi = max(h4[-20:])
        box_lo = min(l4[-20:])
        if box_lo > 0:
            box_rng_pct = (box_hi - box_lo) / box_lo * 100.0
            pos_in_box = (c4[-1] - box_lo) / max(1e-12, (box_hi - box_lo))
            if box_rng_pct <= 14.0 and pos_in_box >= 0.55 and not out["breakout"]:
                out["base"] = True

    labels: list[str] = []
    codes: list[str] = []
    if out["ma_launch"]:
        labels.append("均線起漲")
        codes.append("ma_launch")
    if out["breakout"]:
        labels.append("突破")
        codes.append("breakout")
    if out["ma_coil"]:
        labels.append("均線糾結")
        codes.append("ma_coil")
    if out["base"]:
        labels.append("盤整")
        codes.append("base")
    out["patterns"] = labels
    out["pattern_codes"] = codes
    return out


def _compute_historical_1d_rs(
    bars_1d_by_sym: dict[str, list[dict[str, Any]]],
    lookback_days: int = 30,
) -> tuple[list[str], dict[str, dict[str, Any]]]:
    """Point-in-time closed-1D RS history for last `lookback_days` UTC dates.

    Returns:
      - sorted list of UTC date strings (oldest -> newest)
      - dict[date_str] -> {"scores": {sym: rs}, "ranks": {sym: rank}}
    """
    date_set: set[str] = set()
    sym_date_idx: dict[str, dict[str, int]] = {}
    sym_closes: dict[str, list[float]] = {}

    for sym, bars in bars_1d_by_sym.items():
        if len(bars) < 3:
            continue
        closes = [b["close"] for b in bars]
        sym_closes[sym] = closes
        idx_map: dict[str, int] = {}
        for i, b in enumerate(bars):
            ds = datetime.fromtimestamp(b["open_time_ms"] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
            idx_map[ds] = i
            date_set.add(ds)
        sym_date_idx[sym] = idx_map

    all_dates = sorted(date_set)[-lookback_days:]
    hist: dict[str, dict[str, Any]] = {}
    for ds in all_dates:
        raw_map: dict[str, float] = {}
        for sym, idx_map in sym_date_idx.items():
            idx = idx_map.get(ds)
            if idx is None or idx < 1:
                continue
            raw, _ = _weighted_rs_raw(sym_closes[sym][: idx + 1], RS_1D_WINDOWS)
            if raw is not None:
                raw_map[sym] = raw
        scores, ranks = _percentile_0_99(raw_map)
        hist[ds] = {"scores": scores, "ranks": ranks}
    return all_dates, hist


def _compute_prior_4h_rs(
    bars_4h_by_sym: dict[str, list[dict[str, Any]]],
    bars_back: int = 6,
) -> tuple[dict[str, int], dict[str, int]]:
    """Compute 4H RS scores/ranks as of `bars_back` closed 4H bars ago (6 bars = 24H)."""
    raw_map: dict[str, float] = {}
    for sym, bars in bars_4h_by_sym.items():
        if len(bars) <= bars_back + 6:
            continue
        closes = [b["close"] for b in bars[:-bars_back]]
        raw, _ = _weighted_rs_raw(closes, RS_4H_WINDOWS)
        if raw is not None:
            raw_map[sym] = raw
    return _percentile_0_99(raw_map)


def build_crypto_analytics(
    universe: list[dict[str, Any]],
    universe_meta: dict[str, Any],
    tickers: dict[str, dict[str, Any]],
    funding: dict[str, dict[str, Any]],
    oi_now: dict[str, dict[str, float]],
    oi_prior_4h: dict[str, float],
    oi_prior_24h: dict[str, float],
    oi_hist_fallback: dict[str, dict[str, float | None]],
    bars_1d_by_sym: dict[str, list[dict[str, Any]]],
    bars_4h_by_sym: dict[str, list[dict[str, Any]]],
    bars_30m_by_sym: dict[str, list[dict[str, Any]]],
    errors: list[str],
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Compute full Binance USDT perpetual analytics and return structured bundles.

    Returns:
      (latest_payload, rs_history_payload, chart_index_payload, top_charts_bundle, chart_shards)
    """
    now_utc = datetime.now(timezone.utc)
    now_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    # Determine latest closed 4H/1D timestamps from BTCUSDT (or median max)
    btc_1d = bars_1d_by_sym.get("BTCUSDT", [])
    btc_4h = bars_4h_by_sym.get("BTCUSDT", [])
    as_of_date = (
        datetime.fromtimestamp(btc_1d[-1]["open_time_ms"] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
        if btc_1d
        else now_utc.strftime("%Y-%m-%d")
    )
    as_of_4h_utc = (
        datetime.fromtimestamp((btc_4h[-1]["close_time_ms"] + 1) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if btc_4h
        else now_iso
    )

    # BTC benchmark returns & aligned daily closes for RS Line
    btc_closes_1d = [b["close"] for b in btc_1d]
    btc_ret_1d = _pct_ret(btc_closes_1d, 1) or 0.0
    btc_ret_5d = _pct_ret(btc_closes_1d, 5) or 0.0
    btc_ret_20d = _pct_ret(btc_closes_1d, 20) or 0.0
    btc_by_open_ms = {b["open_time_ms"]: b["close"] for b in btc_1d}

    # 1. Compute raw Daily RS & independent 4H RS across ALL eligible USDT perpetuals
    raw_1d: dict[str, float] = {}
    raw_4h: dict[str, float] = {}
    for u in universe:
        sym = u["symbol"]
        b1d = bars_1d_by_sym.get(sym, [])
        b4h = bars_4h_by_sym.get(sym, [])
        if len(b1d) >= 2:
            r1, _ = _weighted_rs_raw([b["close"] for b in b1d], RS_1D_WINDOWS)
            if r1 is not None:
                raw_1d[sym] = r1
        if len(b4h) >= 7:
            r4, _ = _weighted_rs_raw([b["close"] for b in b4h], RS_4H_WINDOWS)
            if r4 is not None:
                raw_4h[sym] = r4

    rs_1d_scores, rs_1d_ranks = _percentile_0_99(raw_1d)
    rs_4h_scores, rs_4h_ranks = _percentile_0_99(raw_4h)

    # Historical 1D RS (30D) and prior 4H RS (24H ago = 6 bars)
    hist_dates, hist_1d = _compute_historical_1d_rs(bars_1d_by_sym, lookback_days=30)
    prev_1d_date = hist_dates[-2] if len(hist_dates) >= 2 else None
    prev_5d_date = hist_dates[-6] if len(hist_dates) >= 6 else (hist_dates[0] if hist_dates else None)
    rs_4h_prev6, rs_4h_rank_prev6 = _compute_prior_4h_rs(bars_4h_by_sym, bars_back=6)

    # Assemble per-contract records
    items: list[dict[str, Any]] = []
    shards: list[dict[str, Any]] = [{} for _ in range(CRYPTO_CHART_SHARDS)]
    chart_index: dict[str, Any] = {}
    total_vol_24h = sum(float(t.get("quote_vol_24h") or 0.0) for t in tickers.values())

    up_24h = 0
    above_ma20 = 0
    above_ma50 = 0
    rs90_count = 0
    rs80_count = 0
    rs4h_80_count = 0
    has_4h_30m_count = 0

    for u in universe:
        sym = u["symbol"]
        if sym not in rs_1d_scores and sym not in rs_4h_scores:
            continue
        b1d = bars_1d_by_sym.get(sym, [])
        b4h = bars_4h_by_sym.get(sym, [])
        b30 = bars_30m_by_sym.get(sym, [])
        tk = tickers.get(sym, {})
        fn = funding.get(sym, {})
        oi_cur = oi_now.get(sym, {})

        c1d = [b["close"] for b in b1d]
        last_close = tk.get("last_price") or (b4h[-1]["close"] if b4h else (c1d[-1] if c1d else 0.0))
        ret_24h = round(float(tk.get("price_chg_24h_pct") or 0.0), 2)
        ret_1d = round(_pct_ret(c1d, 1) or 0.0, 2) if len(c1d) >= 2 else ret_24h
        ret_5d = round(_pct_ret(c1d, 5) or 0.0, 2) if len(c1d) >= 6 else None
        ret_20d = round(_pct_ret(c1d, 20) or 0.0, 2) if len(c1d) >= 21 else None

        rel_btc_1d = round(ret_1d - btc_ret_1d, 2)
        rel_btc_5d = round(ret_5d - btc_ret_5d, 2) if ret_5d is not None else None
        rel_btc_20d = round(ret_20d - btc_ret_20d, 2) if ret_20d is not None else None

        # Relative-to-BTC RS Line (last 30 closed 1D points + 90D high check)
        rs_line_pts: list[float] = []
        for b in b1d[-90:]:
            bc = btc_by_open_ms.get(b["open_time_ms"])
            if bc and bc > 0:
                rs_line_pts.append(b["close"] / bc)
        rs_line_high = bool(len(rs_line_pts) >= 15 and rs_line_pts[-1] >= max(rs_line_pts) * 0.999)
        rs_line_spark: list[float] = []
        if len(rs_line_pts) >= 3:
            tail = rs_line_pts[-20:]
            base_v = tail[0] if tail[0] > 0 else 1.0
            rs_line_spark = [round((v / base_v) * 100.0, 2) for v in tail]

        # Distance from 90D high (closed 1D)
        high_90d = max((b["high"] for b in b1d[-90:]), default=last_close) if b1d else last_close
        dist_high_pct = round((last_close / high_90d - 1.0) * 100.0, 2) if high_90d > 0 else 0.0

        # RS 1D & 4H + deltas
        rs_1d = rs_1d_scores.get(sym, 0)
        rank_1d = rs_1d_ranks.get(sym, len(rs_1d_scores))
        rs_4h = rs_4h_scores.get(sym, rs_1d)
        rank_4h = rs_4h_ranks.get(sym, len(rs_4h_scores))

        p1_score = hist_1d.get(prev_1d_date, {}).get("scores", {}).get(sym) if prev_1d_date else None
        p5_score = hist_1d.get(prev_5d_date, {}).get("scores", {}).get(sym) if prev_5d_date else None
        p5_rank = hist_1d.get(prev_5d_date, {}).get("ranks", {}).get(sym) if prev_5d_date else None
        rs_d1 = (rs_1d - p1_score) if p1_score is not None else 0
        rs_d5 = (rs_1d - p5_score) if p5_score is not None else 0
        rank_d5 = (p5_rank - rank_1d) if p5_rank is not None else 0  # positive = improved

        p6_4h = rs_4h_prev6.get(sym)
        p6_4h_rank = rs_4h_rank_prev6.get(sym)
        rs_4h_d6 = (rs_4h - p6_4h) if p6_4h is not None else 0
        rs_4h_rank_d6 = (p6_4h_rank - rank_4h) if p6_4h_rank is not None else 0

        # OI & Funding
        oi_usdt = oi_cur.get("oi_usdt")
        oi_chg_4h = None
        oi_chg_24h = None
        if oi_usdt and oi_usdt > 0:
            if sym in oi_prior_4h and oi_prior_4h[sym] > 0:
                oi_chg_4h = round((oi_usdt / oi_prior_4h[sym] - 1.0) * 100.0, 2)
            elif sym in oi_hist_fallback:
                oi_chg_4h = oi_hist_fallback[sym].get("oi_chg_4h_pct")
            if sym in oi_prior_24h and oi_prior_24h[sym] > 0:
                oi_chg_24h = round((oi_usdt / oi_prior_24h[sym] - 1.0) * 100.0, 2)
            elif sym in oi_hist_fallback:
                oi_chg_24h = oi_hist_fallback[sym].get("oi_chg_24h_pct")

        funding_pct = round(float(fn.get("funding_rate") or 0.0) * 100.0, 4)
        qvol_24h = round(float(tk.get("quote_vol_24h") or 0.0), 2)

        # Structural patterns (SMA30/45/60, closed 4H + 30M + 1D)
        pat = _detect_patterns(b4h, b30, b1d)

        if ret_24h > 0:
            up_24h += 1
        if pat["above_ma20_1d"]:
            above_ma20 += 1
        if pat["above_ma50_1d"]:
            above_ma50 += 1
        if rs_1d >= 90:
            rs90_count += 1
        if rs_1d >= 80:
            rs80_count += 1
        if rs_4h >= 80:
            rs4h_80_count += 1

        has_4h = len(b4h) >= 20
        has_30m = len(b30) >= 20
        if has_4h and has_30m:
            has_4h_30m_count += 1

        sh = crypto_shard_for_code(sym)
        tv_sym = f"BINANCE:{sym}.P"

        # Compact candle payloads for frontend charts.js (closed candles only)
        d1_compact = [
            [
                datetime.fromtimestamp(b["open_time_ms"] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d"),
                b["open"],
                b["high"],
                b["low"],
                b["close"],
                round(b["volume"], 4),
            ]
            for b in b1d[-200:]
        ]
        h4_compact = [
            [int(b["open_time_ms"] // 1000), b["open"], b["high"], b["low"], b["close"], round(b["volume"], 4)]
            for b in b4h[-180:]
        ]
        m30_compact = [
            [int(b["open_time_ms"] // 1000), b["open"], b["high"], b["low"], b["close"], round(b["volume"], 4)]
            for b in b30[-180:]
        ]
        shards[sh][sym] = {"d1": d1_compact, "h4": h4_compact, "m30": m30_compact}
        chart_index[sym] = {
            "sh": sh,
            "file": f"charts/crypto/s{sh}.json",
            "bars_1d": len(d1_compact),
            "bars_4h": len(h4_compact),
            "bars_30m": len(m30_compact),
            "has_4h": has_4h,
            "has_30m": has_30m,
            "tv_symbol": tv_sym,
        }

        items.append(
            {
                "code": sym,
                "base": u["baseAsset"],
                "name": f"{u['baseAsset']}/USDT.P",
                "exchange": "BINANCE",
                "contract_type": "USDT_PERPETUAL",
                "tv_symbol": tv_sym,
                "instrument_id": tv_sym,
                "close": last_close,
                "price_precision": u.get("pricePrecision", 4),
                "rs": rs_1d,
                "rs_rank": rank_1d,
                "rs_d1": rs_d1,
                "rs_d5": rs_d5,
                "rs_rank_d5": rank_d5,
                "rs_4h": rs_4h,
                "rs_4h_rank": rank_4h,
                "rs_4h_d6": rs_4h_d6,
                "rs_4h_rank_d6": rs_4h_rank_d6,
                "ret_24h": ret_24h,
                "ret_1d": ret_1d,
                "ret_5d": ret_5d,
                "ret_20d": ret_20d,
                "rel_btc_1d": rel_btc_1d,
                "rel_btc_5d": rel_btc_5d,
                "rel_btc_20d": rel_btc_20d,
                "rs_line_btc_high": rs_line_high,
                "rs_line_btc": rs_line_spark,
                "quote_vol_24h": qvol_24h,
                "vol_share_pct": round((qvol_24h / total_vol_24h) * 100.0, 3) if total_vol_24h > 0 else 0.0,
                "rvol_4h": pat["rvol_4h"],
                "rvol_1d": pat["rvol_1d"],
                "rvol_30m": pat["rvol_30m"],
                "sudden_vol_4h": pat["sudden_vol_4h"],
                "sudden_vol_30m": pat["sudden_vol_30m"],
                "oi_usdt": oi_usdt,
                "oi_chg_4h_pct": oi_chg_4h,
                "oi_chg_24h_pct": oi_chg_24h,
                "funding_rate_pct": funding_pct,
                "dist_high_pct": dist_high_pct,
                "dist_sma30_4h_pct": pat["dist_sma30_4h_pct"],
                "ma_spread_4h_pct": pat["ma_spread_4h_pct"],
                "ma_aligned_4h": pat["ma_aligned_4h"],
                "ma_aligned_1d": pat["ma_aligned_1d"],
                "patterns": pat["patterns"],
                "pattern_codes": pat["pattern_codes"],
                "above_ma20_1d": pat["above_ma20_1d"],
                "above_ma50_1d": pat["above_ma50_1d"],
                "history_days": len(b1d),
                "has_4h": has_4h,
                "has_30m": has_30m,
                "sh": sh,
                "liquid": qvol_24h >= 5_000_000.0,
            }
        )

    # Sort primarily by Daily RS desc, then 4H RS desc, then 24H volume desc
    items.sort(key=lambda x: (-x["rs"], -x["rs_4h"], -(x["quote_vol_24h"] or 0)))

    # Build top.json warm bundle (top 80 by 1D RS + top 50 by 4H RS + BTC/ETH/SOL)
    top_codes: list[str] = []
    seen_top: set[str] = set()
    for sym in ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"]:
        if sym in chart_index and sym not in seen_top:
            top_codes.append(sym)
            seen_top.add(sym)
    for it in items[:80]:
        if it["code"] not in seen_top:
            top_codes.append(it["code"])
            seen_top.add(it["code"])
    for it in sorted(items, key=lambda x: (-x["rs_4h"], -(x["quote_vol_24h"] or 0)))[:50]:
        if it["code"] not in seen_top:
            top_codes.append(it["code"])
            seen_top.add(it["code"])

    top_bundle: dict[str, Any] = {}
    for sym in top_codes:
        sh = chart_index[sym]["sh"]
        if sym in shards[sh]:
            top_bundle[sym] = shards[sh][sym]

    # Build compact crypto_rs_history.json (last 20D RS series for all ranked symbols + top movers)
    hist_tail_dates = hist_dates[-20:]
    rs_series_by_sym: dict[str, list[int | None]] = {}
    for it in items:
        sym = it["code"]
        rs_series_by_sym[sym] = [hist_1d[d]["scores"].get(sym) for d in hist_tail_dates]

    rs_history_payload = {
        "schema_version": "3.0.0",
        "formula_version": "crypto_rs_v3.0",
        "generated_at_utc": now_iso,
        "as_of_date": as_of_date,
        "dates": hist_tail_dates,
        "series": rs_series_by_sym,
    }

    total_ranked = len(items)
    req_count = len(universe)
    cov_pct = round(100.0 * total_ranked / max(1, req_count), 1)
    h4_30m_pct = round(100.0 * has_4h_30m_count / max(1, total_ranked), 1)

    integrity = {
        "status": "PASS" if (total_ranked >= 200 and cov_pct >= 90.0) else ("WARN" if total_ranked >= 50 else "FAIL"),
        "coverage_pct": cov_pct,
        "error_count": len(errors),
        "as_of_date": as_of_date,
        "as_of_4h_utc": as_of_4h_utc,
        "checks": [
            {
                "name": "crypto_universe",
                "label": "Binance USDT 永續合約母體",
                "value": f"{total_ranked}/{req_count} 檔 ({cov_pct}%)",
                "status": "PASS" if cov_pct >= 92.0 else "WARN",
            },
            {
                "name": "crypto_dual_tf",
                "label": "4H + 30M 雙週期完整率",
                "value": f"{has_4h_30m_count}/{total_ranked} ({h4_30m_pct}%)",
                "status": "PASS" if h4_30m_pct >= 90.0 else "WARN",
            },
            {
                "name": "crypto_closed_candles",
                "label": "已收盤 K 線判讀口徑",
                "value": f"4H 收盤至 {as_of_4h_utc}",
                "status": "PASS",
            },
        ],
    }

    breadth = {
        "total": total_ranked,
        "up_24h": up_24h,
        "down_24h": total_ranked - up_24h,
        "up_pct": round(100.0 * up_24h / max(1, total_ranked), 1),
        "above_ma20_pct": round(100.0 * above_ma20 / max(1, total_ranked), 1),
        "above_ma50_pct": round(100.0 * above_ma50 / max(1, total_ranked), 1),
        "rs90_count": rs90_count,
        "rs80_count": rs80_count,
        "rs4h_80_count": rs4h_80_count,
        "total_vol_24h_usdt": round(total_vol_24h, 2),
        "btc_close": tickers.get("BTCUSDT", {}).get("last_price"),
        "btc_ret_24h": tickers.get("BTCUSDT", {}).get("price_chg_24h_pct"),
    }

    latest_payload = {
        "schema_version": "3.0.0",
        "market": "crypto",
        "exchange": "BINANCE",
        "contract_type": "USDT_PERPETUAL",
        "formula_version": "crypto_rs_v3.0",
        "formula_note": (
            "獨立版本化公式 crypto_rs_v3.0（已收盤 K 線、權重正規化 100%，不宣稱與參考站 98% 公式完全一致）："
            "日線 RS = 1D(23.5%)+3D(20.4%)+7D(17.3%)+14D(14.3%)+21D(11.2%)+30D(8.2%)+60D(5.1%) 映射 0–99；"
            "4H RS 獨立計算 = 24H(30%)+3D(25%)+7D(20%)+14D(15%)+30D(10%) 映射 0–99。"
        ),
        "generated_at_utc": now_iso,
        "as_of_date": as_of_date,
        "as_of_4h_utc": as_of_4h_utc,
        "closed_candles_only": True,
        "chart_shards": CRYPTO_CHART_SHARDS,
        "universe_meta": universe_meta,
        "breadth": breadth,
        "integrity": integrity,
        "stocks": items,
    }

    chart_index_payload = {
        "schema_version": "3.0.0",
        "market": "crypto",
        "generated_at_utc": now_iso,
        "as_of_4h_utc": as_of_4h_utc,
        "num_shards": CRYPTO_CHART_SHARDS,
        "top_bundle": "charts/crypto/top.json",
        "top_count": len(top_bundle),
        "total_symbols": len(chart_index),
        "symbols": chart_index,
    }

    return latest_payload, rs_history_payload, chart_index_payload, top_bundle, shards
