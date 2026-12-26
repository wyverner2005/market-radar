"""Market Radar V1.0 — Quantitative Metrics, Rotation Models & Integrity Engine.

All calculations are 100% deterministic Python (zero LLM calls).
Point-in-Time design: given cutoff date `as_of_date`, NO data after `as_of_date`
is ever accessed, guaranteeing zero lookahead bias for Market Replay.
"""

from __future__ import annotations

import math
import statistics
from bisect import bisect_right
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

from .taxonomy import memberships_as_of


def _pct(new: float | None, old: float | None) -> float | None:
    if new is None or old is None or old <= 0:
        return None
    return round(100.0 * (new / old - 1.0), 2)


def _sma(vals: list[float], n: int) -> float | None:
    if len(vals) < n or n <= 0:
        return None
    return sum(vals[-n:]) / n


def _ema_series(vals: list[float], span: int) -> list[float]:
    if not vals:
        return []
    k = 2.0 / (span + 1.0)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(v * k + out[-1] * (1.0 - k))
    return out


def _percentile_ranks(raw_scores: dict[str, float]) -> dict[str, int]:
    """Convert raw RS scores into integer 1-99 percentile ranks (Minervini style)."""
    items = sorted(raw_scores.items(), key=lambda kv: kv[1])
    n = len(items)
    if n == 0:
        return {}
    if n == 1:
        return {items[0][0]: 50}
    out: dict[str, int] = {}
    for idx, (sym, _) in enumerate(items):
        pct = int(round(1 + 98.0 * idx / (n - 1)))
        out[sym] = max(1, min(99, pct))
    return out


def compute_rs_raw_at(adj_closes: list[float], idx: int) -> tuple[float | None, dict[str, float | None]]:
    """Compute Minervini 4-quarter weighted raw RS at bar index `idx`.

    Formula (compatible with Taiwan-RS-ranking):
        RS_raw = Q1*0.50 + Q2*0.25 + Q3*0.15 + Q4*0.10
    where Q1 is the most recent 63 trading days, Q2 is 63..126d ago, etc.
    If a stock has < 252 bars (e.g. newer listing) but >= 63 bars, re-normalizes
    available quarters and flags `partial_history=True`.
    """
    if idx < 20 or idx >= len(adj_closes):
        return None, {}
    c0 = adj_closes[idx]
    if not c0 or c0 <= 0:
        return None, {}

    def q_ret(end_i: int, start_i: int) -> float | None:
        if start_i < 0 or end_i < 0:
            return None
        p_end, p_start = adj_closes[end_i], adj_closes[start_i]
        if p_start and p_start > 0 and p_end and p_end > 0:
            return 100.0 * (p_end / p_start - 1.0)
        return None

    q1 = q_ret(idx, idx - 63) if idx >= 63 else q_ret(idx, 0)
    q2 = q_ret(idx - 63, idx - 126) if idx >= 126 else None
    q3 = q_ret(idx - 126, idx - 189) if idx >= 189 else None
    q4 = q_ret(idx - 189, idx - 252) if idx >= 252 else None

    weights = [(q1, 0.50), (q2, 0.25), (q3, 0.15), (q4, 0.10)]
    valid = [(val, w) for val, w in weights if val is not None]
    if not valid:
        return None, {}
    w_sum = sum(w for _, w in valid)
    rs_raw = sum(val * (w / w_sum) for val, w in valid)
    return round(rs_raw, 3), {
        "q1": round(q1, 2) if q1 is not None else None,
        "q2": round(q2, 2) if q2 is not None else None,
        "q3": round(q3, 2) if q3 is not None else None,
        "q4": round(q4, 2) if q4 is not None else None,
    }


def compute_custom_rrg(
    sector_series: list[float],
    bench_series: list[float],
    lookback: int = 60,
    mom_period: int = 10,
    trail_len: int = 15,
) -> list[dict[str, float]]:
    """Custom Relative Rotation Quadrant model (explicitly non-JdK RRG)."""
    n = min(len(sector_series), len(bench_series))
    if n < max(lookback, 25):
        return []
    ratios = []
    for s, b in zip(sector_series[-n:], bench_series[-n:]):
        if s > 0 and b > 0:
            ratios.append(math.log(s / b))
        else:
            ratios.append(ratios[-1] if ratios else 0.0)

    ema_r = _ema_series(ratios, 10)
    rs_ratio: list[float] = []
    for i in range(len(ema_r)):
        start = max(0, i - lookback + 1)
        win = ratios[start : i + 1]
        if len(win) < 10:
            rs_ratio.append(100.0)
            continue
        mu = sum(win) / len(win)
        var = sum((x - mu) ** 2 for x in win) / len(win)
        sd = math.sqrt(var) if var > 1e-12 else 1e-6
        z = max(-3.0, min(3.0, (ema_r[i] - mu) / sd))
        rs_ratio.append(100.0 + 10.0 * z)

    deltas: list[float] = [0.0] * len(rs_ratio)
    for i in range(mom_period, len(rs_ratio)):
        deltas[i] = rs_ratio[i] - rs_ratio[i - mom_period]

    rs_mom: list[float] = []
    for i in range(len(deltas)):
        start = max(mom_period, i - lookback + 1)
        win = deltas[start : i + 1]
        if len(win) < 10:
            rs_mom.append(100.0)
            continue
        mu = sum(win) / len(win)
        var = sum((x - mu) ** 2 for x in win) / len(win)
        sd = math.sqrt(var) if var > 1e-12 else 1e-6
        z = max(-3.0, min(3.0, (deltas[i] - mu) / sd))
        rs_mom.append(100.0 + 10.0 * z)

    points = []
    for i in range(max(0, len(rs_ratio) - trail_len), len(rs_ratio)):
        points.append({"ratio": round(rs_ratio[i], 2), "momentum": round(rs_mom[i], 2)})
    return points


def classify_quadrant(ratio: float, momentum: float) -> str:
    if ratio >= 100 and momentum >= 100:
        return "Leading"
    if ratio >= 100 and momentum < 100:
        return "Weakening"
    if ratio < 100 and momentum >= 100:
        return "Improving"
    return "Lagging"


def classify_migration_state(
    rank_history: list[int],
    total_sectors: int,
    turnover_delta_5d: float,
) -> str:
    """Deterministic rank migration state classifier."""
    if not rank_history or total_sectors < 3:
        return "區間整理"
    curr = rank_history[-1]
    top20 = max(1, math.ceil(total_sectors * 0.25))
    top30 = max(2, math.ceil(total_sectors * 0.35))
    bot30 = max(1, total_sectors - math.floor(total_sectors * 0.25))
    mid = math.ceil(total_sectors * 0.5)

    win20 = rank_history[-20:] if len(rank_history) >= 20 else rank_history
    r5_ago = rank_history[-6] if len(rank_history) >= 6 else rank_history[0]
    r20_ago = win20[0]
    imp5 = r5_ago - curr
    jump_thr = max(2, math.ceil(total_sectors * 0.20))

    top20_days = sum(1 for r in win20 if r <= top20)
    if curr <= top20 and top20_days >= int(len(win20) * 0.70):
        return "持續領先"
    if r20_ago >= mid and curr <= top30 and turnover_delta_5d >= -0.2:
        return "新興強勢"
    if imp5 >= jump_thr:
        return "加速轉強"
    if r20_ago <= top20 and (curr - r5_ago) >= max(2, math.ceil(total_sectors * 0.18)):
        return "強勢轉弱"
    if curr >= bot30 and sum(1 for r in win20 if r >= bot30) >= int(len(win20) * 0.65):
        return "持續落後"
    return "區間整理"


def classify_sample_tier(count: int) -> tuple[str, str, bool]:
    """Return (sample_tier, zh_label, main_rank_eligible) per V2.1 credibility standard."""
    if count >= 15:
        return "sufficient", "樣本充足", True
    if count >= 8:
        return "standard", "一般", True
    if count >= 5:
        return "small", "小型族群", True
    return "insufficient", "樣本不足", False


def compute_diffusion_score(
    avg_rs: float,
    median_rs: float,
    rs70_pct: float,
    gt20_pct: float,
    adv5d_pct: float,
) -> tuple[float, float, bool]:
    """Strength-gated Momentum Diffusion Score (0-100).

    Prevents uniformly weak concepts (low avg & median RS) from scoring high purely due
    to mean/median proximity, and penalizes single-stock-skewed averages (mean >> median).

    Returns: (diffusion_score, breadth_skew, single_stock_driven)
    """
    breadth_skew = round(avg_rs - median_rs, 1)
    single_stock_driven = (breadth_skew >= 12.0 and rs70_pct < 35.0) or (
        avg_rs >= 55.0 and median_rs < 42.0 and rs70_pct < 30.0
    )

    median_strength = max(0.0, min(100.0, (median_rs - 35.0) / 50.0 * 100.0))
    skew_penalty = max(0.0, breadth_skew - 8.0) * 1.5

    raw = (
        rs70_pct * 0.35
        + gt20_pct * 0.25
        + median_strength * 0.25
        + adv5d_pct * 0.15
        - skew_penalty
    )
    if median_rs < 45.0:
        gate = (max(0.0, median_rs) / 45.0) ** 1.5
        raw *= gate
    score = round(max(0.0, min(100.0, raw)), 1)
    return score, breadth_skew, single_stock_driven


def compute_early_rotation_score(
    *,
    count: int,
    avg_rs: float,
    median_rs: float,
    rs_delta_5d: float,
    median_rs_delta_5d: float,
    rank_delta_5d: int,
    rs80_pct_delta_5d: float,
    rs70_pct_delta_5d: float,
    gt20_pct_delta_5d: float,
    turnover_delta_5d: float,
    diffusion_delta_5d: float,
    improving_5d_count: int,
    single_stock_driven: bool,
) -> tuple[float, list[str], bool]:
    """Multi-factor weighted Early Rotation (族群萌芽) score (0-100).

    Detects themes not yet at the very top of the leaderboard whose internal members are
    broadly turning stronger together, without brittle all-or-nothing AND thresholds.
    """
    reasons: list[str] = []
    if count < 5 or single_stock_driven or avg_rs < 45.0 or avg_rs > 80.0 or median_rs < 42.0:
        return 0.0, reasons, False

    # Require genuine multi-stock participation (>=2 members improving or >=25% of group)
    min_sync = max(2, math.ceil(count * 0.25))
    if improving_5d_count < min_sync:
        return 0.0, reasons, False

    s_rs5 = max(0.0, min(1.0, rs_delta_5d / 10.0)) * 25.0
    s_rk5 = max(0.0, min(1.0, rank_delta_5d / 8.0)) * 20.0
    s_rs80 = max(0.0, min(1.0, max(rs80_pct_delta_5d, rs70_pct_delta_5d * 0.7) / 15.0)) * 15.0
    s_gt20 = max(0.0, min(1.0, gt20_pct_delta_5d / 20.0)) * 15.0
    s_turn = max(0.0, min(1.0, turnover_delta_5d / 0.40)) * 10.0
    s_diff = max(0.0, min(1.0, diffusion_delta_5d / 10.0)) * 10.0 + (5.0 if median_rs_delta_5d >= 4.0 else 0.0)

    total = round(min(100.0, s_rs5 + s_rk5 + s_rs80 + s_gt20 + s_turn + s_diff), 1)

    if rs_delta_5d >= 4.0:
        reasons.append(f"5D RS {rs_delta_5d:+.1f}")
    if rank_delta_5d >= 3:
        reasons.append(f"5D 排名 +{rank_delta_5d}")
    if rs80_pct_delta_5d >= 5.0:
        reasons.append(f"RS≥80 占比 +{rs80_pct_delta_5d:.1f}pp")
    if gt20_pct_delta_5d >= 8.0:
        reasons.append(f">20MA +{gt20_pct_delta_5d:.1f}pp")
    if turnover_delta_5d >= 0.08:
        reasons.append(f"成交額占比 +{turnover_delta_5d:.2f}pp")
    if diffusion_delta_5d >= 4.0:
        reasons.append(f"擴散度 +{diffusion_delta_5d:.1f}")

    # Must show real 5D upward inflection (RS +4 or rank +3) and composite score >= 48
    qualified = total >= 48.0 and (rs_delta_5d >= 4.0 or rank_delta_5d >= 3) and len(reasons) >= 2
    return total, reasons, qualified


def classify_concept_state(
    rank_history: list[int],
    avg_rs: float,
    rs_delta_5d: float,
    rs_delta_20d: float,
    total_concepts: int,
    early_qualified: bool = False,
) -> str:
    """Deterministic L3/L4 concept rotation state classifier (with Early Rotation)."""
    if not rank_history or total_concepts < 4:
        return "區間整理"
    curr = rank_history[-1]
    top20 = max(3, math.ceil(total_concepts * 0.20))
    top35 = max(5, math.ceil(total_concepts * 0.35))
    bot25 = max(1, total_concepts - math.floor(total_concepts * 0.25))
    mid = math.ceil(total_concepts * 0.50)

    win20 = rank_history[-20:] if len(rank_history) >= 20 else rank_history
    r5_ago = rank_history[-6] if len(rank_history) >= 6 else rank_history[0]
    r20_ago = win20[0]
    imp5 = r5_ago - curr
    imp20 = r20_ago - curr

    if curr <= top20 and avg_rs >= 62.0 and rs_delta_5d >= -3.5 and sum(1 for r in win20 if r <= top20 + 4) >= int(len(win20) * 0.60):
        return "持續領先"
    # Early Rotation: mid/lower pack starting broad internal inflection before becoming consensus top-15%
    if early_qualified and curr > max(3, math.ceil(total_concepts * 0.15)):
        return "族群萌芽"
    if (r20_ago >= mid and curr <= top35 and rs_delta_20d >= 4.0) or (imp20 >= max(6, math.ceil(total_concepts * 0.12)) and avg_rs >= 55.0):
        return "新興強勢"
    if rs_delta_5d >= 3.0 or imp5 >= max(5, math.ceil(total_concepts * 0.10)):
        return "動能加速"
    if (min(win20) <= top35) and (imp5 <= -max(4, math.ceil(total_concepts * 0.08)) or rs_delta_5d <= -3.5):
        return "強勢轉弱"
    if curr >= bot25 and avg_rs < 46.0:
        return "持續落後"
    return "區間整理"


def generate_rotation_highlights(summaries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deterministic Python rule engine generating 3-5 concrete daily rotation bullets (0 LLM)."""
    eligible = [c for c in summaries if c.get("main_rank_eligible")]
    if not eligible:
        return []
    highlights: list[dict[str, Any]] = []
    used_ids: set[str] = set()

    def _add(direction: str, tag: str, c: dict[str, Any], detail: str) -> None:
        if c["concept_id"] in used_ids or len(highlights) >= 5:
            return
        used_ids.add(c["concept_id"])
        highlights.append({
            "direction": direction,
            "tag": tag,
            "concept_id": c["concept_id"],
            "name": c["name"],
            "category": c["category"],
            "summary": detail,
            "avg_rs": c["avg_rs"],
            "rs_delta_5d": c["rs_delta_5d"],
            "rank": c["rank"],
            "rank_delta_5d": c["rank_delta_5d"],
        })

    # 1. Top Early Rotation (族群萌芽)
    earlies = sorted(
        [c for c in eligible if c["state"] == "族群萌芽"],
        key=lambda x: (x["early_rotation_score"], x["rs_delta_5d"]),
        reverse=True,
    )
    for c in earlies[:2]:
        r_prev = (c["rank"] or 0) + (c["rank_delta_5d"] or 0)
        parts = []
        if c["rank_delta_5d"] >= 3:
            parts.append(f"5日排名 {r_prev}→{c['rank']}")
        parts.append(f"5D RS {c['rs_delta_5d']:+.1f}")
        if c.get("gt20_pct_delta_5d", 0) >= 6:
            parts.append(f">20MA +{c['gt20_pct_delta_5d']:.0f}pp")
        elif c.get("rs80_pct_delta_5d", 0) >= 4:
            parts.append(f"RS≥80 占比 +{c['rs80_pct_delta_5d']:.0f}pp")
        parts.append(f"擴散度 {c['diffusion_score']:.0f}")
        _add("up", "族群萌芽", c, "，".join(parts))

    # 2. Strongest 5D Momentum / Emerging breakout
    movers = sorted(
        [c for c in eligible if c["concept_id"] not in used_ids and c["state"] in ("新興強勢", "動能加速") and not c.get("single_stock_driven")],
        key=lambda x: (x["rs_delta_5d"] * 1.5 + x["rank_delta_5d"] + x["breakout_count"] * 2),
        reverse=True,
    )
    for c in movers[:2]:
        r_prev = (c["rank"] or 0) + (c["rank_delta_5d"] or 0)
        parts = [f"近5日 RS {c['rs_delta_5d']:+.1f}"]
        if c["rank_delta_5d"] >= 2:
            parts.append(f"排名 {r_prev}→{c['rank']}")
        if c["breakout_count"] >= 2:
            parts.append(f"突破 {c['breakout_count']} 檔")
        if c.get("turnover_delta_5d", 0) >= 0.15:
            parts.append(f"成交額占比 +{c['turnover_delta_5d']:.2f}pp")
        _add("up", c["state"], c, "，".join(parts))

    # 3. Top Leading consensus with highest diffusion
    leaders = sorted(
        [c for c in eligible if c["concept_id"] not in used_ids and c["state"] == "持續領先"],
        key=lambda x: (x["avg_rs"], x["diffusion_score"]),
        reverse=True,
    )
    if leaders and len(highlights) < 4:
        c = leaders[0]
        _add(
            "up",
            "持續領先",
            c,
            f"平均 RS {c['avg_rs']:.1f}（#1～#{c['rank']}），RS≥80 占 {c['rs80_pct']:.0f}%，突破 {c['breakout_count']} 檔",
        )

    # 4. Notable Weakening (↓)
    weak = sorted(
        [c for c in eligible if c["concept_id"] not in used_ids and (c["state"] == "強勢轉弱" or c["rs_delta_5d"] <= -4.0)],
        key=lambda x: (x["rs_delta_5d"], x["rank_delta_5d"]),
    )
    if weak:
        c = weak[0]
        r_prev = (c["rank"] or 0) + (c["rank_delta_5d"] or 0)
        parts = []
        if c["rank_delta_5d"] <= -2:
            parts.append(f"5日排名 {r_prev}→{c['rank']}")
        parts.append(f"5D RS {c['rs_delta_5d']:+.1f}")
        if c.get("rs80_pct_delta_5d", 0) <= -4:
            parts.append(f"強勢股占比 {c['rs80_pct_delta_5d']:+.0f}pp")
        elif c.get("gt20_pct_delta_5d", 0) <= -6:
            parts.append(f">20MA {c['gt20_pct_delta_5d']:+.0f}pp")
        _add("down", "強勢轉弱", c, "，".join(parts))

    return highlights[:5]


def compute_concept_analytics(
    market: str,
    concepts_def: list[dict[str, Any]],
    concept_memberships: list[dict[str, Any]],
    stock_series: dict[str, dict[str, Any]],
    rs_by_date: dict[str, dict[str, int]],
    replay_dates: list[str],
    stocks_by_code: dict[str, dict[str, Any]],
    candidate_memberships: list[dict[str, Any]] | None = None,
) -> tuple[dict[str, Any], dict[str, list[dict[str, Any]]], dict[str, list[str]]]:
    """Compute 60D Point-in-Time L3/L4 Concept Rotation metrics, fixed diffusion, Early Rotation, sparklines, and highlights."""
    if not concepts_def or not replay_dates:
        return {
            "concepts": [],
            "highlights": [],
            "matrix": {"dates": [], "concept_ids": [], "avg_rs": {}, "rank": {}, "ret_1d": {}},
        }, {}, {}

    d_min, d_max = replay_dates[0], replay_dates[-1]
    split_dates: set[str] = set()
    for m in concept_memberships:
        ef = m.get("effective_from") or "2020-01-01"
        et = m.get("effective_to")
        if d_min < ef <= d_max:
            split_dates.add(ef)
        if et and d_min <= et < d_max:
            split_dates.add(et)

    cached_pit: tuple[dict[str, list[dict[str, Any]]], dict[str, list[str]]] | None = None
    last_pit_date = ""

    def _get_pit(d: str) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[str]]]:
        nonlocal cached_pit, last_pit_date
        if cached_pit is None or any(last_pit_date < sd <= d for sd in split_dates):
            cached_pit = memberships_as_of(concept_memberships, d)
            last_pit_date = d
        return cached_pit

    mkt_turnover_by_date: dict[str, float] = {}
    for d in replay_dates:
        tot = 0.0
        for ss in stock_series.values():
            idx = ss["d_to_idx"].get(d)
            if idx is not None:
                tot += ss["turnovers"][idx]
        mkt_turnover_by_date[d] = tot or 1.0

    concept_meta = {c["concept_id"]: c for c in concepts_def}
    daily_hist: dict[str, list[dict[str, Any]]] = defaultdict(list)
    replay_top_concepts: dict[str, list[dict[str, Any]]] = {}

    for d_idx, d in enumerate(replay_dates):
        by_cid, _ = _get_pit(d)
        day_rs = rs_by_date.get(d, {})
        prev5_date = replay_dates[max(0, d_idx - 5)]
        prev5_rs = rs_by_date.get(prev5_date, {})
        tot_t = mkt_turnover_by_date[d]
        day_stats: dict[str, dict[str, Any]] = {}

        for cid, cdef in concept_meta.items():
            mems = by_cid.get(cid, [])
            rs_vals: list[int] = []
            r1_vals: list[float] = []
            r5_vals: list[float] = []
            r20_vals: list[float] = []
            c_turn = 0.0
            adv = adv5 = imp5_rs = gt20 = gt50 = rs70 = rs80 = rs90 = cnt = 0

            for m in mems:
                code = m["code"]
                ss = stock_series.get(code)
                if ss is None:
                    continue
                idx = ss["d_to_idx"].get(d)
                if idx is None:
                    pos = bisect_right(ss["dates"], d) - 1
                    if pos < 0:
                        continue
                    idx = pos
                adj = ss["adj"]
                pa = ss["pref_adj"]
                c_now = adj[idx]
                r1 = _pct(c_now, adj[idx - 1]) if idx >= 1 else None
                r5 = _pct(c_now, adj[idx - 5]) if idx >= 5 else None
                r20 = _pct(c_now, adj[idx - 20]) if idx >= 20 else None
                t_val = ss["turnovers"][idx] if ss["dates"][idx] == d else 0.0
                c_turn += t_val
                cnt += 1
                if r1 is not None:
                    r1_vals.append(r1)
                    if r1 > 0:
                        adv += 1
                if r5 is not None:
                    r5_vals.append(r5)
                    if r5 > 0:
                        adv5 += 1
                if r20 is not None:
                    r20_vals.append(r20)
                if idx >= 19 and c_now > (pa[idx + 1] - pa[idx - 19]) / 20.0:
                    gt20 += 1
                if idx >= 49 and c_now > (pa[idx + 1] - pa[idx - 49]) / 50.0:
                    gt50 += 1
                rv = day_rs.get(code)
                if rv is not None:
                    rs_vals.append(rv)
                    if rv >= 70:
                        rs70 += 1
                    if rv >= 80:
                        rs80 += 1
                    if rv >= 90:
                        rs90 += 1
                    pv = prev5_rs.get(code)
                    if pv is not None and (rv - pv) >= 5:
                        imp5_rs += 1

            if cnt < 2:
                continue
            avg_rs = round(statistics.mean(rs_vals), 1) if rs_vals else 50.0
            med_rs = round(statistics.median(rs_vals), 1) if rs_vals else 50.0
            rs70_pct = round(100.0 * rs70 / cnt, 1)
            rs80_pct = round(100.0 * rs80 / cnt, 1)
            rs90_pct = round(100.0 * rs90 / cnt, 1)
            gt20_pct = round(100.0 * gt20 / cnt, 1)
            gt50_pct = round(100.0 * gt50 / cnt, 1)
            adv_pct = round(100.0 * adv / cnt, 1)
            adv5_pct = round(100.0 * adv5 / cnt, 1)

            diffusion, breadth_skew, single_driven = compute_diffusion_score(
                avg_rs, med_rs, rs70_pct, gt20_pct, adv5_pct
            )
            _, _, main_eligible = classify_sample_tier(cnt)

            day_stats[cid] = {
                "date": d,
                "count": cnt,
                "main_eligible": main_eligible,
                "avg_rs": avg_rs,
                "median_rs": med_rs,
                "ret_1d": round(statistics.mean(r1_vals), 2) if r1_vals else 0.0,
                "ret_5d": round(statistics.mean(r5_vals), 2) if r5_vals else 0.0,
                "ret_20d": round(statistics.mean(r20_vals), 2) if r20_vals else 0.0,
                "rs70_pct": rs70_pct,
                "rs80_pct": rs80_pct,
                "rs90_pct": rs90_pct,
                "gt20_pct": gt20_pct,
                "gt50_pct": gt50_pct,
                "adv_pct": adv_pct,
                "adv5_pct": adv5_pct,
                "improving_5d_count": imp5_rs,
                "turnover_share": round(100.0 * c_turn / tot_t, 2),
                "diffusion_score": diffusion,
                "breadth_skew": breadth_skew,
                "single_stock_driven": single_driven,
            }

        # Rank ONLY main-eligible (>=5 members) concepts in primary leaderboard; <5 placed after with rank=None
        main_cids = sorted(
            [c for c in day_stats if day_stats[c]["main_eligible"]],
            key=lambda c: (day_stats[c]["avg_rs"], day_stats[c]["diffusion_score"], day_stats[c]["ret_20d"]),
            reverse=True,
        )
        small_cids = sorted(
            [c for c in day_stats if not day_stats[c]["main_eligible"]],
            key=lambda c: (day_stats[c]["avg_rs"], day_stats[c]["diffusion_score"]),
            reverse=True,
        )
        for rk, cid in enumerate(main_cids, start=1):
            day_stats[cid]["rank"] = rk
            daily_hist[cid].append(day_stats[cid])
        for idx_s, cid in enumerate(small_cids, start=1):
            day_stats[cid]["rank"] = len(main_cids) + idx_s
            daily_hist[cid].append(day_stats[cid])

        replay_top_concepts[d] = [
            {
                "rank": day_stats[cid]["rank"],
                "concept_id": cid,
                "name": concept_meta[cid]["name"],
                "category": concept_meta[cid]["category"],
                "count": day_stats[cid]["count"],
                "avg_rs": day_stats[cid]["avg_rs"],
                "median_rs": day_stats[cid]["median_rs"],
                "diffusion_score": day_stats[cid]["diffusion_score"],
                "ret_1d": day_stats[cid]["ret_1d"],
                "ret_20d": day_stats[cid]["ret_20d"],
            }
            for cid in main_cids[:10]
        ]

    as_of = replay_dates[-1]
    latest_by_cid, latest_by_code = memberships_as_of(concept_memberships, as_of)
    cand_count_by_cid: dict[str, int] = defaultdict(int)
    for cm in (candidate_memberships or []):
        cand_count_by_cid[cm["concept_id"]] += 1

    rel_order = {"CORE": 0, "PRIMARY": 1, "SECONDARY": 2}
    rel_lookup = {
        (m["code"], m["concept_id"]): rel_order.get(m.get("tier") or m.get("relevance", "PRIMARY"), 1)
        for m in concept_memberships
        if not m.get("effective_to")
    }
    stock_concepts_map: dict[str, list[str]] = {}
    for code, cids in latest_by_code.items():
        stock_concepts_map[code] = sorted(cids, key=lambda cid: rel_lookup.get((code, cid), 1))

    active_cids = [cid for cid in concept_meta if daily_hist.get(cid)]
    main_active_cnt = sum(1 for cid in active_cids if daily_hist[cid][-1]["main_eligible"])
    summaries: list[dict[str, Any]] = []

    for cid in active_cids:
        hist = daily_hist[cid]
        cdef = concept_meta[cid]
        curr = hist[-1]
        h1 = hist[-2] if len(hist) >= 2 else hist[0]
        h5 = hist[-6] if len(hist) >= 6 else hist[0]
        h20 = hist[-21] if len(hist) >= 21 else hist[0]

        rs_d1 = round(curr["avg_rs"] - h1["avg_rs"], 1)
        rs_d5 = round(curr["avg_rs"] - h5["avg_rs"], 1)
        rs_d20 = round(curr["avg_rs"] - h20["avg_rs"], 1)
        med_d5 = round(curr["median_rs"] - h5["median_rs"], 1)
        rk_d1 = h1["rank"] - curr["rank"]
        rk_d5 = h5["rank"] - curr["rank"]
        rk_d20 = h20["rank"] - curr["rank"]
        t_d1 = round(curr["turnover_share"] - h1["turnover_share"], 2)
        t_d5 = round(curr["turnover_share"] - h5["turnover_share"], 2)
        t_d20 = round(curr["turnover_share"] - h20["turnover_share"], 2)
        rs80_d5 = round(curr["rs80_pct"] - h5["rs80_pct"], 1)
        rs70_d5 = round(curr["rs70_pct"] - h5["rs70_pct"], 1)
        gt20_d5 = round(curr["gt20_pct"] - h5["gt20_pct"], 1)
        diff_d5 = round(curr["diffusion_score"] - h5["diffusion_score"], 1)

        mems_now = latest_by_cid.get(cid, [])
        core_cnt = sum(1 for m in mems_now if m.get("review_status") == "CURATED" or m.get("tier") == "CORE")
        related_cnt = len(mems_now) - core_cnt
        mem_stocks = [stocks_by_code[m["code"]] for m in mems_now if m["code"] in stocks_by_code]
        mem_stocks.sort(key=lambda s: (s["rs"], s.get("rs_raw", 0)), reverse=True)

        eff_cnt = len(mem_stocks)
        sample_tier, sample_label, main_eligible = classify_sample_tier(eff_cnt)

        early_score, early_reasons, early_qualified = compute_early_rotation_score(
            count=eff_cnt,
            avg_rs=curr["avg_rs"],
            median_rs=curr["median_rs"],
            rs_delta_5d=rs_d5,
            median_rs_delta_5d=med_d5,
            rank_delta_5d=rk_d5,
            rs80_pct_delta_5d=rs80_d5,
            rs70_pct_delta_5d=rs70_d5,
            gt20_pct_delta_5d=gt20_d5,
            turnover_delta_5d=t_d5,
            diffusion_delta_5d=diff_d5,
            improving_5d_count=curr.get("improving_5d_count", 0),
            single_stock_driven=curr["single_stock_driven"],
        )

        rank_hist = [h["rank"] for h in hist]
        state = (
            classify_concept_state(rank_hist, curr["avg_rs"], rs_d5, rs_d20, main_active_cnt, early_qualified=early_qualified)
            if main_eligible
            else "樣本不足"
        )

        breakout_cnt = sum(
            1 for s in mem_stocks
            if (s.get("dist_52w", -99) >= -3.0 and s.get("rvol", 0) >= 1.25) or s.get("rs_line_high")
        )
        leaders = [
            {
                "code": s["code"],
                "name": s["name"],
                "rs": s["rs"],
                "rs_d5": s.get("rs_d5", 0),
                "ret_1d": s.get("ret_1d", 0.0),
                "ret_5d": s.get("ret_5d", 0.0),
                "ret_20d": s.get("ret_20d", 0.0),
                "dist_52w": s.get("dist_52w", 0.0),
                "breakout": bool((s.get("dist_52w", -99) >= -3.0 and s.get("rvol", 0) >= 1.25) or s.get("rs_line_high")),
            }
            for s in mem_stocks[:5]
        ]

        spark20 = [round(h["avg_rs"], 1) for h in hist[-20:]]

        summaries.append({
            "concept_id": cid,
            "name": cdef["name"],
            "name_en": cdef.get("name_en", ""),
            "aliases": cdef.get("aliases", []),
            "level": cdef.get("level", "L3"),
            "parent_ids": cdef.get("parent_ids", []),
            "supply_chain": cdef.get("supply_chain", {"upstream": [], "downstream": []}),
            "category": cdef["category"],
            "pair_key": cdef.get("pair_key", ""),
            "description": cdef.get("description", ""),
            "rank": curr["rank"] if main_eligible else None,
            "sort_rank": curr["rank"],
            "rank_delta_1d": rk_d1 if main_eligible else 0,
            "rank_delta_5d": rk_d5 if main_eligible else 0,
            "rank_delta_20d": rk_d20 if main_eligible else 0,
            "state": state,
            "sample_tier": sample_tier,
            "sample_label": sample_label,
            "main_rank_eligible": main_eligible,
            "count": eff_cnt,
            "core_count": core_cnt,
            "related_count": related_cnt,
            "candidate_count": cand_count_by_cid.get(cid, 0),
            "curated_count": core_cnt,
            "auto_count": related_cnt,
            "avg_rs": curr["avg_rs"],
            "median_rs": curr["median_rs"],
            "rs_delta_1d": rs_d1,
            "rs_delta_5d": rs_d5,
            "rs_delta_20d": rs_d20,
            "ret_1d": curr["ret_1d"],
            "ret_5d": curr["ret_5d"],
            "ret_20d": curr["ret_20d"],
            "rs70_pct": curr["rs70_pct"],
            "rs80_pct": curr["rs80_pct"],
            "rs90_pct": curr["rs90_pct"],
            "rs80_pct_delta_5d": rs80_d5,
            "gt20_pct": curr["gt20_pct"],
            "gt20_pct_delta_5d": gt20_d5,
            "gt50_pct": curr["gt50_pct"],
            "adv_pct": curr["adv_pct"],
            "turnover_share": curr["turnover_share"],
            "turnover_delta_1d": t_d1,
            "turnover_delta_5d": t_d5,
            "turnover_delta_20d": t_d20,
            "turnover_delta_1d_pp": t_d1,
            "turnover_delta_5d_pp": t_d5,
            "turnover_delta_20d_pp": t_d20,
            "diffusion_score": curr["diffusion_score"],
            "diffusion_delta_5d": diff_d5,
            "breadth_skew": curr["breadth_skew"],
            "single_stock_driven": curr["single_stock_driven"],
            "early_rotation_score": early_score,
            "early_rotation_reasons": early_reasons,
            "rs_sparkline_20d": spark20,
            "breakout_count": breakout_cnt,
            "leaders": leaders,
            "members": [s["code"] for s in mem_stocks],
        })

    summaries.sort(key=lambda x: (0 if x["main_rank_eligible"] else 1, x["sort_rank"]))
    highlights = generate_rotation_highlights(summaries)

    mat_cids = [s["concept_id"] for s in summaries if s["main_rank_eligible"]]
    concept_matrix = {
        "dates": replay_dates,
        "concept_ids": mat_cids,
        "avg_rs": {cid: [h["avg_rs"] for h in daily_hist[cid]] for cid in mat_cids},
        "rank": {cid: [h["rank"] for h in daily_hist[cid]] for cid in mat_cids},
        "ret_1d": {cid: [h["ret_1d"] for h in daily_hist[cid]] for cid in mat_cids},
    }

    payload = {
        "schema_version": "2.1",
        "market": market,
        "as_of_date": as_of,
        "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "disclaimer": "概念族群允許個股多重歸屬，成交額占比皆為獨立占全市場比例，不可跨族群加總，亦不可直接解讀為資金淨流入；變化量單位為百分點（pp）。",
        "highlights": highlights,
        "concepts": summaries,
        "matrix": concept_matrix,
    }
    return payload, replay_top_concepts, stock_concepts_map


def build_market_analytics(
    market: str,
    stock_meta: list[dict[str, Any]],
    bars_by_sym: dict[str, list[dict[str, Any]]],
    bench_symbol: str,
    sector_etf_map: dict[str, str] | None = None,
    sub_etf_list: list[dict[str, str]] | None = None,
    tw_official_daily: list[dict[str, Any]] | None = None,
    tw_inst_rows: list[dict[str, Any]] | None = None,
    history_days: int = 60,
    concepts_def: list[dict[str, Any]] | None = None,
    concept_memberships: list[dict[str, Any]] | None = None,
    candidate_memberships: list[dict[str, Any]] | None = None,
    official_eligible_count: int = 0,
    official_raw_count: int = 0,
) -> dict[str, Any]:
    """Compute complete Point-in-Time market analytics + 60D historical snapshots."""
    bench_bars = bars_by_sym.get(bench_symbol, [])
    if not bench_bars:
        raise ValueError(f"Missing benchmark bars for {bench_symbol}")

    all_dates = [b["trade_date"] for b in bench_bars]
    bench_close_by_date = {b["trade_date"]: b["adj_close"] for b in bench_bars}
    as_of_date = all_dates[-1]
    stale_cutoff = all_dates[-10] if len(all_dates) >= 10 else all_dates[0]
    replay_dates = all_dates[-min(history_days, len(all_dates)) :]

    # Align each stock onto date -> index lookup for fast O(1) point-in-time queries
    stock_series: dict[str, dict[str, Any]] = {}
    too_new_count = 0
    suspended_or_stale_count = 0
    for meta in stock_meta:
        sym = meta["yahoo_symbol"]
        bars = bars_by_sym.get(sym, [])
        if len(bars) < 25:
            if len(bars) > 0:
                too_new_count += 1
            continue
        if bars[-1]["trade_date"] < stale_cutoff:
            suspended_or_stale_count += 1
        dates = [b["trade_date"] for b in bars]
        adj = [b["adj_close"] for b in bars]
        closes = [b["close"] for b in bars]
        highs = [b["high"] for b in bars]
        lows = [b["low"] for b in bars]
        vols = [b["volume"] for b in bars]
        turnovers = [b["turnover"] for b in bars]
        d_to_idx = {d: i for i, d in enumerate(dates)}
        pref_adj = [0.0]
        pref_turn = [0.0]
        acc_a = 0.0
        acc_t = 0.0
        for a, t in zip(adj, turnovers):
            acc_a += a
            acc_t += t
            pref_adj.append(acc_a)
            pref_turn.append(acc_t)
        stock_series[meta["code"]] = {
            "meta": meta,
            "dates": dates,
            "adj": adj,
            "closes": closes,
            "highs": highs,
            "lows": lows,
            "vols": vols,
            "turnovers": turnovers,
            "pref_adj": pref_adj,
            "pref_turn": pref_turn,
            "d_to_idx": d_to_idx,
            "bars": bars,
        }

    # Pre-index official TW full-market daily quotes & institutional flows if available
    tw_official_by_sector: dict[str, dict[str, Any]] = {}
    tw_official_market: dict[str, Any] = {}
    tw_inst_by_code: dict[str, dict[str, float]] = {}
    if market == "tw" and tw_official_daily:
        total_val = sum(r["trade_value"] for r in tw_official_daily) or 1.0
        adv = sum(1 for r in tw_official_daily if r["change"] > 0)
        dec = sum(1 for r in tw_official_daily if r["change"] < 0)
        unch = len(tw_official_daily) - adv - dec
        tw_official_market = {
            "total_stocks": len(tw_official_daily),
            "total_turnover_ntd": round(total_val, 0),
            "advancing": adv,
            "declining": dec,
            "unchanged": unch,
            "adv_pct": round(100.0 * adv / max(1, len(tw_official_daily)), 1),
        }
        sec_acc: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in tw_official_daily:
            sec_acc[r["sector"]].append(r)
        if tw_inst_rows:
            price_by_code = {r["code"]: r["close"] for r in tw_official_daily}
            for ir in tw_inst_rows:
                px = price_by_code.get(ir["code"], 0.0)
                tw_inst_by_code[ir["code"]] = {
                    "foreign_ntd": ir["foreign_net"] * px,
                    "trust_ntd": ir["trust_net"] * px,
                    "dealer_ntd": ir["dealer_net"] * px,
                    "total_ntd": ir["total_net"] * px,
                }
        for sec, rows in sec_acc.items():
            s_val = sum(r["trade_value"] for r in rows)
            s_adv = sum(1 for r in rows if r["change"] > 0)
            s_eq = statistics.mean([r["change_pct"] for r in rows]) if rows else 0.0
            s_vw = sum(r["change_pct"] * r["trade_value"] for r in rows) / s_val if s_val > 0 else s_eq
            f_net = sum(tw_inst_by_code.get(r["code"], {}).get("foreign_ntd", 0.0) for r in rows)
            t_net = sum(tw_inst_by_code.get(r["code"], {}).get("trust_ntd", 0.0) for r in rows)
            d_net = sum(tw_inst_by_code.get(r["code"], {}).get("dealer_ntd", 0.0) for r in rows)
            tw_official_by_sector[sec] = {
                "official_count": len(rows),
                "official_turnover_ntd": round(s_val, 0),
                "official_turnover_share": round(100.0 * s_val / total_val, 2),
                "official_adv_pct": round(100.0 * s_adv / max(1, len(rows)), 1),
                "official_ret_1d_eq": round(s_eq, 2),
                "official_ret_1d_vw": round(s_vw, 2),
                "foreign_net_b": round(f_net / 1e8, 2),  # 億元
                "trust_net_b": round(t_net / 1e8, 2),
                "dealer_net_b": round(d_net / 1e8, 2),
                "inst_total_b": round((f_net + t_net + d_net) / 1e8, 2),
            }

    # 1. Compute daily Point-in-Time RS scores for every stock across replay_dates (+25d buffer for 20D RS delta)
    calc_dates = all_dates[-min(history_days + 25, len(all_dates)) :]
    rs_by_date: dict[str, dict[str, int]] = {}
    rs_raw_by_date: dict[str, dict[str, float]] = {}
    q_by_latest: dict[str, dict[str, float | None]] = {}

    for d in calc_dates:
        raw_map: dict[str, float] = {}
        for code, ss in stock_series.items():
            idx = ss["d_to_idx"].get(d)
            if idx is None:
                pos = bisect_right(ss["dates"], d) - 1
                if pos < 0:
                    continue
                idx = pos
            rs_raw, qdict = compute_rs_raw_at(ss["adj"], idx)
            if rs_raw is not None:
                raw_map[code] = rs_raw
                if d == as_of_date:
                    q_by_latest[code] = qdict
        rs_raw_by_date[d] = raw_map
        rs_by_date[d] = _percentile_ranks(raw_map)

    # Identify canonical sectors present in universe (keep sectors with >= 2 tracked stocks)
    sector_members: dict[str, list[str]] = defaultdict(list)
    for code, ss in stock_series.items():
        sector_members[ss["meta"]["sector"]].append(code)
    canonical_sectors = sorted(
        [sec for sec, codes in sector_members.items() if len(codes) >= 2],
        key=lambda s: len(sector_members[s]),
        reverse=True,
    )

    # Pre-index US Sector ETFs once outside the 140-day loop
    etf_indexed: dict[str, tuple[dict[str, int], list[float]]] = {}
    for sec, etf_sym in (sector_etf_map or {}).items():
        if etf_sym and etf_sym in bars_by_sym:
            ebars = bars_by_sym[etf_sym]
            etf_indexed[sec] = (
                {b["trade_date"]: i for i, b in enumerate(ebars)},
                [b["adj_close"] for b in ebars],
            )

    # 2. Compute 60D daily sector metrics, rank migration, heatmap matrix, and market breadth
    sector_daily_history: dict[str, list[dict[str, Any]]] = {s: [] for s in canonical_sectors}
    breadth_history: list[dict[str, Any]] = []
    # Also compute 252D turnover share history per sector for Turnover Crowding Percentile
    crowding_dates = all_dates[-min(252, len(all_dates)) :]
    sector_share_252: dict[str, list[float]] = {s: [] for s in canonical_sectors}
    for d in crowding_dates:
        sec_t: dict[str, float] = {}
        tot_t = 0.0
        for sec in canonical_sectors:
            val = 0.0
            for code in sector_members[sec]:
                ss = stock_series[code]
                idx = ss["d_to_idx"].get(d)
                if idx is not None:
                    val += ss["turnovers"][idx]
            sec_t[sec] = val
            tot_t += val
        if tot_t > 0:
            for sec in canonical_sectors:
                sector_share_252[sec].append(100.0 * sec_t[sec] / tot_t)

    # Build synthetic equal-weighted & cap/turnover-weighted index curves for RRG & Breadth
    sec_eq_curve: dict[str, list[float]] = {s: [100.0] for s in canonical_sectors}
    sec_vw_curve: dict[str, list[float]] = {s: [100.0] for s in canonical_sectors}
    mkt_eq_curve: list[float] = [100.0]
    mkt_vw_curve: list[float] = [100.0]
    cum_ad = 0
    replay_dates_set = set(replay_dates)

    for d_i, d in enumerate(all_dates[-min(140, len(all_dates)) :]):
        is_replay_day = d in replay_dates_set
        tot_turnover = 0.0
        sec_turnovers: dict[str, float] = {}
        sec_stats_day: dict[str, dict[str, Any]] = {}
        day_rs_map = rs_by_date.get(d, {})

        # Market breadth counters
        m_adv = m_dec = m_gt20 = m_gt50 = m_gt200 = m_nh = m_nl = m_rs90 = m_tot = 0
        m_ret_list: list[float] = []
        m_ret_w_num = 0.0
        m_ret_w_den = 0.0

        for sec in canonical_sectors:
            codes = sector_members[sec]
            r1_list: list[float] = []
            r5_list: list[float] = []
            r20_list: list[float] = []
            r60_list: list[float] = []
            r1_w_num = r1_w_den = 0.0
            r5_w_num = r5_w_den = 0.0
            r20_w_num = r20_w_den = 0.0
            r60_w_num = r60_w_den = 0.0
            s_turn = 0.0
            s_rvol_list: list[float] = []
            s_adv = s_gt20 = s_gt50 = s_gt200 = s_nh = s_rs80 = s_rs90 = s_cnt = 0
            s_rs_vals: list[int] = []

            for code in codes:
                ss = stock_series[code]
                idx = ss["d_to_idx"].get(d)
                if idx is None:
                    pos = bisect_right(ss["dates"], d) - 1
                    if pos < 0:
                        continue
                    idx = pos
                adj = ss["adj"]
                pa = ss["pref_adj"]
                pt = ss["pref_turn"]
                c_now = adj[idx]
                c_prev = adj[idx - 1] if idx >= 1 else None
                r1 = _pct(c_now, c_prev)
                r5 = _pct(c_now, adj[idx - 5]) if idx >= 5 else None
                r20 = _pct(c_now, adj[idx - 20]) if idx >= 20 else None
                r60 = _pct(c_now, adj[idx - 60]) if idx >= 60 else None
                t_val = ss["turnovers"][idx] if ss["dates"][idx] == d else 0.0
                # O(1) 20D average turnover via prefix sum
                t20_start = max(0, idx - 19)
                t20_len = idx - t20_start + 1
                t20_avg = (pt[idx + 1] - pt[t20_start]) / t20_len if t20_len > 0 else 1.0
                w = max(t20_avg, 1.0)
                s_turn += t_val
                if t20_avg > 0 and t_val > 0:
                    s_rvol_list.append(t_val / t20_avg)

                s_cnt += 1
                m_tot += 1
                if r1 is not None:
                    r1_list.append(r1)
                    r1_w_num += r1 * w
                    r1_w_den += w
                    m_ret_list.append(r1)
                    m_ret_w_num += r1 * w
                    m_ret_w_den += w
                    if r1 > 0:
                        s_adv += 1
                        m_adv += 1
                    elif r1 < 0:
                        m_dec += 1
                if r5 is not None:
                    r5_list.append(r5)
                    r5_w_num += r5 * w
                    r5_w_den += w
                if r20 is not None:
                    r20_list.append(r20)
                    r20_w_num += r20 * w
                    r20_w_den += w
                if r60 is not None:
                    r60_list.append(r60)
                    r60_w_num += r60 * w
                    r60_w_den += w

                if is_replay_day:
                    if idx >= 19 and c_now > (pa[idx + 1] - pa[idx - 19]) / 20.0:
                        s_gt20 += 1
                        m_gt20 += 1
                    if idx >= 49 and c_now > (pa[idx + 1] - pa[idx - 49]) / 50.0:
                        s_gt50 += 1
                        m_gt50 += 1
                    if idx >= 199 and c_now > (pa[idx + 1] - pa[idx - 199]) / 200.0:
                        s_gt200 += 1
                        m_gt200 += 1

                    win_252 = adj[max(0, idx - 251) : idx + 1]
                    if win_252:
                        hi52 = max(win_252)
                        lo52 = min(win_252)
                        if hi52 > 0 and c_now >= hi52 * 0.985:
                            s_nh += 1
                            m_nh += 1
                        if lo52 > 0 and c_now <= lo52 * 1.015:
                            m_nl += 1

                    rs_v = day_rs_map.get(code)
                    if rs_v is not None:
                        s_rs_vals.append(rs_v)
                        if rs_v >= 80:
                            s_rs80 += 1
                        if rs_v >= 90:
                            s_rs90 += 1
                            m_rs90 += 1

            eq_1d = round(statistics.mean(r1_list), 2) if r1_list else 0.0
            vw_1d = round(r1_w_num / r1_w_den, 2) if r1_w_den > 0 else eq_1d
            eq_5d = round(statistics.mean(r5_list), 2) if r5_list else 0.0
            vw_5d = round(r5_w_num / r5_w_den, 2) if r5_w_den > 0 else eq_5d
            eq_20d = round(statistics.mean(r20_list), 2) if r20_list else 0.0
            vw_20d = round(r20_w_num / r20_w_den, 2) if r20_w_den > 0 else eq_20d
            eq_60d = round(statistics.mean(r60_list), 2) if r60_list else 0.0
            vw_60d = round(r60_w_num / r60_w_den, 2) if r60_w_den > 0 else eq_60d

            # If US canonical sector ETF exists, use ETF return for Cap-Weighted accuracy
            etf_entry = etf_indexed.get(sec)
            if etf_entry is not None:
                emap, eadj = etf_entry
                eidx = emap.get(d)
                if eidx is not None:
                    vw_1d = _pct(eadj[eidx], eadj[eidx - 1]) if eidx >= 1 else vw_1d
                    vw_5d = _pct(eadj[eidx], eadj[eidx - 5]) if eidx >= 5 else vw_5d
                    vw_20d = _pct(eadj[eidx], eadj[eidx - 20]) if eidx >= 20 else vw_20d
                    vw_60d = _pct(eadj[eidx], eadj[eidx - 60]) if eidx >= 60 else vw_60d

            sec_eq_curve[sec].append(sec_eq_curve[sec][-1] * (1.0 + (eq_1d or 0.0) / 100.0))
            sec_vw_curve[sec].append(sec_vw_curve[sec][-1] * (1.0 + (vw_1d or 0.0) / 100.0))
            sec_turnovers[sec] = s_turn
            tot_turnover += s_turn

            sec_stats_day[sec] = {
                "date": d,
                "count": s_cnt,
                "ret_1d": vw_1d if vw_1d is not None else eq_1d,
                "ret_5d": vw_5d if vw_5d is not None else eq_5d,
                "ret_20d": vw_20d if vw_20d is not None else eq_20d,
                "ret_60d": vw_60d if vw_60d is not None else eq_60d,
                "ret_1d_eq": eq_1d,
                "ret_5d_eq": eq_5d,
                "ret_20d_eq": eq_20d,
                "ret_60d_eq": eq_60d,
                "cap_eq_spread_20d": round((vw_20d or eq_20d) - eq_20d, 2),
                "avg_rs": round(statistics.mean(s_rs_vals), 1) if s_rs_vals else 50.0,
                "median_rs": round(statistics.median(s_rs_vals), 1) if s_rs_vals else 50.0,
                "rvol": round(statistics.mean(s_rvol_list), 2) if s_rvol_list else 1.0,
                "adv_pct": round(100.0 * s_adv / max(1, s_cnt), 1),
                "gt20_pct": round(100.0 * s_gt20 / max(1, s_cnt), 1),
                "gt50_pct": round(100.0 * s_gt50 / max(1, s_cnt), 1),
                "gt200_pct": round(100.0 * s_gt200 / max(1, s_cnt), 1),
                "nh52_pct": round(100.0 * s_nh / max(1, s_cnt), 1),
                "rs80_pct": round(100.0 * s_rs80 / max(1, s_cnt), 1),
                "rs90_pct": round(100.0 * s_rs90 / max(1, s_cnt), 1),
            }

        m_eq_1d = statistics.mean(m_ret_list) if m_ret_list else 0.0
        m_vw_1d = (m_ret_w_num / m_ret_w_den) if m_ret_w_den > 0 else m_eq_1d
        mkt_eq_curve.append(mkt_eq_curve[-1] * (1.0 + m_eq_1d / 100.0))
        mkt_vw_curve.append(mkt_vw_curve[-1] * (1.0 + m_vw_1d / 100.0))
        cum_ad += (m_adv - m_dec)

        if is_replay_day:
            # Rank sectors on this day by composite RS (avg_rs + 0.15*ret_20d)
            ranked = sorted(
                canonical_sectors,
                key=lambda s: (sec_stats_day[s]["avg_rs"], sec_stats_day[s]["ret_20d"]),
                reverse=True,
            )
            rank_map = {s: i + 1 for i, s in enumerate(ranked)}
            for sec in canonical_sectors:
                st = sec_stats_day[sec]
                t_share = round(100.0 * sec_turnovers[sec] / tot_turnover, 2) if tot_turnover > 0 else 0.0
                st["turnover_share"] = t_share
                st["rank"] = rank_map[sec]
                sector_daily_history[sec].append(st)

            breadth_history.append(
                {
                    "date": d,
                    "adv": m_adv,
                    "dec": m_dec,
                    "total": m_tot,
                    "ad_line": cum_ad,
                    "gt20_pct": round(100.0 * m_gt20 / max(1, m_tot), 1),
                    "gt50_pct": round(100.0 * m_gt50 / max(1, m_tot), 1),
                    "gt200_pct": round(100.0 * m_gt200 / max(1, m_tot), 1),
                    "nh52": m_nh,
                    "nl52": m_nl,
                    "rs90_count": m_rs90,
                    "eq_vs_cap": round(100.0 * mkt_eq_curve[-1] / max(1e-6, mkt_vw_curve[-1]), 2),
                    "bench_close": bench_close_by_date.get(d),
                }
            )

    # 3. Enrich sector summary & RRG trails
    bench_140 = [bench_close_by_date[d] for d in all_dates[-min(140, len(all_dates)) :] if d in bench_close_by_date]
    sectors_summary: list[dict[str, Any]] = []
    for sec in canonical_sectors:
        hist = sector_daily_history[sec]
        if not hist:
            continue
        curr = hist[-1]
        h1 = hist[-2] if len(hist) >= 2 else hist[0]
        h5 = hist[-6] if len(hist) >= 6 else hist[0]
        h20 = hist[-21] if len(hist) >= 21 else hist[0]
        t_delta_1d = round(curr["turnover_share"] - h1["turnover_share"], 2)
        t_delta_5d = round(curr["turnover_share"] - h5["turnover_share"], 2)
        t_delta_20d = round(curr["turnover_share"] - h20["turnover_share"], 2)
        rs_delta_1d = round(curr["avg_rs"] - h1["avg_rs"], 1)
        rs_delta_5d = round(curr["avg_rs"] - h5["avg_rs"], 1)
        rs_delta_20d = round(curr["avg_rs"] - h20["avg_rs"], 1)
        rank_delta_1d = h1["rank"] - curr["rank"]
        rank_delta_5d = h5["rank"] - curr["rank"]
        rank_delta_20d = h20["rank"] - curr["rank"]

        # 252D Turnover Crowding Percentile
        s252 = sector_share_252.get(sec, [])
        if s252:
            below = sum(1 for x in s252 if x <= curr["turnover_share"])
            crowding_pct = int(round(100.0 * below / len(s252)))
        else:
            crowding_pct = 50

        # Custom RRG trail (Cap-weighted or ETF curve vs Benchmark)
        etf_sym = (sector_etf_map or {}).get(sec)
        if etf_sym and etf_sym in bars_by_sym:
            ebars = bars_by_sym[etf_sym]
            emap = {b["trade_date"]: b["adj_close"] for b in ebars}
            s_curve_rrg = [emap[d] for d in all_dates[-min(140, len(all_dates)) :] if d in emap and d in bench_close_by_date]
            b_curve_rrg = [bench_close_by_date[d] for d in all_dates[-min(140, len(all_dates)) :] if d in emap and d in bench_close_by_date]
        else:
            s_curve_rrg = sec_vw_curve[sec][1:]
            b_curve_rrg = bench_140[-len(s_curve_rrg) :]
        rrg_trail = compute_custom_rrg(s_curve_rrg, b_curve_rrg, lookback=60, mom_period=10, trail_len=15)
        rrg_eq_trail = compute_custom_rrg(sec_eq_curve[sec][1:], bench_140[-len(sec_eq_curve[sec][1:]) :], lookback=60, mom_period=10, trail_len=15)
        rrg_now = rrg_trail[-1] if rrg_trail else {"ratio": 100.0, "momentum": 100.0}
        quad = classify_quadrant(rrg_now["ratio"], rrg_now["momentum"])

        rank_hist = [h["rank"] for h in hist]
        mig_state = classify_migration_state(rank_hist, len(canonical_sectors), t_delta_5d)

        entry = {
            "name": sec,
            "etf": etf_sym or "",
            "rank": curr["rank"],
            "rank_delta_1d": rank_delta_1d,
            "rank_delta_5d": rank_delta_5d,
            "rank_delta_20d": rank_delta_20d,
            "migration_state": mig_state,
            "count": curr["count"],
            "avg_rs": curr["avg_rs"],
            "median_rs": curr["median_rs"],
            "rs_delta_1d": rs_delta_1d,
            "rs_delta_5d": rs_delta_5d,
            "rs_delta_20d": rs_delta_20d,
            "ret_1d": curr["ret_1d"],
            "ret_5d": curr["ret_5d"],
            "ret_20d": curr["ret_20d"],
            "ret_60d": curr["ret_60d"],
            "ret_1d_eq": curr["ret_1d_eq"],
            "ret_5d_eq": curr["ret_5d_eq"],
            "ret_20d_eq": curr["ret_20d_eq"],
            "ret_60d_eq": curr["ret_60d_eq"],
            "cap_eq_spread_20d": curr["cap_eq_spread_20d"],
            "turnover_share": curr["turnover_share"],
            "turnover_delta_1d": t_delta_1d,
            "turnover_delta_5d": t_delta_5d,
            "turnover_delta_20d": t_delta_20d,
            "crowding_pct": crowding_pct,
            "rvol": curr["rvol"],
            "adv_pct": curr["adv_pct"],
            "gt20_pct": curr["gt20_pct"],
            "gt50_pct": curr["gt50_pct"],
            "gt200_pct": curr["gt200_pct"],
            "nh52_pct": curr["nh52_pct"],
            "rs80_pct": curr["rs80_pct"],
            "rs90_pct": curr["rs90_pct"],
            "rrg_ratio": rrg_now["ratio"],
            "rrg_momentum": rrg_now["momentum"],
            "quadrant": quad,
            "rrg_trail": rrg_trail,
            "rrg_eq_trail": rrg_eq_trail,
        }
        # Attach Taiwan official TWSE+TPEx full-market actual turnover share & T86 institutional flow
        if sec in tw_official_by_sector:
            entry["official"] = tw_official_by_sector[sec]
        sectors_summary.append(entry)

    sectors_summary.sort(key=lambda x: x["rank"])
    sector_strength_map = {s["name"]: {"avg_rs": s["avg_rs"], "rank": s["rank"], "state": s["migration_state"], "quadrant": s["quadrant"]} for s in sectors_summary}

    # 4. Build latest stock ranking table & chart wall metadata
    latest_rs_map = rs_by_date.get(as_of_date, {})
    d5_date = calc_dates[-6] if len(calc_dates) >= 6 else calc_dates[0]
    d20_date = calc_dates[-21] if len(calc_dates) >= 21 else calc_dates[0]
    rs_5d_map = rs_by_date.get(d5_date, {})
    rs_20d_map = rs_by_date.get(d20_date, {})

    # Compute rank ordering today vs 5D ago
    sorted_today = sorted(latest_rs_map.items(), key=lambda kv: (kv[1], rs_raw_by_date.get(as_of_date, {}).get(kv[0], 0)), reverse=True)
    rank_today = {code: i + 1 for i, (code, _) in enumerate(sorted_today)}
    sorted_5d = sorted(rs_5d_map.items(), key=lambda kv: (kv[1], rs_raw_by_date.get(d5_date, {}).get(kv[0], 0)), reverse=True)
    rank_5d = {code: i + 1 for i, (code, _) in enumerate(sorted_5d)}

    stocks_list: list[dict[str, Any]] = []
    for code, ss in stock_series.items():
        meta = ss["meta"]
        adj = ss["adj"]
        idx = len(adj) - 1
        c_now = adj[idx]
        r1 = _pct(c_now, adj[idx - 1]) if idx >= 1 else 0.0
        r5 = _pct(c_now, adj[idx - 5]) if idx >= 5 else 0.0
        r20 = _pct(c_now, adj[idx - 20]) if idx >= 20 else 0.0
        r60 = _pct(c_now, adj[idx - 60]) if idx >= 60 else 0.0

        # Distance from 52W High
        win252 = adj[max(0, idx - 251) : idx + 1]
        hi52 = max(win252) if win252 else c_now
        dist_52w = round(100.0 * (c_now / hi52 - 1.0), 2) if hi52 > 0 else 0.0

        # Relative Volume vs 20D avg turnover
        t_now = ss["turnovers"][idx]
        t20 = ss["turnovers"][max(0, idx - 19) : idx + 1]
        t20_avg = sum(t20) / len(t20) if t20 else 0.0
        rvol = round(t_now / t20_avg, 2) if t20_avg > 0 else 1.0

        # RS Line 52W High check (stock / benchmark)
        rs_line_vals = []
        for b in ss["bars"][-252:]:
            bc = bench_close_by_date.get(b["trade_date"])
            if bc and bc > 0:
                rs_line_vals.append(b["adj_close"] / bc)
        rs_line_high = bool(rs_line_vals and rs_line_vals[-1] >= max(rs_line_vals) * 0.992)

        ma20 = _sma(adj, 20)
        ma50 = _sma(adj, 50)
        ma200 = _sma(adj, 200)

        rs_now = latest_rs_map.get(code, 50)
        rs_d5 = rs_now - rs_5d_map.get(code, rs_now)
        rs_d20 = rs_now - rs_20d_map.get(code, rs_now)
        rk_now = rank_today.get(code, 999)
        rk_d5 = rank_5d.get(code, rk_now) - rk_now

        tv_sym = f"TWSE:{code}" if market == "tw" and meta["yahoo_symbol"].endswith(".TW") else (
            f"TPEX:{code}" if market == "tw" else code
        )
        sec_info = sector_strength_map.get(meta["sector"], {})

        # Split/dividend-adjusted 1D bars (last 220 trading days: ~10.5mo + SMA60 warmup)
        bars_1d = []
        for b in ss["bars"][-220:]:
            raw_c = b["close"] or 0.0
            adj_c = b["adj_close"] if b.get("adj_close") else raw_c
            ratio = (adj_c / raw_c) if raw_c > 0 else 1.0
            bars_1d.append([
                b["trade_date"],
                round(b["open"] * ratio, 2),
                round(b["high"] * ratio, 2),
                round(b["low"] * ratio, 2),
                round(adj_c, 2),
                round(b["volume"], 0),
            ])

        mcap = float(meta.get("market_cap") or 0.0)
        cap_tier = "large" if (
            (market == "tw" and mcap >= 50_000_000_000) or (market == "us" and mcap >= 10_000_000_000)
        ) else "midsmall"
        px_now = round(ss["closes"][idx], 2)
        if market == "tw":
            is_liquid = bool(t20_avg >= 5_000_000 or t_now >= 5_000_000)
        else:
            is_liquid = bool((t20_avg >= 5_000_000 or t_now >= 5_000_000) and px_now >= 3.0)

        qdict = q_by_latest.get(code, {})
        stocks_list.append(
            {
                "code": code,
                "yahoo_symbol": meta["yahoo_symbol"],
                "tv_symbol": tv_sym,
                "name": meta["name"],
                "exchange": meta.get("exchange", ""),
                "sector": meta["sector"],
                "sector_rs": sec_info.get("avg_rs", 50.0),
                "sector_rank": sec_info.get("rank", 0),
                "sector_state": sec_info.get("state", ""),
                "sub_industry": meta.get("sub_industry", ""),
                "themes": meta.get("themes", []),
                "concepts": [],
                "mcap": round(mcap, 0),
                "cap_tier": cap_tier,
                "liquid": is_liquid,
                "t20_avg": round(t20_avg, 0),
                "price": px_now,
                "rs": rs_now,
                "rs_raw": rs_raw_by_date.get(as_of_date, {}).get(code, 0.0),
                "rank": rk_now,
                "rs_d5": rs_d5,
                "rs_d20": rs_d20,
                "rank_d5": rk_d5,
                "rs_line_high": rs_line_high,
                "ret_1d": r1,
                "ret_5d": r5,
                "ret_20d": r20,
                "ret_60d": r60,
                "q1": qdict.get("q1"),
                "q2": qdict.get("q2"),
                "q3": qdict.get("q3"),
                "q4": qdict.get("q4"),
                "turnover": round(t_now, 0),
                "rvol": rvol,
                "dist_52w": dist_52w,
                "above_20ma": bool(ma20 and c_now > ma20),
                "above_50ma": bool(ma50 and c_now > ma50),
                "above_200ma": bool(ma200 and c_now > ma200),
                "inst_net_m": round(tw_inst_by_code.get(code, {}).get("total_ntd", 0.0) / 1e6, 1) if market == "tw" else None,
                "bars_1d": bars_1d,
            }
        )

    stocks_list.sort(key=lambda s: (s["rs"], s["rs_raw"]), reverse=True)
    stocks_by_code = {s["code"]: s for s in stocks_list}

    # 4b. V2.1 Point-in-Time L3/L4 Concept Rotation Analytics (60D)
    concepts_data, replay_top_concepts, stock_concepts_map = compute_concept_analytics(
        market=market,
        concepts_def=concepts_def or [],
        concept_memberships=concept_memberships or [],
        stock_series=stock_series,
        rs_by_date=rs_by_date,
        replay_dates=replay_dates,
        stocks_by_code=stocks_by_code,
        candidate_memberships=candidate_memberships,
    )
    concept_name_by_id = {c["concept_id"]: c["name"] for c in concepts_data.get("concepts", [])}
    for st in stocks_list:
        cids = [cid for cid in stock_concepts_map.get(st["code"], []) if cid in concept_name_by_id]
        st["concepts"] = cids
        if cids:
            st["themes"] = [concept_name_by_id[cid] for cid in cids[:6]]

    concept_index = [
        {
            "concept_id": c["concept_id"],
            "name": c["name"],
            "name_en": c.get("name_en", ""),
            "aliases": c.get("aliases", []),
            "category": c["category"],
            "pair_key": c["pair_key"],
            "count": c["count"],
            "sample_tier": c["sample_tier"],
            "main_rank_eligible": c["main_rank_eligible"],
            "avg_rs": c["avg_rs"],
            "rs_delta_5d": c["rs_delta_5d"],
            "early_rotation_score": c.get("early_rotation_score", 0.0),
            "state": c["state"],
        }
        for c in concepts_data.get("concepts", [])
    ]

    # 5. Sub-Industry (Canonical) & Thematic Clusters (Overlapping, non-additive market share)
    total_core_turnover = sum(s["turnover"] for s in stocks_list) or 1.0

    def _agg_group(group_name: str, members: list[dict[str, Any]], parent_sector: str, kind: str, etf_code: str = "") -> dict[str, Any]:
        cnt = len(members)
        g_turn = sum(m["turnover"] for m in members)
        return {
            "name": group_name,
            "kind": kind,
            "parent_sector": parent_sector,
            "etf": etf_code,
            "count": cnt,
            "avg_rs": round(statistics.mean([m["rs"] for m in members]), 1) if cnt else 50.0,
            "rs_d5": round(statistics.mean([m["rs_d5"] for m in members]), 1) if cnt else 0.0,
            "ret_1d": round(statistics.mean([m["ret_1d"] or 0.0 for m in members]), 2) if cnt else 0.0,
            "ret_5d": round(statistics.mean([m["ret_5d"] or 0.0 for m in members]), 2) if cnt else 0.0,
            "ret_20d": round(statistics.mean([m["ret_20d"] or 0.0 for m in members]), 2) if cnt else 0.0,
            "turnover_share_standalone": round(100.0 * g_turn / total_core_turnover, 2),
            "rvol": round(statistics.mean([m["rvol"] for m in members]), 2) if cnt else 1.0,
            "adv_pct": round(100.0 * sum(1 for m in members if (m["ret_1d"] or 0) > 0) / max(1, cnt), 1),
            "gt50_pct": round(100.0 * sum(1 for m in members if m["above_50ma"]) / max(1, cnt), 1),
            "leaders": [m["code"] for m in sorted(members, key=lambda x: x["rs"], reverse=True)[:5]],
            "members": [m["code"] for m in sorted(members, key=lambda x: x["rs"], reverse=True)],
        }

    sub_map: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for st in stocks_list:
        if st["sub_industry"]:
            sub_map[(st["sector"], st["sub_industry"])].append(st)

    sub_industries = [
        _agg_group(sub_name, mems, sec_name, "sub_industry")
        for (sec_name, sub_name), mems in sub_map.items()
        if len(mems) >= 2
    ]
    if sub_etf_list:
        existing_names = {x["name"] for x in sub_industries}
        for etf in sub_etf_list:
            ebars = bars_by_sym.get(etf["code"], [])
            if len(ebars) < 25:
                continue
            eadj = [b["adj_close"] for b in ebars]
            if etf["name"] in existing_names:
                for x in sub_industries:
                    if x["name"] == etf["name"]:
                        x["etf"] = etf["code"]
                        x["etf_ret_20d"] = _pct(eadj[-1], eadj[-21])
                        break
            else:
                sub_industries.append(
                    {
                        "name": etf["name"],
                        "kind": "sub_industry",
                        "parent_sector": etf["sector"],
                        "etf": etf["code"],
                        "count": 1,
                        "avg_rs": 50.0,
                        "rs_d5": 0.0,
                        "ret_1d": _pct(eadj[-1], eadj[-2]) or 0.0,
                        "ret_5d": _pct(eadj[-1], eadj[-6]) or 0.0,
                        "ret_20d": _pct(eadj[-1], eadj[-21]) or 0.0,
                        "turnover_share_standalone": 0.0,
                        "rvol": 1.0,
                        "adv_pct": 100.0 if (_pct(eadj[-1], eadj[-2]) or 0) > 0 else 0.0,
                        "gt50_pct": 100.0 if (_sma(eadj, 50) and eadj[-1] > _sma(eadj, 50)) else 0.0,
                        "leaders": [etf["code"]],
                        "members": [],
                    }
                )
    sub_industries.sort(key=lambda x: (x["avg_rs"], x["ret_20d"]), reverse=True)

    # Backwards-compatible `themes` summary derived from V2 concepts
    themes = [
        {
            "concept_id": c["concept_id"],
            "name": c["name"],
            "kind": "theme",
            "parent_sector": c["category"],
            "etf": "",
            "count": c["count"],
            "avg_rs": c["avg_rs"],
            "rs_d5": c["rs_delta_5d"],
            "ret_1d": c["ret_1d"],
            "ret_5d": c["ret_5d"],
            "ret_20d": c["ret_20d"],
            "turnover_share_standalone": c["turnover_share"],
            "rvol": 1.0,
            "adv_pct": c["adv_pct"],
            "gt50_pct": c["gt50_pct"],
            "leaders": [ld["code"] for ld in c["leaders"]],
            "members": c["members"],
        }
        for c in concepts_data.get("concepts", [])
    ]

    # 6. Build Historical Heatmap Matrix & Rank Migration Matrix (60D)
    matrix_dates = [h["date"] for h in sector_daily_history[canonical_sectors[0]]] if canonical_sectors else []
    matrix: dict[str, Any] = {
        "dates": matrix_dates,
        "sectors": [s["name"] for s in sectors_summary],
        "rank": {},
        "ret_1d": {},
        "avg_rs": {},
        "turnover_share": {},
        "turnover_delta_5d": {},
    }
    for s in sectors_summary:
        sec = s["name"]
        hist = sector_daily_history[sec]
        matrix["rank"][sec] = [h["rank"] for h in hist]
        matrix["ret_1d"][sec] = [h["ret_1d"] for h in hist]
        matrix["avg_rs"][sec] = [h["avg_rs"] for h in hist]
        matrix["turnover_share"][sec] = [h["turnover_share"] for h in hist]
        td5 = []
        for idx_h, h in enumerate(hist):
            base = hist[max(0, idx_h - 5)]["turnover_share"]
            td5.append(round(h["turnover_share"] - base, 2))
        matrix["turnover_delta_5d"][sec] = td5

    # 7. Point-in-Time Replay Snapshots (compact per-date index for zero-lookahead Market Replay)
    replay_snapshots: dict[str, Any] = {}
    for idx_d, d in enumerate(matrix_dates):
        day_sectors = []
        for s in sectors_summary:
            sec = s["name"]
            h = sector_daily_history[sec][idx_d]
            h5 = sector_daily_history[sec][max(0, idx_d - 5)]
            day_sectors.append(
                {
                    "name": sec,
                    "rank": h["rank"],
                    "rank_delta_5d": h5["rank"] - h["rank"],
                    "avg_rs": h["avg_rs"],
                    "ret_1d": h["ret_1d"],
                    "ret_5d": h["ret_5d"],
                    "ret_20d": h["ret_20d"],
                    "turnover_share": h["turnover_share"],
                    "turnover_delta_5d": round(h["turnover_share"] - h5["turnover_share"], 2),
                    "adv_pct": h["adv_pct"],
                    "gt20_pct": h["gt20_pct"],
                    "gt50_pct": h["gt50_pct"],
                    "rs80_pct": h["rs80_pct"],
                }
            )
        day_sectors.sort(key=lambda x: x["rank"])
        day_rs = rs_by_date.get(d, {})
        day_raw = rs_raw_by_date.get(d, {})
        top_codes = sorted(day_rs.keys(), key=lambda c: (day_rs[c], day_raw.get(c, 0)), reverse=True)[:15]
        day_top_stocks = []
        for rk, code in enumerate(top_codes, start=1):
            ss = stock_series[code]
            i_d = ss["d_to_idx"].get(d)
            if i_d is None:
                pos = bisect_right(ss["dates"], d) - 1
                i_d = max(0, pos)
            day_top_stocks.append(
                {
                    "rank": rk,
                    "code": code,
                    "name": ss["meta"]["name"],
                    "sector": ss["meta"]["sector"],
                    "sub_industry": ss["meta"]["sub_industry"],
                    "rs": day_rs[code],
                    "price": round(ss["closes"][i_d], 2),
                    "ret_1d": _pct(ss["adj"][i_d], ss["adj"][i_d - 1]) if i_d >= 1 else 0.0,
                    "ret_20d": _pct(ss["adj"][i_d], ss["adj"][i_d - 20]) if i_d >= 20 else 0.0,
                }
            )
        replay_snapshots[d] = {
            "date": d,
            "sectors": day_sectors,
            "breadth": breadth_history[idx_d] if idx_d < len(breadth_history) else {},
            "top_stocks": day_top_stocks,
            "top_concepts": replay_top_concepts.get(d, []),
        }

    # 8. Deterministic Daily Market Brief (ZERO LLM)
    brief = generate_deterministic_brief(
        market=market,
        as_of_date=as_of_date,
        sectors=sectors_summary,
        sub_industries=sub_industries,
        themes=themes,
        breadth_history=breadth_history,
        tw_official_market=tw_official_market,
    )

    return {
        "market": market,
        "as_of_date": as_of_date,
        "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "benchmark": bench_symbol,
        "universe_count": len(stocks_list),
        "liquid_count": sum(1 for s in stocks_list if s["liquid"]),
        "large_cap_count": sum(1 for s in stocks_list if s["cap_tier"] == "large"),
        "too_new_count": too_new_count,
        "suspended_or_stale_count": suspended_or_stale_count,
        "official_eligible_count": official_eligible_count or (tw_official_market.get("total_stocks", 0) if market == "tw" else len(stock_meta)),
        "official_raw_count": official_raw_count or official_eligible_count or (tw_official_market.get("total_stocks", 0) if market == "tw" else len(stock_meta)),
        "official_market": tw_official_market,
        "brief": brief,
        "sectors": sectors_summary,
        "sub_industries": sub_industries,
        "themes": themes,
        "concept_index": concept_index,
        "concepts_data": concepts_data,
        "stocks": stocks_list,
        "breadth_history": breadth_history,
        "matrix": matrix,
        "replay_dates": matrix_dates,
        "replay_snapshots": replay_snapshots,
    }


def generate_deterministic_brief(
    market: str,
    as_of_date: str,
    sectors: list[dict[str, Any]],
    sub_industries: list[dict[str, Any]],
    themes: list[dict[str, Any]],
    breadth_history: list[dict[str, Any]],
    tw_official_market: dict[str, Any],
) -> dict[str, Any]:
    """Generate structured Daily Market Brief purely by deterministic rules (0 LLM tokens)."""
    leaders = [s for s in sectors[:3]]
    emerging = [s for s in sectors if s["migration_state"] in ("新興強勢", "加速轉強")][:3]
    if not emerging:
        emerging = sorted(sectors, key=lambda s: s["rank_delta_5d"], reverse=True)[:2]
    weakening = [s for s in sectors if s["migration_state"] == "強勢轉弱"][:3]
    if not weakening:
        weakening = sorted(sectors, key=lambda s: s["rank_delta_5d"])[:2]

    turnover_surge = sorted(sectors, key=lambda s: s["turnover_delta_5d"], reverse=True)[:2]
    top_subs = sorted(sub_industries, key=lambda x: (x["rs_d5"], x["avg_rs"]), reverse=True)[:3]
    top_themes = sorted(themes, key=lambda x: x["avg_rs"], reverse=True)[:3]

    b_now = breadth_history[-1] if breadth_history else {}
    b_prev = breadth_history[-2] if len(breadth_history) >= 2 else b_now
    gt20_diff = round((b_now.get("gt20_pct", 0) - b_prev.get("gt20_pct", 0)), 1)
    gt50_diff = round((b_now.get("gt50_pct", 0) - b_prev.get("gt50_pct", 0)), 1)

    events: list[str] = []
    if leaders:
        top1 = leaders[0]
        events.append(
            f"領先主軸：{top1['name']}（RS {top1['avg_rs']}｜20D {top1['ret_20d']:+.1f}%｜成交額占比 {top1['turnover_share']:.1f}%）"
        )
    if emerging and emerging[0]["rank_delta_5d"] > 0:
        e0 = emerging[0]
        events.append(
            f"動能加速：{e0['name']} 近 5 日排名推進 {e0['rank_delta_5d']:+d} 名（{e0['migration_state']}，>20MA {e0['gt20_pct']:.0f}%）"
        )
    if turnover_surge and turnover_surge[0]["turnover_delta_5d"] >= 0.5:
        ts0 = turnover_surge[0]
        events.append(
            f"成交活動異常擴張：{ts0['name']} 成交額占比 5D {ts0['turnover_delta_5d']:+.2f}pp（252D 擁擠度第 {ts0['crowding_pct']} 分位）"
        )
    if abs(gt20_diff) >= 2.0:
        events.append(
            f"廣度變化：站上 20MA 比例單日 {gt20_diff:+.1f}pp 至 {b_now.get('gt20_pct', 0):.1f}%（50MA 以上 {b_now.get('gt50_pct', 0):.1f}%）"
        )
    if market == "tw" and tw_official_market:
        events.append(
            f"全市場上市櫃（{tw_official_market['total_stocks']} 檔）：上漲 {tw_official_market['advancing']} / 下跌 {tw_official_market['declining']}（上漲率 {tw_official_market['adv_pct']}%）"
        )

    return {
        "as_of_date": as_of_date,
        "leading_sectors": [{"name": s["name"], "avg_rs": s["avg_rs"], "ret_20d": s["ret_20d"], "state": s["migration_state"]} for s in leaders],
        "emerging_sectors": [{"name": s["name"], "rank_delta_5d": s["rank_delta_5d"], "rs_delta_5d": s["rs_delta_5d"], "state": s["migration_state"]} for s in emerging],
        "weakening_sectors": [{"name": s["name"], "rank_delta_5d": s["rank_delta_5d"], "rs_delta_5d": s["rs_delta_5d"], "state": s["migration_state"]} for s in weakening],
        "emerging_subindustries": [{"name": x["name"], "parent": x["parent_sector"], "avg_rs": x["avg_rs"], "rs_d5": x["rs_d5"]} for x in top_subs],
        "leading_themes": [{"name": x["name"], "avg_rs": x["avg_rs"], "ret_20d": x["ret_20d"]} for x in top_themes],
        "turnover_shift": [{"name": s["name"], "share": s["turnover_share"], "delta_5d": s["turnover_delta_5d"], "crowding_pct": s["crowding_pct"]} for s in turnover_surge],
        "breadth_delta": {
            "gt20_pct": b_now.get("gt20_pct", 0),
            "gt20_diff_1d": gt20_diff,
            "gt50_pct": b_now.get("gt50_pct", 0),
            "gt50_diff_1d": gt50_diff,
            "rs90_count": b_now.get("rs90_count", 0),
        },
        "notable_events": events,
    }


def build_alpha_radar_concepts(
    tw_concepts_payload: dict[str, Any] | None,
    us_concepts_payload: dict[str, Any] | None,
    cross_market_pairs: list[dict[str, Any]],
    base_url: str = "https://wyverner2005.github.io/market-radar/",
) -> dict[str, Any]:
    """Build versioned alpha_radar_concepts.json contract (consumed by GPT /read daily digest & TW-US linkage)."""
    def _pack_concept(mkt: str, c: dict[str, Any]) -> dict[str, Any]:
        return {
            "concept_id": c["concept_id"],
            "name": c["name"],
            "name_en": c.get("name_en", ""),
            "category": c["category"],
            "pair_key": c.get("pair_key", ""),
            "state": c["state"],
            "sample_tier": c.get("sample_tier", "standard"),
            "rank": c["rank"],
            "rank_delta_5d": c["rank_delta_5d"],
            "rank_delta_20d": c["rank_delta_20d"],
            "count": c["count"],
            "avg_rs": c["avg_rs"],
            "median_rs": c["median_rs"],
            "rs_delta_1d": c["rs_delta_1d"],
            "rs_delta_5d": c["rs_delta_5d"],
            "rs_delta_20d": c["rs_delta_20d"],
            "rs80_pct": c["rs80_pct"],
            "diffusion_score": c["diffusion_score"],
            "early_rotation_score": c.get("early_rotation_score", 0.0),
            "early_rotation_reasons": c.get("early_rotation_reasons", []),
            "single_stock_driven": c.get("single_stock_driven", False),
            "turnover_share_pct": c["turnover_share"],
            "turnover_delta_5d": c["turnover_delta_5d"],
            "turnover_delta_5d_pp": c.get("turnover_delta_5d_pp", c["turnover_delta_5d"]),
            "breakout_count": c.get("breakout_count", 0),
            "leaders": [
                {"code": ld["code"], "name": ld["name"], "rs": ld["rs"], "ret_5d": ld["ret_5d"]}
                for ld in (c.get("leaders") or [])[:3]
            ],
            "deep_link": f"{base_url}#market={mkt}&view=rs&concept={c['concept_id']}",
        }

    markets_out: dict[str, Any] = {}
    by_id: dict[str, dict[str, Any]] = {}
    for mkt, payload in (("tw", tw_concepts_payload), ("us", us_concepts_payload)):
        if not payload or not payload.get("concepts"):
            continue
        clist = payload["concepts"]
        eligible = [c for c in clist if c.get("main_rank_eligible", True)]
        for c in clist:
            by_id[c["concept_id"]] = c
        early = sorted(
            [c for c in eligible if c["state"] == "族群萌芽"],
            key=lambda x: (x.get("early_rotation_score", 0), x["rs_delta_5d"]),
            reverse=True,
        )
        emerging = [c for c in eligible if c["state"] == "新興強勢"]
        if len(emerging) < 5:
            emerging = sorted(eligible, key=lambda x: (x["rank_delta_20d"], x["rs_delta_20d"]), reverse=True)[:8]
        leading = [c for c in eligible if c["state"] == "持續領先"][:10] or eligible[:8]
        accelerating = [c for c in eligible if c["state"] == "動能加速"][:10] or sorted(eligible, key=lambda x: (x["rs_delta_5d"], x["rank_delta_5d"]), reverse=True)[:8]
        weakening = [c for c in eligible if c["state"] == "強勢轉弱"][:8] or sorted(eligible, key=lambda x: (x["rank_delta_5d"], x["rs_delta_5d"]))[:6]

        markets_out[mkt] = {
            "as_of_date": payload.get("as_of_date", ""),
            "total_concepts": len(clist),
            "ranked_concepts": len(eligible),
            "rotation_highlights": payload.get("highlights", []),
            "early_rotation_concepts": [_pack_concept(mkt, c) for c in early[:10]],
            "emerging_concepts": [_pack_concept(mkt, c) for c in emerging[:10]],
            "leading_concepts": [_pack_concept(mkt, c) for c in leading[:10]],
            "accelerating_concepts": [_pack_concept(mkt, c) for c in accelerating[:10]],
            "weakening_concepts": [_pack_concept(mkt, c) for c in weakening[:8]],
        }

    pairs_out: list[dict[str, Any]] = []
    for p in cross_market_pairs:
        uc = by_id.get(p.get("us_concept", ""))
        tc = by_id.get(p.get("tw_concept", ""))
        if not uc or not tc:
            continue
        spread = round(uc["avg_rs"] - tc["avg_rs"], 1)
        if uc["avg_rs"] >= 65 and tc["avg_rs"] >= 65:
            hint = "US_TW_SYNC_STRONG"
        elif uc["avg_rs"] >= 65 and tc["avg_rs"] < 60:
            hint = "US_LEADING_TW_LAG"
        elif tc["avg_rs"] >= 65 and uc["avg_rs"] < 60:
            hint = "TW_LEADING_US_LAG"
        elif uc["rs_delta_5d"] >= 3.0 and tc["rs_delta_5d"] >= 3.0:
            hint = "SYNC_ACCELERATING"
        elif uc["avg_rs"] < 45 and tc["avg_rs"] < 45:
            hint = "BOTH_LAGGING"
        else:
            hint = "DIVERGENT_NEUTRAL"
        pairs_out.append({
            "pair_key": p["pair_key"],
            "label": p["label"],
            "category": p.get("category", uc["category"]),
            "us": {
                "concept_id": uc["concept_id"],
                "name": uc["name"],
                "name_en": uc.get("name_en", ""),
                "count": uc["count"],
                "avg_rs": uc["avg_rs"],
                "rs_delta_5d": uc["rs_delta_5d"],
                "rs_delta_20d": uc["rs_delta_20d"],
                "diffusion_score": uc["diffusion_score"],
                "state": uc["state"],
                "top3": [ld["code"] for ld in uc.get("leaders", [])[:3]],
                "deep_link": f"{base_url}#market=us&view=rs&concept={uc['concept_id']}",
            },
            "tw": {
                "concept_id": tc["concept_id"],
                "name": tc["name"],
                "name_en": tc.get("name_en", ""),
                "count": tc["count"],
                "avg_rs": tc["avg_rs"],
                "rs_delta_5d": tc["rs_delta_5d"],
                "rs_delta_20d": tc["rs_delta_20d"],
                "diffusion_score": tc["diffusion_score"],
                "state": tc["state"],
                "top3": [ld["code"] for ld in tc.get("leaders", [])[:3]],
                "deep_link": f"{base_url}#market=tw&view=rs&concept={tc['concept_id']}",
            },
            "rs_spread_us_minus_tw": spread,
            "lead_lag_hint": hint,
        })

    pairs_out.sort(key=lambda x: max(x["us"]["avg_rs"], x["tw"]["avg_rs"]), reverse=True)
    return {
        "schema_version": "2.1",
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "disclaimer": "概念族群允許多重標籤，成交額占比不可跨族群加總且不代表資金淨流入；變化量單位為百分點（pp）。",
        "markets": markets_out,
        "cross_market_pairs": pairs_out,
    }


def build_global_overview(
    assets_cfg: list[dict[str, str]],
    bars_by_sym: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    """Compute Global Cross-Asset Overview (Equities, Rates, FX, Commodities, Risk Ratios)."""
    items: list[dict[str, Any]] = []
    latest_dates: list[str] = []

    def _series_map(sym: str) -> dict[str, float]:
        return {b["trade_date"]: b["adj_close"] for b in bars_by_sym.get(sym, [])}

    for cfg in assets_cfg:
        sym = cfg["symbol"]
        series: list[tuple[str, float]] = []

        if sym == "DERIVED:10Y2Y":
            m10 = _series_map("TREASURY:US10Y")
            m2 = _series_map("TREASURY:US2Y")
            common = sorted(set(m10.keys()) & set(m2.keys()))
            series = [(d, round((m10[d] - m2[d]) * 100.0, 1)) for d in common]
        elif sym.startswith("RATIO:"):
            num_s, den_s = sym.split(":", 1)[1].split("/", 1)
            mn = _series_map(num_s)
            md = _series_map(den_s)
            common = sorted(set(mn.keys()) & set(md.keys()))
            series = [(d, round(mn[d] / md[d], 4)) for d in common if md[d] > 0]
        else:
            bars = bars_by_sym.get(sym, [])
            series = [(b["trade_date"], b["adj_close"]) for b in bars if b.get("adj_close") is not None]

        if not series:
            continue
        vals = [v for _, v in series]
        dates = [d for d, _ in series]
        latest_dates.append(dates[-1])
        now = vals[-1]
        is_bps_or_yield = cfg["unit"] in ("%", "bps")

        def _chg(lag: int) -> float | None:
            if len(vals) <= lag:
                return None
            prev = vals[-1 - lag]
            if is_bps_or_yield:
                return round(now - prev, 2 if cfg["unit"] == "%" else 1)
            return _pct(now, prev)

        spark = [round(v, 4) for v in vals[-40:]]
        items.append(
            {
                "id": cfg["id"],
                "symbol": sym,
                "name": cfg["name"],
                "group": cfg["group"],
                "unit": cfg["unit"],
                "as_of": dates[-1],
                "value": round(now, 3 if cfg["unit"] in ("ratio", "%") else 2),
                "chg_1d": _chg(1),
                "chg_5d": _chg(5),
                "chg_20d": _chg(20),
                "chg_60d": _chg(60),
                "spark": spark,
            }
        )

    return {
        "as_of_date": max(latest_dates) if latest_dates else "",
        "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "assets": items,
        "note": "跨資產訊號可能並存矛盾，本面板呈現原始相對表現，不強制歸納單一 Risk-on / Risk-off 標籤。",
    }


def run_integrity_checks(
    market: str,
    analytics: dict[str, Any],
    symbols_requested: int,
    symbols_succeeded: int,
    errors: list[str],
    source_freshness: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Automated V2.1 Data Health & Integrity Validation (10-Indicator Health Panel)."""
    checks: list[dict[str, Any]] = []
    stocks = analytics.get("stocks", [])
    official_eligible = max(symbols_requested, analytics.get("official_eligible_count", 0))
    official_raw = max(official_eligible, analytics.get("official_raw_count", 0))
    too_new = analytics.get("too_new_count", 0)
    stale_cnt = analytics.get("suspended_or_stale_count", 0)

    # 1. Universe Coverage
    univ_pct = round(100.0 * symbols_requested / max(1, official_eligible), 1)
    checks.append({
        "name": "universe_coverage",
        "label": "① 全市場普通股涵蓋率",
        "value": f"{univ_pct}%（{symbols_requested:,} / {official_eligible:,} 檔）",
        "status": "PASS" if univ_pct >= 95 else ("WARN" if univ_pct >= 80 else "FAIL"),
    })

    # 2. Price Completeness (separating new IPOs <25d, stale/suspended, download failures)
    denom_price = max(1, symbols_requested - too_new)
    price_pct = round(100.0 * symbols_succeeded / denom_price, 1)
    failed_cnt = max(0, symbols_requested - symbols_succeeded - too_new)
    checks.append({
        "name": "price_completeness",
        "label": "② 日線行情完整率",
        "value": f"{price_pct}%（有效 {symbols_succeeded:,}｜新上市<25日 {too_new}｜停牌/久未成交 {stale_cnt}｜失敗 {failed_cnt}）",
        "status": "PASS" if price_pct >= 90 else ("WARN" if price_pct >= 75 else "FAIL"),
    })

    # 3. 1H Intraday Coverage
    h1_total = sum(1 for s in stocks if s.get("has_1h"))
    h1_pct = round(100.0 * h1_total / max(1, len(stocks)), 1)
    rs80_stocks = [s for s in stocks if s.get("rs", 0) >= 80]
    h1_rs80 = sum(1 for s in rs80_stocks if s.get("has_1h"))
    h1_rs80_pct = round(100.0 * h1_rs80 / max(1, len(rs80_stocks)), 1)
    checks.append({
        "name": "h1_coverage",
        "label": "③ 1H K 線涵蓋率（全體 / RS≥80）",
        "value": f"全體 {h1_pct}%（{h1_total:,}/{len(stocks):,}）｜RS≥80 {h1_rs80_pct}%（{h1_rs80}/{len(rs80_stocks)}）",
        "status": "PASS" if h1_rs80_pct >= 85 else "WARN",
    })

    # 4. Real L2 Sub-Industry Coverage (excluding generic "（一般）" fallbacks)
    l2_real = sum(
        1 for s in stocks
        if (s.get("sub_industry") or "").strip()
        and not (s.get("sub_industry") or "").endswith("（一般）")
        and (s.get("sub_industry") or "") not in ("Other", "其他", "未分類")
    )
    l2_pct = round(100.0 * l2_real / max(1, len(stocks)), 1)
    checks.append({
        "name": "l2_subindustry_coverage",
        "label": "④ L2 次產業精細分類率",
        "value": f"{l2_pct}%（{l2_real:,} / {len(stocks):,} 檔）",
        "status": "PASS" if l2_pct >= 80 else "WARN",
    })

    # 5. L3/L4 Concept Coverage & RS>=80 Untagged
    concepts_list = analytics.get("concepts_data", {}).get("concepts", [])
    concepts_cnt = len(concepts_list)
    ranked_concepts_cnt = sum(1 for c in concepts_list if c.get("main_rank_eligible"))
    tagged_cnt = sum(1 for s in stocks if s.get("concepts"))
    l3_pct = round(100.0 * tagged_cnt / max(1, len(stocks)), 1)
    rs80_untagged = sum(1 for s in rs80_stocks if not s.get("concepts"))
    checks.append({
        "name": "concept_taxonomy",
        "label": "⑤ 概念標籤涵蓋與 RS≥80 未分類",
        "value": f"{concepts_cnt} 族群（主榜 {ranked_concepts_cnt}）｜涵蓋 {l3_pct}%（{tagged_cnt:,} 檔）｜RS≥80 未分類 {rs80_untagged} 檔",
        "status": "PASS" if concepts_cnt >= 50 else "WARN",
    })

    # 6. L1 Turnover Share Sum
    sectors = analytics.get("sectors", [])
    share_sum = round(sum(s["turnover_share"] for s in sectors), 2)
    checks.append({
        "name": "turnover_share_sum",
        "label": "⑥ L1 正式板塊成交額占比加總（互斥校驗）",
        "value": f"{share_sum:.2f}%",
        "status": "PASS" if 98.0 <= share_sum <= 102.0 else "WARN",
    })

    # 7. Price Sanity
    bad_px = sum(1 for s in stocks if not s["price"] or s["price"] <= 0)
    checks.append({
        "name": "price_sanity",
        "label": "⑦ 價格異常檢查（零值 / 空值）",
        "value": f"{bad_px} 檔異常",
        "status": "PASS" if bad_px == 0 else "FAIL",
    })

    if market == "tw":
        off_cnt = analytics.get("official_market", {}).get("total_stocks", 0)
        twse_cnt = sum(1 for s in stocks if (s.get("exchange") or "").upper() == "TWSE")
        tpex_cnt = sum(1 for s in stocks if (s.get("exchange") or "").upper() == "TPEX")
        board_ok = (len(stocks) >= 1500) and (twse_cnt >= 800) and (tpex_cnt >= 700)
        checks.append({
            "name": "tw_official_feed",
            "label": "⑧ 上市櫃官方行情與雙板母體校驗",
            "value": f"合計 {len(stocks):,} 檔（TWSE {twse_cnt:,} / TPEx {tpex_cnt:,}｜官方日報 {off_cnt:,}）",
            "status": "PASS" if board_ok else "FAIL",
        })

    statuses = {c["status"] for c in checks}
    overall = "FAIL" if "FAIL" in statuses else ("WARN" if "WARN" in statuses else "PASS")
    data_health = {
        "official_raw_count": official_raw,
        "official_eligible_count": official_eligible,
        "rs_valid_count": symbols_succeeded,
        "new_listing_count": too_new,
        "suspended_or_stale_count": stale_cnt,
        "download_failed_count": failed_cnt,
        "universe_coverage_pct": univ_pct,
        "price_completeness_pct": price_pct,
        "h1_count": h1_total,
        "h1_coverage_pct": h1_pct,
        "h1_rs80_count": h1_rs80,
        "h1_rs80_total": len(rs80_stocks),
        "h1_rs80_pct": h1_rs80_pct,
        "l2_real_count": l2_real,
        "l2_real_coverage_pct": l2_pct,
        "l3_tagged_count": tagged_cnt,
        "l3_concept_coverage_pct": l3_pct,
        "concepts_total": concepts_cnt,
        "concepts_ranked": ranked_concepts_cnt,
        "rs80_total": len(rs80_stocks),
        "rs80_untagged_count": rs80_untagged,
        "source_freshness": source_freshness or {},
    }
    return {
        "status": overall,
        "coverage_pct": price_pct,
        "coverage_3d": {
            "universe_coverage": {"count": symbols_requested, "official_eligible": official_eligible, "pct": univ_pct},
            "price_completeness": {"succeeded": symbols_succeeded, "requested": symbols_requested, "too_new": too_new, "stale": stale_cnt, "failed": failed_cnt, "pct": price_pct},
            "h1_coverage": {"count": h1_total, "total": len(stocks), "pct": h1_pct, "rs80_count": h1_rs80, "rs80_total": len(rs80_stocks), "rs80_pct": h1_rs80_pct},
        },
        "data_health": data_health,
        "error_count": len(errors),
        "as_of_date": analytics.get("as_of_date", ""),
        "checks": checks,
    }
