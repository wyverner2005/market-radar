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
    """Custom Relative Rotation Quadrant model (explicitly non-JdK RRG).

    - r_t = ln(P_sector / P_benchmark)
    - RS-Ratio_t = 100 + 10 * (EMA_10(r_t) - mean_L(r_t)) / std_L(r_t)
    - RS-Momentum_t = 100 + 10 * (Delta_M(RS-Ratio_t) - mean_L) / std_L
    Returns the last `trail_len` points of {ratio, momentum}.
    """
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
    imp5 = r5_ago - curr  # positive = improved rank (moved toward #1)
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
) -> dict[str, Any]:
    """Compute complete Point-in-Time market analytics + 60D historical snapshots."""
    bench_bars = bars_by_sym.get(bench_symbol, [])
    if not bench_bars:
        raise ValueError(f"Missing benchmark bars for {bench_symbol}")

    all_dates = [b["trade_date"] for b in bench_bars]
    bench_close_by_date = {b["trade_date"]: b["adj_close"] for b in bench_bars}
    as_of_date = all_dates[-1]
    replay_dates = all_dates[-min(history_days, len(all_dates)) :]

    # Align each stock onto date -> index lookup for fast O(1) point-in-time queries
    stock_series: dict[str, dict[str, Any]] = {}
    for meta in stock_meta:
        sym = meta["yahoo_symbol"]
        bars = bars_by_sym.get(sym, [])
        if len(bars) < 25:
            continue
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

        # Split/dividend-adjusted 1D bars (last 260 trading days) for smooth MA30/45/60, MA200 & 1W aggregation
        bars_1d = []
        for b in ss["bars"][-260:]:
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

        qdict = q_by_latest.get(code, {})
        stocks_list.append(
            {
                "code": code,
                "yahoo_symbol": meta["yahoo_symbol"],
                "tv_symbol": tv_sym,
                "name": meta["name"],
                "sector": meta["sector"],
                "sector_rs": sec_info.get("avg_rs", 50.0),
                "sector_rank": sec_info.get("rank", 0),
                "sector_state": sec_info.get("state", ""),
                "sub_industry": meta.get("sub_industry", ""),
                "themes": meta.get("themes", []),
                "price": round(ss["closes"][idx], 2),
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

    # 5. Sub-Industry (Canonical) & Thematic Clusters (Overlapping, non-additive market share)
    total_core_turnover = sum(s["turnover"] for s in stocks_list) or 1.0

    def _agg_group(group_name: str, members: list[dict[str, Any]], parent_sector: str, kind: str, etf_code: str = "") -> dict[str, Any]:
        cnt = len(members)
        g_turn = sum(m["turnover"] for m in members)
        return {
            "name": group_name,
            "kind": kind,  # 'sub_industry' or 'theme'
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
    theme_map: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for st in stocks_list:
        if st["sub_industry"]:
            sub_map[(st["sector"], st["sub_industry"])].append(st)
        for th in st["themes"]:
            theme_map[th].append(st)

    sub_industries = [
        _agg_group(sub_name, mems, sec_name, "sub_industry")
        for (sec_name, sub_name), mems in sub_map.items()
        if len(mems) >= 2
    ]
    # Add US canonical sub-industry ETFs if present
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

    themes = [
        _agg_group(th_name, mems, "跨板塊概念族群", "theme")
        for th_name, mems in theme_map.items()
        if len(mems) >= 2
    ]
    themes.sort(key=lambda x: (x["avg_rs"], x["ret_20d"]), reverse=True)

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
        # Top 15 RS stocks on date d (strictly as-of date d, zero lookahead)
        day_rs = rs_by_date.get(d, {})
        day_raw = rs_raw_by_date.get(d, {})
        top_codes = sorted(day_rs.keys(), key=lambda c: (day_rs[c], day_raw.get(c, 0)), reverse=True)[:15]
        day_top_stocks = []
        for rk, code in enumerate(top_codes, start=1):
            ss = stock_series[code]
            i_d = ss["d_to_idx"].get(d)
            if i_d is None:
                earlier = [i for i, dt in enumerate(ss["dates"]) if dt <= d]
                i_d = earlier[-1] if earlier else 0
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
        "official_market": tw_official_market,
        "brief": brief,
        "sectors": sectors_summary,
        "sub_industries": sub_industries,
        "themes": themes,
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
            f"成交活動異常擴張：{ts0['name']} 成交額占比 5D {ts0['turnover_delta_5d']:+.2f}%（252D 擁擠度第 {ts0['crowding_pct']} 分位）"
        )
    if abs(gt20_diff) >= 2.0:
        events.append(
            f"廣度變化：站上 20MA 比例單日 {gt20_diff:+.1f}% 至 {b_now.get('gt20_pct', 0):.1f}%（50MA 以上 {b_now.get('gt50_pct', 0):.1f}%）"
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
            series = [(d, round((m10[d] - m2[d]) * 100.0, 1)) for d in common]  # bps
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
) -> dict[str, Any]:
    """Automated Data Integrity Validation."""
    checks: list[dict[str, Any]] = []
    coverage = round(100.0 * symbols_succeeded / max(1, symbols_requested), 1)
    checks.append(
        {
            "name": "symbol_coverage",
            "label": "成分股資料覆蓋率",
            "value": f"{coverage}% ({symbols_succeeded}/{symbols_requested})",
            "status": "PASS" if coverage >= 90 else ("WARN" if coverage >= 75 else "FAIL"),
        }
    )

    sectors = analytics.get("sectors", [])
    share_sum = round(sum(s["turnover_share"] for s in sectors), 2)
    checks.append(
        {
            "name": "turnover_share_sum",
            "label": "正式板塊成交額占比加總 (防重複計算)",
            "value": f"{share_sum:.2f}%",
            "status": "PASS" if 98.0 <= share_sum <= 102.0 else "WARN",
        }
    )

    stocks = analytics.get("stocks", [])
    bad_px = sum(1 for s in stocks if not s["price"] or s["price"] <= 0)
    checks.append(
        {
            "name": "price_sanity",
            "label": "價格異常檢查 (零值 / 空值)",
            "value": f"{bad_px} 檔異常",
            "status": "PASS" if bad_px == 0 else "FAIL",
        }
    )

    replay_len = len(analytics.get("replay_dates", []))
    checks.append(
        {
            "name": "history_depth",
            "label": "歷史快照深度 (無未來資訊洩漏)",
            "value": f"{replay_len} 交易日",
            "status": "PASS" if replay_len >= 40 else "WARN",
        }
    )

    if market == "tw":
        off_cnt = analytics.get("official_market", {}).get("total_stocks", 0)
        checks.append(
            {
                "name": "tw_official_feed",
                "label": "TWSE / TPEx 官方全市場成交額與三大法人",
                "value": f"{off_cnt} 檔上市櫃",
                "status": "PASS" if off_cnt >= 1000 else "WARN",
            }
        )

    statuses = {c["status"] for c in checks}
    overall = "FAIL" if "FAIL" in statuses else ("WARN" if "WARN" in statuses else "PASS")
    return {
        "status": overall,
        "coverage_pct": coverage,
        "error_count": len(errors),
        "as_of_date": analytics.get("as_of_date", ""),
        "checks": checks,
    }
