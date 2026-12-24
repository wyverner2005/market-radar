"""Market Radar V2.0 — Full-Market & Concept Rotation Autonomous Daily ETL Pipeline.

Zero LLM calls. Designed for unattended GitHub Actions / cron execution.
Supports:
- Full-market Taiwan (~1,940+ TWSE+TPEx common stocks; zero ETL turnover cutoff)
- Full-market US (~5,200+ NYSE/NASDAQ/NYSE American common stocks + S&P 1500 GICS overlay)
- Independent versioned L1/L2/L3 Concept Taxonomy DB (`taxonomy/` -> SQLite)
- 5-Tier Dynamic 1H Priority Queue with 3-day rolling cache & time budget
- 32-shard chart bundles (220D adjusted 1D + dynamic 1H) + Alpha Radar JSON contract

Usage:
    python3 -m etl.run_pipeline --market all
    python3 -m etl.run_pipeline --market tw --respect-schedule
    python3 -m etl.run_pipeline --market us --respect-schedule --max-1h-seconds 150
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from .config import (
    EXTRA_BENCHMARK_SYMBOLS,
    GLOBAL_ASSETS,
    SITE_DATA_DIR,
    TW_CORE_STOCKS,
    US_CORE_STOCKS,
    US_GICS_SECTORS,
    US_SUBINDUSTRY_ETFS,
)
from .db import (
    detect_adj_jump,
    get_all_latest_bar_dates,
    get_conn,
    load_1h_cache_meta,
    record_pipeline_run,
    save_snapshot,
    sync_security_lifecycle,
    upsert_1h_bars,
    upsert_daily_bars,
)
from .fetchers import (
    fetch_tw_official_universe,
    fetch_us_full_universe,
    fetch_us_treasury_yields,
    fetch_yahoo_batch,
    fetch_yfinance_daily_chunked,
)
from .metrics import (
    build_alpha_radar_concepts,
    build_global_overview,
    build_market_analytics,
    run_integrity_checks,
)
from .taxonomy import (
    apply_tw_subindustry,
    get_external_source_freshness,
    load_taxonomy_files,
    resolve_market_concepts,
    sync_taxonomy_to_db,
)

NUM_CHART_SHARDS = 32
DEFAULT_MAX_1H_SECONDS = 120
P5_CACHE_FRESH_DAYS = 3


def shard_for_code(code: str, num_shards: int = NUM_CHART_SHARDS) -> int:
    """Deterministic shard bucket 0..31 matching frontend JS hash."""
    h = 0
    for ch in code:
        h = (h * 31 + ord(ch)) & 0xFFFFFFFF
    return h % num_shards


def _should_run_market_now(market: str) -> tuple[bool, str]:
    """Timezone & DST-aware guard for dual-cron GitHub Actions schedules."""
    now_utc = datetime.now(timezone.utc)
    if market == "tw":
        tw_now = now_utc.astimezone(ZoneInfo("Asia/Taipei"))
        if tw_now.weekday() >= 5:
            return False, f"TW weekend ({tw_now.strftime('%Y-%m-%d %H:%M TST')})"
        if tw_now.hour < 13:
            return False, f"Before TW market close ({tw_now.strftime('%H:%M TST')})"
        return True, f"TW post-close window ({tw_now.strftime('%Y-%m-%d %H:%M TST')})"
    if market == "us":
        ny_now = now_utc.astimezone(ZoneInfo("America/New_York"))
        if ny_now.weekday() >= 5:
            return False, f"US weekend ({ny_now.strftime('%Y-%m-%d %H:%M ET')})"
        if ny_now.hour < 16 or (ny_now.hour == 16 and ny_now.minute < 15):
            return False, f"Before US market close ({ny_now.strftime('%H:%M ET')})"
        return True, f"US post-close window ({ny_now.strftime('%Y-%m-%d %H:%M ET')})"
    return True, "Global cross-asset update"


def _cutoff_completed_date(market: str) -> str | None:
    """Return latest allowed completed trading date (prevents partial intraday daily bars)."""
    now_utc = datetime.now(timezone.utc)
    if market == "us":
        ny_now = now_utc.astimezone(ZoneInfo("America/New_York"))
        if ny_now.weekday() < 5 and (ny_now.hour < 16 or (ny_now.hour == 16 and ny_now.minute < 5)):
            return ny_now.strftime("%Y-%m-%d")
    elif market == "tw":
        tw_now = now_utc.astimezone(ZoneInfo("Asia/Taipei"))
        if tw_now.weekday() < 5 and (tw_now.hour < 13 or (tw_now.hour == 13 and tw_now.minute < 35)):
            return tw_now.strftime("%Y-%m-%d")
    return None


def _sync_yahoo_symbols_incremental(
    conn: sqlite3.Connection,
    symbols: list[str],
    force_full: bool = False,
    full_range: str = "2y",
    market: str = "global",
) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    """Fast chunked incremental daily OHLCV sync with split/dividend full-refetch."""
    exclude_date = _cutoff_completed_date(market)
    latest_dates = {} if force_full else get_all_latest_bar_dates(conn)
    need_full: list[str] = []
    need_inc: list[str] = []

    for sym in symbols:
        if sym in latest_dates:
            need_inc.append(sym)
        else:
            need_full.append(sym)

    fetched: dict[str, list[dict[str, Any]]] = {}
    errs: dict[str, str] = {}

    if need_full:
        print(f"  -> Bulk downloading {len(need_full)} new symbols ({full_range} history)...", flush=True)
        f1, e1 = fetch_yfinance_daily_chunked(need_full, period=full_range, chunk_size=100, threads=4)
        fetched.update(f1)
        errs.update(e1)

    if need_inc:
        print(f"  -> Incremental updating {len(need_inc)} cached symbols (1mo)...", flush=True)
        f2, e2 = fetch_yfinance_daily_chunked(need_inc, period="1mo", chunk_size=120, threads=4)
        fetched.update(f2)
        errs.update(e2)

    inc_set = set(need_inc)
    adj_refetch: list[str] = []
    for sym, bars in fetched.items():
        if exclude_date:
            bars = [b for b in bars if b["trade_date"] < exclude_date]
        if sym in inc_set and detect_adj_jump(conn, sym, bars):
            adj_refetch.append(sym)
        else:
            upsert_daily_bars(conn, sym, bars)

    if adj_refetch:
        print(f"  -> Corporate action detected on {len(adj_refetch)} symbols; re-fetching {full_range}...", flush=True)
        refetched, ref_errs = fetch_yfinance_daily_chunked(adj_refetch, period=full_range, chunk_size=80, threads=4)
        for sym, bars in refetched.items():
            if exclude_date:
                bars = [b for b in bars if b["trade_date"] < exclude_date]
            conn.execute("DELETE FROM ohlcv_daily WHERE symbol = ?", (sym,))
            upsert_daily_bars(conn, sym, bars)
        errs.update(ref_errs)

    conn.commit()

    # Bulk read full sorted history from SQLite cache in batched IN queries
    bars_by_sym: dict[str, list[dict[str, Any]]] = defaultdict(list)
    chunk_sz = 400
    for i in range(0, len(symbols), chunk_sz):
        batch = symbols[i : i + chunk_sz]
        ph = ",".join("?" for _ in batch)
        if exclude_date:
            rows = conn.execute(
                f"""
                SELECT symbol, trade_date, open, high, low, close, adj_close, volume, turnover
                FROM ohlcv_daily WHERE symbol IN ({ph}) AND trade_date < ?
                ORDER BY symbol ASC, trade_date ASC
                """,
                [*batch, exclude_date],
            ).fetchall()
        else:
            rows = conn.execute(
                f"""
                SELECT symbol, trade_date, open, high, low, close, adj_close, volume, turnover
                FROM ohlcv_daily WHERE symbol IN ({ph})
                ORDER BY symbol ASC, trade_date ASC
                """,
                batch,
            ).fetchall()
        for r in rows:
            bars_by_sym[r["symbol"]].append(
                {
                    "trade_date": r["trade_date"],
                    "open": r["open"],
                    "high": r["high"],
                    "low": r["low"],
                    "close": r["close"],
                    "adj_close": r["adj_close"],
                    "volume": r["volume"],
                    "turnover": r["turnover"],
                }
            )

    err_list = [f"{k}: {v}" for k, v in errs.items() if k not in bars_by_sym]
    return dict(bars_by_sym), err_list


def _is_cache_recent(updated_at_iso: str, max_days: int) -> bool:
    if not updated_at_iso:
        return False
    try:
        dt = datetime.fromisoformat(updated_at_iso.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - dt) <= timedelta(days=max_days)
    except Exception:
        return False


def _select_1h_priority_queue(
    stocks: list[dict[str, Any]],
    concepts: list[dict[str, Any]],
    watchlist_codes: set[str],
    cached_meta: dict[str, dict[str, Any]],
    max_p5_fetch: int = 250,
) -> tuple[list[str], dict[str, str], dict[str, int]]:
    """Build 5-tier dynamic 1H priority queue with 3-day rolling cache for P5.

    Tiers:
      P1: Watchlist / favorites (`taxonomy/watchlist_priority.json`) — always fresh
      P2: All stocks with RS >= 80 — always fresh
      P3: RS surge (rs_d5 >= +10 or rs_d20 >= +18) with liquidity — always fresh
      P4: Emerging / Accelerating concept members with liquidity — always fresh
      P5: Remaining liquid stocks sorted by 20D avg turnover — skip if cached within 3 days
    """
    tier_by_sym: dict[str, str] = {}
    to_fetch: list[str] = []
    tier_counts = {"P1": 0, "P2": 0, "P3": 0, "P4": 0, "P5": 0}

    def _enqueue(st: dict[str, Any], tier: str, allow_skip_recent: bool = False) -> bool:
        ys = st["yahoo_symbol"]
        if ys in tier_by_sym:
            return False
        tier_by_sym[ys] = tier
        tier_counts[tier] += 1
        if allow_skip_recent:
            cm = cached_meta.get(ys)
            if cm and len(cm.get("bars", [])) >= 5 and _is_cache_recent(cm.get("updated_at", ""), P5_CACHE_FRESH_DAYS):
                return False
        to_fetch.append(ys)
        return True

    # P1: Personal watchlist / priority list
    for st in stocks:
        if st["code"] in watchlist_codes:
            _enqueue(st, "P1")

    # P2: Full-market RS >= 80
    for st in stocks:
        if st.get("rs", 0) >= 80:
            _enqueue(st, "P2")

    # P3: Rapid RS improvers (5D >= +10 or 20D >= +18) with liquidity
    surge = sorted(
        [s for s in stocks if s.get("liquid") and (s.get("rs_d5", 0) >= 10 or s.get("rs_d20", 0) >= 18)],
        key=lambda x: (x.get("rs_d5", 0), x.get("rs_d20", 0)),
        reverse=True,
    )
    for st in surge[:260]:
        _enqueue(st, "P3")

    # P4: Early Rotation, Emerging & accelerating concept members
    emerging_cids = {
        c["concept_id"]
        for c in concepts
        if c.get("state") in ("族群萌芽", "新興強勢", "動能加速")
    }
    if not emerging_cids:
        emerging_cids = {c["concept_id"] for c in sorted(concepts, key=lambda x: x.get("rs_delta_5d", 0), reverse=True)[:8]}
    for st in stocks:
        if st.get("liquid") and any(cid in emerging_cids for cid in st.get("concepts", [])):
            _enqueue(st, "P4")

    # P5: Remaining liquid stocks by 20D avg turnover (rolling 3-day cache reuse)
    p5_fetched = 0
    for st in sorted([s for s in stocks if s.get("liquid")], key=lambda x: x.get("t20_avg", 0), reverse=True):
        if st["yahoo_symbol"] in tier_by_sym:
            continue
        cm = cached_meta.get(st["yahoo_symbol"])
        if cm and len(cm.get("bars", [])) >= 5 and _is_cache_recent(cm.get("updated_at", ""), P5_CACHE_FRESH_DAYS):
            tier_by_sym[st["yahoo_symbol"]] = "P5"
            tier_counts["P5"] += 1
            continue
        if p5_fetched < max_p5_fetch:
            if _enqueue(st, "P5", allow_skip_recent=False):
                p5_fetched += 1

    return to_fetch, tier_by_sym, tier_counts


def _sync_1h_dynamic(
    conn: sqlite3.Connection,
    to_fetch: list[str],
    tier_by_sym: dict[str, str],
    cached_meta: dict[str, dict[str, Any]],
    max_seconds: int = DEFAULT_MAX_1H_SECONDS,
) -> dict[str, dict[str, Any]]:
    """Fetch prioritized 1H bars within time budget and merge with rolling SQLite cache."""
    merged = {k: dict(v) for k, v in cached_meta.items()}
    if not to_fetch or max_seconds <= 0:
        return merged

    fetched, _ = fetch_yahoo_batch(
        to_fetch,
        interval="60m",
        default_range="3mo",
        max_workers=4,
        pace_sec=0.052,
        max_seconds=float(max_seconds),
    )
    for sym, bars in fetched.items():
        trimmed = bars[-180:]
        tier = tier_by_sym.get(sym, "")
        updated_at = upsert_1h_bars(conn, sym, trimmed, tier=tier)
        merged[sym] = {
            "updated_at": updated_at,
            "tier": tier,
            "bars": [[b["t"], b["o"], b["h"], b["l"], b["c"], b["v"]] for b in trimmed],
        }
    conn.commit()
    return merged


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


def _export_alpha_radar_contract(tax: dict[str, Any]) -> None:
    """Merge latest concepts_tw.json + concepts_us.json into site/data/alpha_radar_concepts.json."""
    tw_path = SITE_DATA_DIR / "concepts_tw.json"
    us_path = SITE_DATA_DIR / "concepts_us.json"
    tw_c = json.loads(tw_path.read_text(encoding="utf-8")) if tw_path.exists() else None
    us_c = json.loads(us_path.read_text(encoding="utf-8")) if us_path.exists() else None
    contract = build_alpha_radar_concepts(tw_c, us_c, tax.get("cross_market_pairs", []))
    _write_json(SITE_DATA_DIR / "alpha_radar_concepts.json", contract)


def run_tw_pipeline(
    conn: sqlite3.Connection,
    tax: dict[str, Any],
    force_full: bool = False,
    history_days: int = 60,
    max_1h_seconds: int = DEFAULT_MAX_1H_SECONDS,
) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc).isoformat()
    print("[TW] Fetching official TWSE/TPEx full-market quotes, shares/capital, sectors & T86 flows...", flush=True)
    official = fetch_tw_official_universe()
    errors: list[str] = list(official["errors"])

    if official["daily_rows"]:
        conn.executemany(
            """
            INSERT INTO tw_official_daily
                (trade_date, code, name, board, sector, close, change, change_pct, volume, trade_value)
            VALUES (:trade_date, :code, :name, :board, :sector, :close, :change, :change_pct, :volume, :trade_value)
            ON CONFLICT(trade_date, code) DO UPDATE SET
                close=excluded.close, change=excluded.change, change_pct=excluded.change_pct,
                volume=excluded.volume, trade_value=excluded.trade_value, sector=excluded.sector
            """,
            official["daily_rows"],
        )
    if official["inst_rows"]:
        conn.executemany(
            """
            INSERT INTO tw_institutional
                (trade_date, code, foreign_net, trust_net, dealer_net, total_net)
            VALUES (:trade_date, :code, :foreign_net, :trust_net, :dealer_net, :total_net)
            ON CONFLICT(trade_date, code) DO UPDATE SET
                foreign_net=excluded.foreign_net, trust_net=excluded.trust_net,
                dealer_net=excluded.dealer_net, total_net=excluded.total_net
            """,
            official["inst_rows"],
        )
    if official["tpex_idx_bars"]:
        upsert_daily_bars(conn, "TPEX:TWOII", official["tpex_idx_bars"])
    conn.commit()

    official_rows = official["daily_rows"]
    if not official_rows:
        latest_d = conn.execute("SELECT MAX(trade_date) FROM tw_official_daily").fetchone()[0]
        if latest_d:
            official_rows = [
                dict(r)
                for r in conn.execute("SELECT * FROM tw_official_daily WHERE trade_date = ?", (latest_d,)).fetchall()
            ]

    # Build FULL Taiwan universe (ALL TWSE + TPEx common stocks; NO ETL turnover cutoff)
    meta_by_code: dict[str, dict[str, Any]] = {}
    for row in official_rows:
        code = row["code"]
        suffix = ".TW" if row.get("board") == "TWSE" else ".TWO"
        meta_by_code[code] = {
            "code": code,
            "yahoo_symbol": f"{code}{suffix}",
            "name": row.get("name") or code,
            "exchange": row.get("board") or "TWSE",
            "sector": row.get("sector") or "其他",
            "sub_industry": "",
            "market_cap": float(row.get("market_cap") or 0.0),
            "listing_date": row.get("listing_date") or "",
            "themes": [],
        }

    # Preserve TW_CORE_STOCKS fallback metadata only if missing
    for code, suffix, name, sector, sub_ind, _themes in TW_CORE_STOCKS:
        if code in meta_by_code:
            if sub_ind and not meta_by_code[code]["sub_industry"]:
                meta_by_code[code]["sub_industry"] = sub_ind
        else:
            meta_by_code[code] = {
                "code": code,
                "yahoo_symbol": f"{code}{suffix}",
                "name": name,
                "exchange": "TWSE" if suffix == ".TW" else "TPEX",
                "sector": sector,
                "sub_industry": sub_ind,
                "market_cap": 0.0,
                "listing_date": "",
                "themes": [],
            }

    stock_meta = list(meta_by_code.values())
    apply_tw_subindustry(stock_meta, tax)
    seen_date = official["twse_date"] or official["tpex_date"] or datetime.now(timezone.utc).strftime("%Y-%m-%d")

    lifecycle = sync_security_lifecycle(conn, "tw", stock_meta, seen_date, min_full_count=1500)
    active_concepts, eligible_mems, candidate_mems = resolve_market_concepts("tw", tax, stock_meta, seen_date)
    auto_only = [m for m in eligible_mems if m.get("review_status") in ("AUTO_RULE", "AUTO_TPEX")]
    sync_taxonomy_to_db(conn, tax, market="tw", auto_memberships=auto_only)
    conn.commit()

    symbols = ["^TWII"] + [m["yahoo_symbol"] for m in stock_meta]
    print(f"[TW] Full-market universe: {len(stock_meta)} common stocks (lifecycle={lifecycle}). Syncing daily OHLCV...", flush=True)
    bars_by_sym, yf_errs = _sync_yahoo_symbols_incremental(conn, symbols, force_full=force_full, market="tw")
    errors.extend(yf_errs)

    print(f"[TW] Computing full-market RS, 33 L1 sectors, {len(active_concepts)} L3/L4 concepts & 60D PIT replay...", flush=True)
    analytics = build_market_analytics(
        market="tw",
        stock_meta=stock_meta,
        bars_by_sym=bars_by_sym,
        bench_symbol="^TWII",
        tw_official_daily=official_rows,
        tw_inst_rows=official["inst_rows"],
        history_days=history_days,
        concepts_def=active_concepts,
        concept_memberships=eligible_mems,
        candidate_memberships=candidate_mems,
        official_eligible_count=official.get("official_eligible_count") or len(stock_meta),
        official_raw_count=official.get("official_raw_count") or official.get("official_eligible_count") or len(stock_meta),
    )

    all_y_syms = [s["yahoo_symbol"] for s in analytics["stocks"]]
    cached_1h = load_1h_cache_meta(conn, all_y_syms)
    wl_tw = set(tax.get("watchlist_priority", {}).get("tw", []))
    to_fetch_1h, tier_by_sym, tier_counts = _select_1h_priority_queue(
        analytics["stocks"],
        analytics["concepts_data"].get("concepts", []),
        wl_tw,
        cached_1h,
        max_p5_fetch=250,
    )
    print(f"[TW] Dynamic 1H queue: fetching {len(to_fetch_1h)} symbols (tiers={tier_counts}, budget={max_1h_seconds}s)...", flush=True)
    merged_1h = _sync_1h_dynamic(conn, to_fetch_1h, tier_by_sym, cached_1h, max_seconds=max_1h_seconds)

    for st in analytics["stocks"]:
        ys = st["yahoo_symbol"]
        entry = merged_1h.get(ys)
        b1h = entry["bars"] if entry else []
        st["bars_1h"] = b1h
        st["has_1h"] = len(b1h) >= 5
        st["h1_updated_at"] = (entry["updated_at"][:16] + "Z") if (entry and entry.get("updated_at")) else ""
        st["h1_tier"] = tier_by_sym.get(ys) or (entry.get("tier", "") if entry else "")
        st["sh"] = shard_for_code(st["code"])

    ext_fresh = get_external_source_freshness(tax)
    tw_freshness = {
        "twse_tpex_daily": official["twse_date"] or official["tpex_date"] or analytics["as_of_date"],
        "t86_institutional": official["t86_date"] or analytics["as_of_date"],
        "yahoo_daily_1d": analytics["as_of_date"],
        "tpex_industry_chain": (ext_fresh["tpex_industry_chain"].get("updated_at_utc") or "")[:10],
        "unified_taxonomy": ext_fresh.get("unified_taxonomy_updated_at", ""),
    }
    integrity = run_integrity_checks(
        market="tw",
        analytics=analytics,
        symbols_requested=len(stock_meta),
        symbols_succeeded=len(analytics["stocks"]),
        errors=errors,
        source_freshness=tw_freshness,
    )
    analytics["integrity"] = integrity
    analytics["universe_mode"] = "full_market_v2.1"
    analytics["chart_shards"] = NUM_CHART_SHARDS
    c3d = integrity["coverage_3d"]
    dh = integrity["data_health"]
    analytics["sources"] = {
        "official_daily_date": official["twse_date"] or official["tpex_date"],
        "t86_institutional_date": official["t86_date"],
        "price_history": "TWSE / TPEx OpenAPI + Yahoo Finance (Split/Div Adjusted, 220D)",
        "intraday_1h_coverage": f"Dynamic P1-P5: {c3d['h1_coverage']['count']} 檔 ({c3d['h1_coverage']['pct']}%)｜RS≥80 覆蓋 {c3d['h1_coverage']['rs80_pct']}%",
        "taxonomy": f"Unified Theme DB v2.1 + TPEx 產業價值鏈 ({dh['concepts_total']} 族群，L2 {dh['l2_real_coverage_pct']}%，L3 {dh['l3_concept_coverage_pct']}%)",
    }

    save_snapshot(conn, "tw", analytics["as_of_date"], {k: v for k, v in analytics.items() if k not in ("stocks", "concepts_data")})
    record_pipeline_run(
        conn,
        market="tw",
        started_at=started_at,
        status="SUCCESS",
        as_of_date=analytics["as_of_date"],
        symbols_requested=len(stock_meta),
        symbols_succeeded=len(analytics["stocks"]),
        integrity=integrity,
        errors=errors,
    )
    _export_market_sharded("tw", analytics)
    _export_alpha_radar_contract(tax)
    print(
        f"[TW] Done. as_of={analytics['as_of_date']}, stocks={len(analytics['stocks'])}/{len(stock_meta)}, "
        f"L2={dh['l2_real_coverage_pct']}%, L3={dh['l3_concept_coverage_pct']}% ({dh['concepts_total']} concepts), "
        f"1H={c3d['h1_coverage']['count']} (RS>=80: {c3d['h1_coverage']['rs80_pct']}%), integrity={integrity['status']}",
        flush=True,
    )
    return analytics


def run_us_pipeline(
    conn: sqlite3.Connection,
    tax: dict[str, Any],
    force_full: bool = False,
    history_days: int = 60,
    max_1h_seconds: int = DEFAULT_MAX_1H_SECONDS,
) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc).isoformat()
    errors: list[str] = []

    sector_etf_map = {s["name"]: s["code"] for s in US_GICS_SECTORS}
    etf_symbols = [s["code"] for s in US_GICS_SECTORS] + [s["code"] for s in US_SUBINDUSTRY_ETFS] + EXTRA_BENCHMARK_SYMBOLS

    print("[US] Fetching full-market US common stock universe (Nasdaq Trader + US-Stock-Symbols + S&P 1500 GICS)...", flush=True)
    us_univ, us_stats, univ_errs = fetch_us_full_universe()
    errors.extend(univ_errs)

    meta_by_code: dict[str, dict[str, Any]] = {}
    for item in us_univ:
        meta_by_code[item["code"]] = item

    # Fallback to cached SQLite US universe if exchange directory failed
    if len(meta_by_code) < 1000:
        cached_rows = conn.execute("SELECT * FROM dim_securities WHERE market = 'us' AND status = 'ACTIVE'").fetchall()
        for r in cached_rows:
            if r["code"] not in meta_by_code:
                meta_by_code[r["code"]] = {
                    "code": r["code"],
                    "yahoo_symbol": r["yahoo_symbol"],
                    "name": r["name"],
                    "exchange": r["exchange"] or "",
                    "sector": r["sector"],
                    "sub_industry": r["sub_industry"] or "",
                    "market_cap": float(r["market_cap"] or 0.0),
                    "listing_date": r["first_seen_date"] or "",
                    "themes": [],
                }

    # Ensure curated core leaders present
    for ticker, name, gics_sector, sub_ind, _themes in US_CORE_STOCKS:
        if ticker in meta_by_code:
            if not meta_by_code[ticker].get("sub_industry") and sub_ind:
                meta_by_code[ticker]["sub_industry"] = sub_ind
        else:
            meta_by_code[ticker] = {
                "code": ticker,
                "yahoo_symbol": ticker.replace(".", "-"),
                "name": name,
                "exchange": "NASDAQ",
                "sector": gics_sector,
                "sub_industry": sub_ind,
                "market_cap": 0.0,
                "listing_date": "",
                "themes": [],
            }

    stock_meta = list(meta_by_code.values())
    today_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    lifecycle = sync_security_lifecycle(conn, "us", stock_meta, today_iso, min_full_count=3500)
    active_concepts, eligible_mems, candidate_mems = resolve_market_concepts("us", tax, stock_meta, today_iso)
    auto_only = [m for m in eligible_mems if m.get("review_status") in ("AUTO_RULE", "AUTO_ETF_VERIFIED")]
    sync_taxonomy_to_db(conn, tax, market="us", auto_memberships=auto_only)
    conn.commit()

    all_symbols = sorted(set(etf_symbols + [m["yahoo_symbol"] for m in stock_meta]))
    print(
        f"[US] Full-market universe: {len(stock_meta)} common stocks ({us_stats.get('exchange_counts')}, lifecycle={lifecycle}) + {len(etf_symbols)} ETFs. Syncing daily OHLCV...",
        flush=True,
    )
    bars_by_sym, yf_errs = _sync_yahoo_symbols_incremental(conn, all_symbols, force_full=force_full, market="us")
    errors.extend(yf_errs)

    print(f"[US] Computing full-market RS, GICS 11 rotation, {len(active_concepts)} L3/L4 concepts & 60D PIT replay...", flush=True)
    analytics = build_market_analytics(
        market="us",
        stock_meta=stock_meta,
        bars_by_sym=bars_by_sym,
        bench_symbol="SPY",
        sector_etf_map=sector_etf_map,
        sub_etf_list=US_SUBINDUSTRY_ETFS,
        history_days=history_days,
        concepts_def=active_concepts,
        concept_memberships=eligible_mems,
        candidate_memberships=candidate_mems,
        official_eligible_count=us_stats.get("official_eligible_count") or len(stock_meta),
        official_raw_count=us_stats.get("raw_directory_count") or us_stats.get("official_eligible_count") or len(stock_meta),
    )

    all_y_syms = [s["yahoo_symbol"] for s in analytics["stocks"]]
    cached_1h = load_1h_cache_meta(conn, all_y_syms)
    wl_us = set(tax.get("watchlist_priority", {}).get("us", []))
    to_fetch_1h, tier_by_sym, tier_counts = _select_1h_priority_queue(
        analytics["stocks"],
        analytics["concepts_data"].get("concepts", []),
        wl_us,
        cached_1h,
        max_p5_fetch=300,
    )
    print(f"[US] Dynamic 1H queue: fetching {len(to_fetch_1h)} symbols (tiers={tier_counts}, budget={max_1h_seconds}s)...", flush=True)
    merged_1h = _sync_1h_dynamic(conn, to_fetch_1h, tier_by_sym, cached_1h, max_seconds=max_1h_seconds)

    for st in analytics["stocks"]:
        ys = st["yahoo_symbol"]
        entry = merged_1h.get(ys)
        b1h = entry["bars"] if entry else []
        st["bars_1h"] = b1h
        st["has_1h"] = len(b1h) >= 5
        st["h1_updated_at"] = (entry["updated_at"][:16] + "Z") if (entry and entry.get("updated_at")) else ""
        st["h1_tier"] = tier_by_sym.get(ys) or (entry.get("tier", "") if entry else "")
        st["sh"] = shard_for_code(st["code"])

    ext_fresh = get_external_source_freshness(tax)
    us_freshness = {
        "nasdaq_nyse_directory": today_iso,
        "yahoo_daily_1d": analytics["as_of_date"],
        "us_thematic_etfs": (ext_fresh["us_thematic_etfs"].get("updated_at_utc") or "")[:10],
        "unified_taxonomy": ext_fresh.get("unified_taxonomy_updated_at", ""),
    }
    integrity = run_integrity_checks(
        market="us",
        analytics=analytics,
        symbols_requested=len(stock_meta),
        symbols_succeeded=len(analytics["stocks"]),
        errors=errors,
        source_freshness=us_freshness,
    )
    analytics["integrity"] = integrity
    analytics["universe_mode"] = "full_market_v2.1"
    analytics["chart_shards"] = NUM_CHART_SHARDS
    analytics["exchange_counts"] = us_stats.get("exchange_counts", {})
    c3d = integrity["coverage_3d"]
    dh = integrity["data_health"]
    analytics["sources"] = {
        "universe": "NYSE + NASDAQ + NYSE American Common Stocks + S&P Composite 1500 GICS",
        "sector_etfs": "SPDR GICS 11 Sector ETFs (XLK-XLB)",
        "price_history": "Yahoo Finance (Split & Dividend Adjusted, 220D)",
        "intraday_1h_coverage": f"Dynamic P1-P5: {c3d['h1_coverage']['count']} 檔 ({c3d['h1_coverage']['pct']}%)｜RS≥80 覆蓋 {c3d['h1_coverage']['rs80_pct']}%",
        "taxonomy": f"Unified Theme DB v2.1 + 18 主題 ETF ({dh['concepts_total']} 族群，L2 {dh['l2_real_coverage_pct']}%，L3 {dh['l3_concept_coverage_pct']}%)",
    }

    save_snapshot(conn, "us", analytics["as_of_date"], {k: v for k, v in analytics.items() if k not in ("stocks", "concepts_data")})
    record_pipeline_run(
        conn,
        market="us",
        started_at=started_at,
        status="SUCCESS",
        as_of_date=analytics["as_of_date"],
        symbols_requested=len(stock_meta),
        symbols_succeeded=len(analytics["stocks"]),
        integrity=integrity,
        errors=errors,
    )
    _export_market_sharded("us", analytics)
    _export_alpha_radar_contract(tax)
    print(
        f"[US] Done. as_of={analytics['as_of_date']}, stocks={len(analytics['stocks'])}/{len(stock_meta)}, "
        f"L2={dh['l2_real_coverage_pct']}%, L3={dh['l3_concept_coverage_pct']}% ({dh['concepts_total']} concepts), "
        f"1H={c3d['h1_coverage']['count']} (RS>=80: {c3d['h1_coverage']['rs80_pct']}%), integrity={integrity['status']}",
        flush=True,
    )
    return analytics


def run_global_pipeline(conn: sqlite3.Connection, force_full: bool = False) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc).isoformat()
    errors: list[str] = []

    print("[GLOBAL] Fetching official U.S. Treasury 2Y/10Y Yield Curve CSV...", flush=True)
    tr_bars, tr_errs = fetch_us_treasury_yields()
    errors.extend(tr_errs)
    for k, bars in tr_bars.items():
        upsert_daily_bars(conn, k, bars)
    conn.commit()

    yahoo_syms = sorted(
        {
            a["symbol"]
            for a in GLOBAL_ASSETS
            if not a["symbol"].startswith(("TREASURY:", "DERIVED:", "RATIO:", "TPEX:"))
        }
        | set(EXTRA_BENCHMARK_SYMBOLS)
        | {"XLY", "XLP"}
    )
    print(f"[GLOBAL] Syncing {len(yahoo_syms)} cross-asset symbols incrementally...", flush=True)
    bars_by_sym, yf_errs = _sync_yahoo_symbols_incremental(conn, yahoo_syms, force_full=force_full, market="global")
    errors.extend(yf_errs)

    for special in ("TREASURY:US2Y", "TREASURY:US10Y", "TPEX:TWOII"):
        rows = conn.execute(
            "SELECT trade_date, open, high, low, close, adj_close, volume, turnover FROM ohlcv_daily WHERE symbol = ? ORDER BY trade_date ASC",
            (special,),
        ).fetchall()
        if rows:
            bars_by_sym[special] = [dict(r) for r in rows]

    overview = build_global_overview(GLOBAL_ASSETS, bars_by_sym)
    integrity = {
        "status": "PASS" if len(overview["assets"]) >= 22 else "WARN",
        "coverage_pct": round(100.0 * len(overview["assets"]) / len(GLOBAL_ASSETS), 1),
        "error_count": len(errors),
        "as_of_date": overview["as_of_date"],
        "checks": [
            {
                "name": "global_coverage",
                "label": "跨資產覆蓋率",
                "value": f"{len(overview['assets'])}/{len(GLOBAL_ASSETS)} 指標",
                "status": "PASS" if len(overview["assets"]) >= 22 else "WARN",
            }
        ],
    }
    overview["integrity"] = integrity
    save_snapshot(conn, "global", overview["as_of_date"], overview)
    record_pipeline_run(
        conn,
        market="global",
        started_at=started_at,
        status="SUCCESS",
        as_of_date=overview["as_of_date"],
        symbols_requested=len(GLOBAL_ASSETS),
        symbols_succeeded=len(overview["assets"]),
        integrity=integrity,
        errors=errors,
    )
    _write_json(SITE_DATA_DIR / "global.json", overview)
    print(f"[GLOBAL] Done. as_of={overview['as_of_date']}, assets={len(overview['assets'])}, integrity={integrity['status']}", flush=True)
    return overview


def _export_market_sharded(market: str, analytics: dict[str, Any]) -> None:
    """Export lightweight latest JSON + concepts JSON + 32 sharded chart bundles + Top 150 warm bundle."""
    light_stocks: list[dict[str, Any]] = []
    top_bundle: dict[str, Any] = {}
    shards: list[dict[str, Any]] = [{} for _ in range(NUM_CHART_SHARDS)]

    for idx, st in enumerate(analytics["stocks"]):
        code = st["code"]
        sh = st.get("sh", shard_for_code(code))
        entry = {"d1": st["bars_1d"]}
        if st.get("bars_1h"):
            entry["h1"] = st["bars_1h"]
        shards[sh][code] = entry
        if idx < 150:
            top_bundle[code] = entry

        light = {k: v for k, v in st.items() if k not in ("bars_1d", "bars_1h")}
        light_stocks.append(light)

    latest_payload = {
        k: v for k, v in analytics.items() if k not in ("stocks", "replay_snapshots", "concepts_data")
    }
    latest_payload["stocks"] = light_stocks
    _write_json(SITE_DATA_DIR / f"latest_{market}.json", latest_payload)

    # Dedicated L3 Concept Rotation & 60D Matrix bundle
    if analytics.get("concepts_data"):
        _write_json(SITE_DATA_DIR / f"concepts_{market}.json", analytics["concepts_data"])

    # 32 Sharded charts directory: site/data/charts/{market}/top.json + s0..s31.json
    chart_dir = SITE_DATA_DIR / "charts" / market
    _write_json(chart_dir / "top.json", top_bundle)
    for i, sh_obj in enumerate(shards):
        _write_json(chart_dir / f"s{i}.json", sh_obj)

    legacy = SITE_DATA_DIR / f"charts_{market}.json"
    if legacy.exists():
        legacy.unlink()

    # Point-in-Time Replay bundle (now includes top_concepts per date)
    _write_json(
        SITE_DATA_DIR / f"replay_{market}.json",
        {
            "market": market,
            "dates": analytics["replay_dates"],
            "snapshots": analytics["replay_snapshots"],
        },
    )

    snap_dir = SITE_DATA_DIR / "snapshots" / analytics["as_of_date"]
    _write_json(snap_dir / f"{market}.json", analytics["replay_snapshots"].get(analytics["as_of_date"], {}))


def run_crypto_pipeline(force_full: bool = False, max_workers: int = 10) -> dict[str, Any]:
    """Autonomous Binance USDT-M Perpetual Futures hourly pipeline (Zero LLM, separate SQLite)."""
    from .crypto_db import (
        get_crypto_conn,
        get_latest_kline_times,
        load_klines_bulk,
        load_prior_oi_map,
        prune_old_crypto_data,
        record_crypto_pipeline_run,
        save_rs_history,
        upsert_crypto_klines,
        upsert_crypto_symbols,
        upsert_oi_snapshots,
    )
    from .crypto_fetchers import (
        BinanceFapiClient,
        fetch_24h_tickers_and_funding,
        fetch_klines_incremental_batch,
        fetch_oi_hist_4h_batch,
        fetch_open_interest_batch,
        fetch_usdt_perpetual_universe,
    )
    from .crypto_metrics import build_crypto_analytics

    started_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ts_hour_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:00:00Z")
    errors: list[str] = []

    client = BinanceFapiClient()
    conn = get_crypto_conn()
    try:
        print("[CRYPTO] Fetching Binance USDT-M Perpetual active contract universe...", flush=True)
        universe, uni_meta = fetch_usdt_perpetual_universe(client)
        symbols = [u["symbol"] for u in universe]
        valid_set = set(symbols)
        upsert_crypto_symbols(conn, universe)
        conn.commit()
        print(
            f"[CRYPTO] Universe: {len(symbols)} USDT Perpetuals "
            f"(base={uni_meta['base_url_used']}, excluded={uni_meta['excluded']})",
            flush=True,
        )

        print("[CRYPTO] Fetching 24H tickers & premiumIndex/funding...", flush=True)
        tickers, funding = fetch_24h_tickers_and_funding(client, valid_set)

        # Incremental closed-candle klines sync (1D, 4H, 30M)
        for iv, full_lim, inc_lim in [("1d", 200, 10), ("4h", 200, 18), ("30m", 180, 24)]:
            latest_map = {} if force_full else get_latest_kline_times(conn, iv)
            new_cnt = sum(1 for s in symbols if s not in latest_map)
            inc_cnt = len(symbols) - new_cnt
            print(f"[CRYPTO] Syncing {iv} closed klines (new={new_cnt}, inc={inc_cnt})...", flush=True)
            fetched, k_errs = fetch_klines_incremental_batch(
                client,
                symbols,
                interval=iv,
                latest_open_ms_map=latest_map,
                full_limit=full_lim,
                inc_limit=inc_lim,
                max_workers=max_workers,
            )
            errors.extend(k_errs)
            for sym, bars in fetched.items():
                upsert_crypto_klines(conn, sym, iv, bars)
            conn.commit()

        # Fetch current Open Interest across universe
        mark_prices = {
            s: (funding.get(s, {}).get("mark_price") or tickers.get(s, {}).get("last_price") or 0.0)
            for s in symbols
        }
        print(f"[CRYPTO] Fetching Open Interest for {len(symbols)} contracts...", flush=True)
        oi_now, oi_errs = fetch_open_interest_batch(client, symbols, mark_prices, max_workers=max_workers)
        errors.extend(oi_errs)

        oi_rows = [
            {
                "symbol": s,
                "oi_qty": oi_now.get(s, {}).get("oi_qty"),
                "oi_usdt": oi_now.get(s, {}).get("oi_usdt"),
                "funding_rate": funding.get(s, {}).get("funding_rate"),
                "mark_price": mark_prices.get(s),
                "quote_vol_24h": tickers.get(s, {}).get("quote_vol_24h"),
            }
            for s in symbols
        ]
        upsert_oi_snapshots(conn, ts_hour_utc, oi_rows)
        conn.commit()

        oi_prior_4h = load_prior_oi_map(conn, ts_hour_utc, hours_back=4)
        oi_prior_24h = load_prior_oi_map(conn, ts_hour_utc, hours_back=24)

        # Bootstrap 4H/24H OI change from Binance openInterestHist for top 140 liquid symbols when SQLite lacks history
        need_oi_boot = [
            s
            for s in sorted(symbols, key=lambda x: -(tickers.get(x, {}).get("quote_vol_24h") or 0.0))[:140]
            if s not in oi_prior_4h or s not in oi_prior_24h
        ]
        oi_hist_fallback: dict[str, dict[str, float | None]] = {}
        if need_oi_boot:
            print(f"[CRYPTO] Bootstrapping 4H/24H OI history for {len(need_oi_boot)} active contracts...", flush=True)
            oi_hist_fallback = fetch_oi_hist_4h_batch(client, need_oi_boot, max_workers=8)

        # Load full cached closed bars for analytics
        bars_1d = load_klines_bulk(conn, symbols, "1d", max_bars=220)
        bars_4h = load_klines_bulk(conn, symbols, "4h", max_bars=200)
        bars_30m = load_klines_bulk(conn, symbols, "30m", max_bars=180)

        latest_payload, rs_hist_payload, chart_idx_payload, top_bundle, shards = build_crypto_analytics(
            universe=universe,
            universe_meta=uni_meta,
            tickers=tickers,
            funding=funding,
            oi_now=oi_now,
            oi_prior_4h=oi_prior_4h,
            oi_prior_24h=oi_prior_24h,
            oi_hist_fallback=oi_hist_fallback,
            bars_1d_by_sym=bars_1d,
            bars_4h_by_sym=bars_4h,
            bars_30m_by_sym=bars_30m,
            errors=errors,
        )

        save_rs_history(conn, ts_hour_utc, latest_payload["as_of_date"], latest_payload["stocks"])
        record_crypto_pipeline_run(
            conn,
            started_at=started_at,
            status="SUCCESS",
            as_of_utc=latest_payload["as_of_4h_utc"],
            as_of_date=latest_payload["as_of_date"],
            symbols_requested=len(symbols),
            symbols_succeeded=len(latest_payload["stocks"]),
            integrity=latest_payload["integrity"],
            errors=errors,
        )
        prune_old_crypto_data(conn)

        # Export standardized V3 Crypto JSONs & 16 chart shards
        _write_json(SITE_DATA_DIR / "latest_crypto.json", latest_payload)
        _write_json(SITE_DATA_DIR / "crypto_rs_history.json", rs_hist_payload)
        _write_json(SITE_DATA_DIR / "crypto_chart_index.json", chart_idx_payload)
        chart_dir = SITE_DATA_DIR / "charts" / "crypto"
        _write_json(chart_dir / "top.json", top_bundle)
        for i, sh_obj in enumerate(shards):
            _write_json(chart_dir / f"s{i}.json", sh_obj)

        _merge_crypto_into_manifest(latest_payload, errors)
        print(
            f"[CRYPTO] Done. as_of_4h={latest_payload['as_of_4h_utc']}, "
            f"contracts={len(latest_payload['stocks'])}/{len(symbols)}, "
            f"integrity={latest_payload['integrity']['status']}, errors={len(errors)}",
            flush=True,
        )
        return latest_payload
    finally:
        conn.close()


def _merge_crypto_into_manifest(latest_payload: dict[str, Any], errors: list[str]) -> None:
    """Safely update markets.crypto in site/data/manifest.json without touching TW/US/Global entries."""
    manifest_path = SITE_DATA_DIR / "manifest.json"
    existing: dict[str, Any] = {}
    if manifest_path.exists():
        try:
            existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        except Exception:
            existing = {}
    if not existing:
        existing = {
            "schema_version": "3.0",
            "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "autonomous_mode": "Python 3.12 + TWSE/TPEx + Nasdaq Trader + Binance FAPI + SQLite Cache + GitHub Actions (Zero LLM)",
            "universe_tier": "Full-Market V3 (TW + US + Binance USDT Perpetuals)",
            "markets": {},
        }
    existing["schema_version"] = "3.0"
    existing["generated_at_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    existing.setdefault("markets", {})
    integ = latest_payload.get("integrity", {})
    req = latest_payload.get("universe_meta", {}).get("usdt_perpetual_trading", len(latest_payload["stocks"]))
    existing["markets"]["crypto"] = {
        "as_of_date": latest_payload["as_of_date"],
        "as_of_4h_utc": latest_payload["as_of_4h_utc"],
        "updated_at_utc": latest_payload["generated_at_utc"],
        "status": "SUCCESS",
        "formula_version": latest_payload.get("formula_version", "crypto_rs_v3.0"),
        "coverage_pct": integ.get("coverage_pct", 100.0),
        "symbols_succeeded": len(latest_payload["stocks"]),
        "symbols_requested": req,
        "integrity_status": integ.get("status", "PASS"),
        "integrity": integ,
        "recent_errors": errors[:10],
    }
    _write_json(manifest_path, existing)


def export_health_manifest(conn: sqlite3.Connection, tax: dict[str, Any] | None = None) -> None:
    """Write site/data/manifest.json with latest run timestamps and V2.1/V3 Data Health (preserves crypto)."""
    manifest_path = SITE_DATA_DIR / "manifest.json"
    existing_crypto = None
    if manifest_path.exists():
        try:
            prev = json.loads(manifest_path.read_text(encoding="utf-8"))
            existing_crypto = prev.get("markets", {}).get("crypto")
        except Exception:
            existing_crypto = None

    manifest: dict[str, Any] = {
        "schema_version": "3.0" if existing_crypto else "2.1",
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "autonomous_mode": "Python 3.12 + TWSE/TPEx + Nasdaq Trader + Binance FAPI + SQLite Cache + GitHub Actions (Zero LLM)",
        "universe_tier": "Full-Market V3 (TW TWSE+TPEx · US NYSE/NASDAQ/AMEX · Binance USDT Perpetuals)",
        "source_freshness": get_external_source_freshness(tax) if tax else {},
        "markets": {},
    }
    for m in ("tw", "us", "global"):
        row = conn.execute(
            """
            SELECT market, finished_at, status, as_of_date, symbols_requested,
                   symbols_succeeded, coverage_pct, integrity_status, integrity_json, errors_json
            FROM pipeline_runs WHERE market = ? ORDER BY id DESC LIMIT 1
            """,
            (m,),
        ).fetchone()
        if row:
            integ = json.loads(row["integrity_json"] or "{}")
            manifest["markets"][m] = {
                "as_of_date": row["as_of_date"],
                "updated_at_utc": row["finished_at"],
                "status": row["status"],
                "coverage_pct": row["coverage_pct"],
                "coverage_3d": integ.get("coverage_3d", {}),
                "data_health": integ.get("data_health", {}),
                "symbols_succeeded": row["symbols_succeeded"],
                "symbols_requested": row["symbols_requested"],
                "integrity_status": row["integrity_status"],
                "integrity": integ,
                "recent_errors": json.loads(row["errors_json"] or "[]")[:10],
            }
    if existing_crypto:
        manifest["markets"]["crypto"] = existing_crypto
    _write_json(manifest_path, manifest)


def main() -> int:
    parser = argparse.ArgumentParser(description="Market Radar V3 Full-Market Autonomous ETL Pipeline")
    parser.add_argument("--market", choices=["tw", "us", "global", "crypto", "all"], default="all")
    parser.add_argument("--force-full", action="store_true", help="Force full history re-fetch")
    parser.add_argument("--backfill-days", type=int, default=60, help="Replay/matrix lookback trading days")
    parser.add_argument("--max-1h-seconds", type=int, default=DEFAULT_MAX_1H_SECONDS, help="Per-market 1H time budget in seconds")
    parser.add_argument("--respect-schedule", action="store_true", help="Respect market close & DST guard")
    parser.add_argument("--refresh-external-taxonomy", action="store_true", help="Force refresh TPEx chains & US ETF holdings")
    args = parser.parse_args()

    if args.market == "crypto":
        run_crypto_pipeline(force_full=args.force_full)
        return 0

    markets = ["tw", "us", "global"] if args.market == "all" else [args.market]
    tax = load_taxonomy_files(refresh_external=args.refresh_external_taxonomy)
    conn = get_conn()
    try:
        for m in markets:
            if args.respect_schedule:
                ok, reason = _should_run_market_now(m)
                if not ok:
                    print(f"[{m.upper()}] Skipped by schedule guard: {reason}")
                    continue
                print(f"[{m.upper()}] Schedule guard passed: {reason}")
            if m == "tw":
                run_tw_pipeline(conn, tax, force_full=args.force_full, history_days=args.backfill_days, max_1h_seconds=args.max_1h_seconds)
            elif m == "us":
                run_us_pipeline(conn, tax, force_full=args.force_full, history_days=args.backfill_days, max_1h_seconds=args.max_1h_seconds)
            elif m == "global":
                run_global_pipeline(conn, force_full=args.force_full)
        export_health_manifest(conn, tax=tax)
    finally:
        conn.close()
    if args.market == "all":
        run_crypto_pipeline(force_full=args.force_full)
    return 0


if __name__ == "__main__":
    sys.exit(main())
