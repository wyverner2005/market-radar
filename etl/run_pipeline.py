"""Market Radar V1.1 — Full-Market Autonomous Daily ETL Pipeline Runner.

Zero LLM calls. Designed for unattended GitHub Actions / cron execution.
Supports full-market Taiwan (~1,080+ liquid TWSE+TPEx stocks) and full-market
US (S&P Composite 1500 + curated leaders, ~1,500+ stocks) with SQLite
incremental caching, split/dividend jump auto-refetch, and 16-shard chart export.

Usage:
    python3 -m etl.run_pipeline --market all
    python3 -m etl.run_pipeline --market tw --respect-schedule
    python3 -m etl.run_pipeline --market us --respect-schedule
    python3 -m etl.run_pipeline --market tw --backfill-days 90 --force-full
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timezone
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
    get_conn,
    get_latest_bar_date,
    record_pipeline_run,
    save_snapshot,
    upsert_1h_bars,
    upsert_daily_bars,
)
from .fetchers import (
    fetch_tw_official_universe,
    fetch_us_sp1500_universe,
    fetch_us_treasury_yields,
    fetch_yahoo_batch,
    fetch_yfinance_daily_chunked,
)
from .metrics import (
    build_global_overview,
    build_market_analytics,
    run_integrity_checks,
)

NUM_CHART_SHARDS = 16
TW_MIN_TURNOVER_NTD = 5_000_000  # 5M NTD daily turnover (~1,080 liquid TW stocks)
MAX_1H_LEADERS_PER_MARKET = 220


def shard_for_code(code: str) -> int:
    """Deterministic shard bucket 0..15 matching frontend JS hash."""
    h = 0
    for ch in code:
        h = (h * 31 + ord(ch)) & 0xFFFFFFFF
    return h % NUM_CHART_SHARDS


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
    need_full: list[str] = []
    need_inc: list[str] = []

    for sym in symbols:
        last_d = None if force_full else get_latest_bar_date(conn, sym)
        if last_d:
            need_inc.append(sym)
        else:
            need_full.append(sym)

    fetched: dict[str, list[dict[str, Any]]] = {}
    errs: dict[str, str] = {}

    if need_full:
        print(f"  -> Bulk downloading {len(need_full)} symbols ({full_range} history)...")
        f1, e1 = fetch_yfinance_daily_chunked(need_full, period=full_range, chunk_size=100, threads=8)
        fetched.update(f1)
        errs.update(e1)

    if need_inc:
        print(f"  -> Incremental updating {len(need_inc)} cached symbols (1mo)...")
        f2, e2 = fetch_yfinance_daily_chunked(need_inc, period="1mo", chunk_size=120, threads=8)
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
        print(f"  -> Corporate action detected on {len(adj_refetch)} symbols; re-fetching {full_range}...")
        refetched, ref_errs = fetch_yfinance_daily_chunked(adj_refetch, period=full_range, chunk_size=80, threads=8)
        for sym, bars in refetched.items():
            if exclude_date:
                bars = [b for b in bars if b["trade_date"] < exclude_date]
            conn.execute("DELETE FROM ohlcv_daily WHERE symbol = ?", (sym,))
            upsert_daily_bars(conn, sym, bars)
        errs.update(ref_errs)

    conn.commit()

    # Read full sorted history from SQLite cache for point-in-time analytics
    bars_by_sym: dict[str, list[dict[str, Any]]] = {}
    for sym in symbols:
        if exclude_date:
            rows = conn.execute(
                """
                SELECT trade_date, open, high, low, close, adj_close, volume, turnover
                FROM ohlcv_daily WHERE symbol = ? AND trade_date < ? ORDER BY trade_date ASC
                """,
                (sym, exclude_date),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT trade_date, open, high, low, close, adj_close, volume, turnover
                FROM ohlcv_daily WHERE symbol = ? ORDER BY trade_date ASC
                """,
                (sym,),
            ).fetchall()
        if rows:
            bars_by_sym[sym] = [dict(r) for r in rows]

    err_list = [f"{k}: {v}" for k, v in errs.items() if k not in bars_by_sym]
    return bars_by_sym, err_list


def _sync_1h_charts(
    conn: sqlite3.Connection,
    symbols: list[str],
) -> dict[str, list[list[Any]]]:
    """Fetch & cache 1H OHLCV bars (last 180 hours from 3mo) via dual-host rate-paced fetcher."""
    fetched, _ = fetch_yahoo_batch(symbols, interval="60m", default_range="3mo", max_workers=4)
    out: dict[str, list[list[Any]]] = {}
    for sym, bars in fetched.items():
        trimmed = bars[-180:]
        upsert_1h_bars(conn, sym, trimmed)
        out[sym] = [[b["t"], b["o"], b["h"], b["l"], b["c"], b["v"]] for b in trimmed]
    conn.commit()

    # Also return cached 1H bars for any other symbol previously cached
    for sym in symbols:
        if sym not in out:
            row = conn.execute("SELECT bars_json FROM ohlcv_1h_cache WHERE symbol = ?", (sym,)).fetchone()
            if row:
                cached = json.loads(row["bars_json"])
                out[sym] = [[b["t"], b["o"], b["h"], b["l"], b["c"], b["v"]] for b in cached[-180:]]
    return out


def _load_all_cached_1h(conn: sqlite3.Connection, symbols: list[str]) -> dict[str, list[list[Any]]]:
    out: dict[str, list[list[Any]]] = {}
    if not symbols:
        return out
    rows = conn.execute("SELECT symbol, bars_json FROM ohlcv_1h_cache").fetchall()
    wanted = set(symbols)
    for r in rows:
        if r["symbol"] in wanted:
            cached = json.loads(r["bars_json"])
            out[r["symbol"]] = [[b["t"], b["o"], b["h"], b["l"], b["c"], b["v"]] for b in cached[-180:]]
    return out


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


def _select_1h_priority_symbols(
    stocks: list[dict[str, Any]],
    core_codes: set[str],
    limit: int = MAX_1H_LEADERS_PER_MARKET,
) -> list[str]:
    """Select top RS leaders + top turnover + curated core stocks for 1H intraday chart caching."""
    selected: list[str] = []
    seen: set[str] = set()

    def _add(st: dict[str, Any]) -> None:
        ys = st["yahoo_symbol"]
        if ys not in seen and len(selected) < limit:
            seen.add(ys)
            selected.append(ys)

    # 1. Top RS leaders (stocks already sorted by RS desc)
    for st in stocks[:120]:
        _add(st)
    # 2. Top turnover leaders
    for st in sorted(stocks, key=lambda x: x["turnover"], reverse=True)[:80]:
        _add(st)
    # 3. Curated core stocks
    for st in stocks:
        if st["code"] in core_codes:
            _add(st)
    return selected


def run_tw_pipeline(
    conn: sqlite3.Connection,
    force_full: bool = False,
    history_days: int = 60,
) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc).isoformat()
    print("[TW] Fetching official TWSE/TPEx full-market daily quotes, industry taxonomy & T86 flows...")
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

    # Build full liquid Taiwan universe:
    # 1. Start with curated TW_CORE_STOCKS (rich sub-industry & theme annotations)
    meta_by_code: dict[str, dict[str, Any]] = {}
    core_codes: set[str] = set()
    for code, suffix, name, sector, sub_ind, themes in TW_CORE_STOCKS:
        core_codes.add(code)
        meta_by_code[code] = {
            "code": code,
            "yahoo_symbol": f"{code}{suffix}",
            "name": name,
            "sector": sector,
            "sub_industry": sub_ind,
            "themes": themes,
        }

    # 2. Expand with ALL liquid TWSE + TPEx common stocks (daily trade_value >= 5M NTD)
    official_rows = official["daily_rows"]
    if not official_rows:
        # Fallback to latest cached tw_official_daily in SQLite
        latest_d = conn.execute("SELECT MAX(trade_date) FROM tw_official_daily").fetchone()[0]
        if latest_d:
            official_rows = [
                dict(r)
                for r in conn.execute("SELECT * FROM tw_official_daily WHERE trade_date = ?", (latest_d,)).fetchall()
            ]

    for row in sorted(official_rows, key=lambda r: r["trade_value"], reverse=True):
        code = row["code"]
        if code in meta_by_code:
            continue
        if row["trade_value"] < TW_MIN_TURNOVER_NTD:
            continue
        suffix = ".TW" if row["board"] == "TWSE" else ".TWO"
        sec = row["sector"] or "其他"
        meta_by_code[code] = {
            "code": code,
            "yahoo_symbol": f"{code}{suffix}",
            "name": row["name"] or code,
            "sector": sec,
            "sub_industry": "",
            "themes": [],
        }

    stock_meta = list(meta_by_code.values())
    seen_date = official["twse_date"] or official["tpex_date"] or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    conn.executemany(
        """
        INSERT INTO dim_securities (market, code, yahoo_symbol, name, sector, sub_industry, themes_json, last_seen_date)
        VALUES ('tw', ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(market, code) DO UPDATE SET
            name=excluded.name, sector=excluded.sector,
            sub_industry=CASE WHEN excluded.sub_industry != '' THEN excluded.sub_industry ELSE dim_securities.sub_industry END,
            themes_json=CASE WHEN excluded.themes_json != '[]' THEN excluded.themes_json ELSE dim_securities.themes_json END,
            last_seen_date=excluded.last_seen_date
        """,
        [
            (m["code"], m["yahoo_symbol"], m["name"], m["sector"], m["sub_industry"], json.dumps(m["themes"], ensure_ascii=False), seen_date)
            for m in stock_meta
        ],
    )
    conn.commit()

    symbols = ["^TWII"] + [m["yahoo_symbol"] for m in stock_meta]
    print(f"[TW] Full-market universe: {len(stock_meta)} liquid TWSE+TPEx stocks. Syncing daily OHLCV...")
    bars_by_sym, yf_errs = _sync_yahoo_symbols_incremental(conn, symbols, force_full=force_full, market="tw")
    errors.extend(yf_errs)

    print("[TW] Computing full-market RS rankings, 30-sector rotation, RRG trails, breadth & snapshots...")
    analytics = build_market_analytics(
        market="tw",
        stock_meta=stock_meta,
        bars_by_sym=bars_by_sym,
        bench_symbol="^TWII",
        tw_official_daily=official_rows,
        tw_inst_rows=official["inst_rows"],
        history_days=history_days,
    )

    priority_1h = _select_1h_priority_symbols(analytics["stocks"], core_codes, limit=MAX_1H_LEADERS_PER_MARKET)
    print(f"[TW] Syncing 3mo 1H chart bars for Top {len(priority_1h)} RS & turnover leaders...")
    fresh_1h = _sync_1h_charts(conn, priority_1h)
    all_1h = _load_all_cached_1h(conn, [s["yahoo_symbol"] for s in analytics["stocks"]])
    all_1h.update(fresh_1h)

    for st in analytics["stocks"]:
        b1h = all_1h.get(st["yahoo_symbol"], [])
        st["bars_1h"] = b1h
        st["has_1h"] = len(b1h) >= 5
        st["sh"] = shard_for_code(st["code"])

    integrity = run_integrity_checks(
        market="tw",
        analytics=analytics,
        symbols_requested=len(stock_meta),
        symbols_succeeded=len(analytics["stocks"]),
        errors=errors,
    )
    analytics["integrity"] = integrity
    analytics["universe_mode"] = "full_market"
    analytics["chart_shards"] = NUM_CHART_SHARDS
    analytics["sources"] = {
        "official_daily_date": official["twse_date"] or official["tpex_date"],
        "t86_institutional_date": official["t86_date"],
        "price_history": "TWSE / TPEx OpenAPI + Yahoo Finance (Split/Div Adjusted)",
        "intraday_1h_coverage": f"Top {len(priority_1h)} RS & turnover leaders (3mo 1H)",
    }

    save_snapshot(conn, "tw", analytics["as_of_date"], {k: v for k, v in analytics.items() if k != "stocks"})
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
    print(f"[TW] Done. as_of={analytics['as_of_date']}, stocks={len(analytics['stocks'])}/{len(stock_meta)}, sectors={len(analytics['sectors'])}, integrity={integrity['status']}")
    return analytics


def run_us_pipeline(
    conn: sqlite3.Connection,
    force_full: bool = False,
    history_days: int = 60,
) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc).isoformat()
    errors: list[str] = []

    sector_etf_map = {s["name"]: s["code"] for s in US_GICS_SECTORS}
    etf_symbols = [s["code"] for s in US_GICS_SECTORS] + [s["code"] for s in US_SUBINDUSTRY_ETFS] + EXTRA_BENCHMARK_SYMBOLS

    print("[US] Fetching official S&P Composite 1500 (S&P 500 + MidCap 400 + SmallCap 600) GICS universe...")
    sp1500, sp_errs = fetch_us_sp1500_universe()
    errors.extend(sp_errs)

    meta_by_code: dict[str, dict[str, Any]] = {}
    core_codes: set[str] = set()

    # 1. Load S&P 1500 first (official GICS Sector + GICS Sub-Industry)
    for item in sp1500:
        meta_by_code[item["code"]] = item

    # 2. Fallback to cached SQLite US universe if Wikipedia was temporarily unreachable
    if len(meta_by_code) < 400:
        cached_rows = conn.execute("SELECT * FROM dim_securities WHERE market = 'us'").fetchall()
        for r in cached_rows:
            if r["code"] not in meta_by_code:
                meta_by_code[r["code"]] = {
                    "code": r["code"],
                    "yahoo_symbol": r["yahoo_symbol"],
                    "name": r["name"],
                    "sector": r["sector"],
                    "sub_industry": r["sub_industry"] or "",
                    "themes": json.loads(r["themes_json"] or "[]"),
                }

    # 3. Overlay curated US_CORE_STOCKS (preserves thematic clusters & adds top ADRs like TSM, SPOT, APP, PLTR)
    for ticker, name, gics_sector, sub_ind, themes in US_CORE_STOCKS:
        core_codes.add(ticker)
        if ticker in meta_by_code:
            meta_by_code[ticker]["themes"] = list(set(meta_by_code[ticker].get("themes", []) + themes))
            if not meta_by_code[ticker].get("sub_industry"):
                meta_by_code[ticker]["sub_industry"] = sub_ind
        else:
            meta_by_code[ticker] = {
                "code": ticker,
                "yahoo_symbol": ticker.replace(".", "-"),
                "name": name,
                "sector": gics_sector,
                "sub_industry": sub_ind,
                "themes": themes,
            }

    stock_meta = list(meta_by_code.values())
    today_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    conn.executemany(
        """
        INSERT INTO dim_securities (market, code, yahoo_symbol, name, sector, sub_industry, themes_json, last_seen_date)
        VALUES ('us', ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(market, code) DO UPDATE SET
            name=excluded.name, sector=excluded.sector, sub_industry=excluded.sub_industry,
            themes_json=excluded.themes_json, last_seen_date=excluded.last_seen_date
        """,
        [
            (m["code"], m["yahoo_symbol"], m["name"], m["sector"], m["sub_industry"], json.dumps(m["themes"], ensure_ascii=False), today_iso)
            for m in stock_meta
        ],
    )
    conn.commit()

    all_symbols = sorted(set(etf_symbols + [m["yahoo_symbol"] for m in stock_meta]))
    print(f"[US] Full-market universe: {len(stock_meta)} stocks + {len(etf_symbols)} ETFs. Syncing daily OHLCV...")
    bars_by_sym, yf_errs = _sync_yahoo_symbols_incremental(conn, all_symbols, force_full=force_full, market="us")
    errors.extend(yf_errs)

    print("[US] Computing full-market S&P 1500 RS rankings, GICS 11 rotation, RRG trails, breadth & snapshots...")
    analytics = build_market_analytics(
        market="us",
        stock_meta=stock_meta,
        bars_by_sym=bars_by_sym,
        bench_symbol="SPY",
        sector_etf_map=sector_etf_map,
        sub_etf_list=US_SUBINDUSTRY_ETFS,
        history_days=history_days,
    )

    priority_1h = _select_1h_priority_symbols(analytics["stocks"], core_codes, limit=MAX_1H_LEADERS_PER_MARKET)
    print(f"[US] Syncing 3mo 1H chart bars for Top {len(priority_1h)} RS & turnover leaders...")
    fresh_1h = _sync_1h_charts(conn, priority_1h)
    all_1h = _load_all_cached_1h(conn, [s["yahoo_symbol"] for s in analytics["stocks"]])
    all_1h.update(fresh_1h)

    for st in analytics["stocks"]:
        b1h = all_1h.get(st["yahoo_symbol"], [])
        st["bars_1h"] = b1h
        st["has_1h"] = len(b1h) >= 5
        st["sh"] = shard_for_code(st["code"])

    integrity = run_integrity_checks(
        market="us",
        analytics=analytics,
        symbols_requested=len(stock_meta),
        symbols_succeeded=len(analytics["stocks"]),
        errors=errors,
    )
    analytics["integrity"] = integrity
    analytics["universe_mode"] = "full_market"
    analytics["chart_shards"] = NUM_CHART_SHARDS
    analytics["sources"] = {
        "universe": "S&P Composite 1500 (S&P 500 + MidCap 400 + SmallCap 600) + Curated Leaders",
        "sector_etfs": "SPDR GICS 11 Sector ETFs (XLK-XLB)",
        "price_history": "Yahoo Finance (Split & Dividend Adjusted)",
        "intraday_1h_coverage": f"Top {len(priority_1h)} RS & turnover leaders (3mo 1H)",
    }

    save_snapshot(conn, "us", analytics["as_of_date"], {k: v for k, v in analytics.items() if k != "stocks"})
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
    print(f"[US] Done. as_of={analytics['as_of_date']}, stocks={len(analytics['stocks'])}/{len(stock_meta)}, sectors={len(analytics['sectors'])}, integrity={integrity['status']}")
    return analytics


def run_global_pipeline(conn: sqlite3.Connection, force_full: bool = False) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc).isoformat()
    errors: list[str] = []

    print("[GLOBAL] Fetching official U.S. Treasury 2Y/10Y Yield Curve CSV...")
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
    print(f"[GLOBAL] Syncing {len(yahoo_syms)} cross-asset symbols incrementally...")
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
    print(f"[GLOBAL] Done. as_of={overview['as_of_date']}, assets={len(overview['assets'])}, integrity={integrity['status']}")
    return overview


def _export_market_sharded(market: str, analytics: dict[str, Any]) -> None:
    """Export fast lightweight latest JSON + 16 sharded chart bundles + Top 150 warm bundle."""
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
        k: v for k, v in analytics.items() if k not in ("stocks", "replay_snapshots")
    }
    latest_payload["stocks"] = light_stocks
    _write_json(SITE_DATA_DIR / f"latest_{market}.json", latest_payload)

    # Sharded charts directory: site/data/charts/{market}/top.json + s0..s15.json
    chart_dir = SITE_DATA_DIR / "charts" / market
    _write_json(chart_dir / "top.json", top_bundle)
    for i, sh_obj in enumerate(shards):
        _write_json(chart_dir / f"s{i}.json", sh_obj)

    # Remove legacy monolithic charts_{market}.json if present
    legacy = SITE_DATA_DIR / f"charts_{market}.json"
    if legacy.exists():
        legacy.unlink()

    # Point-in-Time Replay bundle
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


def export_health_manifest(conn: sqlite3.Connection) -> None:
    """Write site/data/manifest.json with latest run timestamps and integrity status per market."""
    manifest: dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "autonomous_mode": "Python 3.12 Stdlib Keep-Alive + TWSE/TPEx + SQLite Incremental Cache + GitHub Actions (Zero LLM)",
        "universe_tier": "Full-Market (TW 1,050+ Liquid TWSE/TPEx · US S&P Composite 1500+)",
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
            manifest["markets"][m] = {
                "as_of_date": row["as_of_date"],
                "updated_at_utc": row["finished_at"],
                "status": row["status"],
                "coverage_pct": row["coverage_pct"],
                "symbols_succeeded": row["symbols_succeeded"],
                "symbols_requested": row["symbols_requested"],
                "integrity_status": row["integrity_status"],
                "integrity": json.loads(row["integrity_json"] or "{}"),
                "recent_errors": json.loads(row["errors_json"] or "[]")[:10],
            }
    _write_json(SITE_DATA_DIR / "manifest.json", manifest)


def main() -> int:
    parser = argparse.ArgumentParser(description="Market Radar V1.1 Full-Market Autonomous ETL Pipeline")
    parser.add_argument("--market", choices=["tw", "us", "global", "all"], default="all")
    parser.add_argument("--force-full", action="store_true", help="Force full 2y history re-fetch")
    parser.add_argument("--backfill-days", type=int, default=60, help="Replay/matrix lookback trading days")
    parser.add_argument("--respect-schedule", action="store_true", help="Respect market close & DST guard")
    args = parser.parse_args()

    markets = ["tw", "us", "global"] if args.market == "all" else [args.market]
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
                run_tw_pipeline(conn, force_full=args.force_full, history_days=args.backfill_days)
            elif m == "us":
                run_us_pipeline(conn, force_full=args.force_full, history_days=args.backfill_days)
            elif m == "global":
                run_global_pipeline(conn, force_full=args.force_full)
        export_health_manifest(conn)
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
