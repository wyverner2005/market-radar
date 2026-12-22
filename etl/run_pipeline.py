"""Market Radar V1.0 — Autonomous Daily ETL Pipeline Runner.

Zero LLM calls. Designed for unattended GitHub Actions / cron execution.
Usage:
    python3 -m etl.run_pipeline --market all
    python3 -m etl.run_pipeline --market tw --respect-schedule
    python3 -m etl.run_pipeline --market us --respect-schedule
    python3 -m etl.run_pipeline --market tw --backfill-days 90 --force-full
"""

from __future__ import annotations

import argparse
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
    fetch_us_treasury_yields,
    fetch_yahoo_batch,
)
from .metrics import (
    build_global_overview,
    build_market_analytics,
    run_integrity_checks,
)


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
        # Trigger only during post-close window (16:15 ET .. 23:59 ET) so EDT/EST dual cron runs once
        if ny_now.hour < 16 or (ny_now.hour == 16 and ny_now.minute < 15):
            return False, f"Before US market close ({ny_now.strftime('%H:%M ET')})"
        return True, f"US post-close window ({ny_now.strftime('%Y-%m-%d %H:%M ET')})"
    return True, "Global cross-asset update"


def _cutoff_completed_date(market: str) -> str | None:
    """Return latest allowed completed trading date (prevents partial intraday daily bars)."""
    now_utc = datetime.now(timezone.utc)
    if market == "us":
        ny_now = now_utc.astimezone(ZoneInfo("America/New_York"))
        # Before 16:05 ET on a weekday, today's US daily bar is still intraday/incomplete
        if ny_now.weekday() < 5 and (ny_now.hour < 16 or (ny_now.hour == 16 and ny_now.minute < 5)):
            return ny_now.strftime("%Y-%m-%d")  # exclude this date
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
    """Incremental Yahoo Finance daily bar sync with automatic split/dividend full-refetch."""
    exclude_date = _cutoff_completed_date(market)
    range_map: dict[str, str] = {}
    for sym in symbols:
        last_d = None if force_full else get_latest_bar_date(conn, sym)
        range_map[sym] = "1mo" if last_d else full_range

    fetched, errs = fetch_yahoo_batch(symbols, interval="1d", range_map=range_map, default_range=full_range)
    adj_refetch: list[str] = []
    for sym, bars in fetched.items():
        if exclude_date:
            bars = [b for b in bars if b["trade_date"] < exclude_date]
        if range_map[sym] == "1mo" and detect_adj_jump(conn, sym, bars):
            adj_refetch.append(sym)
        else:
            upsert_daily_bars(conn, sym, bars)

    if adj_refetch:
        refetched, ref_errs = fetch_yahoo_batch(adj_refetch, interval="1d", default_range=full_range)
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

    err_list = [f"{k}: {v}" for k, v in errs.items()]
    return bars_by_sym, err_list


def _sync_1h_charts(
    conn: sqlite3.Connection,
    symbols: list[str],
) -> dict[str, list[list[Any]]]:
    """Fetch & cache 1H OHLCV bars (last 180 hours from 3mo) for full MA60 & 4H aggregation."""
    fetched, _ = fetch_yahoo_batch(symbols, interval="60m", default_range="3mo", max_workers=4)
    out: dict[str, list[list[Any]]] = {}
    for sym, bars in fetched.items():
        trimmed = bars[-180:]
        upsert_1h_bars(conn, sym, trimmed)
        out[sym] = [[b["t"], b["o"], b["h"], b["l"], b["c"], b["v"]] for b in trimmed]
    conn.commit()

    # Fallback to cached 1H bars for any symbol whose live 1H call failed
    for sym in symbols:
        if sym not in out:
            row = conn.execute("SELECT bars_json FROM ohlcv_1h_cache WHERE symbol = ?", (sym,)).fetchone()
            if row:
                cached = json.loads(row["bars_json"])
                out[sym] = [[b["t"], b["o"], b["h"], b["l"], b["c"], b["v"]] for b in cached[-180:]]
    return out


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")


def run_tw_pipeline(
    conn: sqlite3.Connection,
    force_full: bool = False,
    history_days: int = 60,
) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc).isoformat()
    print("[TW] Fetching official TWSE/TPEx daily quotes, industry taxonomy & T86 institutional flows...")
    official = fetch_tw_official_universe()
    errors: list[str] = list(official["errors"])

    # Persist TW official daily & T86 rows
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

    stock_meta: list[dict[str, Any]] = []
    symbols = ["^TWII"]
    for code, suffix, name, sector, sub_ind, themes in TW_CORE_STOCKS:
        ys = f"{code}{suffix}"
        symbols.append(ys)
        stock_meta.append(
            {
                "code": code,
                "yahoo_symbol": ys,
                "name": name,
                "sector": sector,
                "sub_industry": sub_ind,
                "themes": themes,
            }
        )
        conn.execute(
            """
            INSERT INTO dim_securities (market, code, yahoo_symbol, name, sector, sub_industry, themes_json, last_seen_date)
            VALUES ('tw', ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(market, code) DO UPDATE SET
                name=excluded.name, sector=excluded.sector, sub_industry=excluded.sub_industry,
                themes_json=excluded.themes_json, last_seen_date=excluded.last_seen_date
            """,
            (code, ys, name, sector, sub_ind, json.dumps(themes, ensure_ascii=False), official["twse_date"] or ""),
        )
    conn.commit()

    print(f"[TW] Syncing {len(symbols)} daily OHLCV series incrementally...")
    bars_by_sym, yf_errs = _sync_yahoo_symbols_incremental(conn, symbols, force_full=force_full, market="tw")
    errors.extend(yf_errs)

    print("[TW] Computing RS rankings, sector rotation, RRG trails, breadth & snapshots...")
    analytics = build_market_analytics(
        market="tw",
        stock_meta=stock_meta,
        bars_by_sym=bars_by_sym,
        bench_symbol="^TWII",
        tw_official_daily=official["daily_rows"],
        tw_inst_rows=official["inst_rows"],
        history_days=history_days,
    )

    # Fetch 1H bars for Chart Wall (all tracked core stocks)
    chart_syms = [s["yahoo_symbol"] for s in analytics["stocks"]]
    print(f"[TW] Syncing 1H chart bars for {len(chart_syms)} stocks...")
    bars_1h = _sync_1h_charts(conn, chart_syms)
    for st in analytics["stocks"]:
        st["bars_1h"] = bars_1h.get(st["yahoo_symbol"], [])

    integrity = run_integrity_checks(
        market="tw",
        analytics=analytics,
        symbols_requested=len(stock_meta),
        symbols_succeeded=len(analytics["stocks"]),
        errors=errors,
    )
    analytics["integrity"] = integrity
    analytics["sources"] = {
        "official_daily_date": official["twse_date"] or official["tpex_date"],
        "t86_institutional_date": official["t86_date"],
        "price_history": "TWSE / TPEx OpenAPI + Yahoo Finance v8 (Adjusted)",
    }

    # Save daily snapshots to SQLite & sharded static JSON
    save_snapshot(conn, "tw", analytics["as_of_date"], analytics)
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
    print(f"[TW] Done. as_of={analytics['as_of_date']}, stocks={len(analytics['stocks'])}, integrity={integrity['status']}")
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
    stock_meta: list[dict[str, Any]] = []
    stock_symbols: list[str] = []

    for ticker, name, gics_sector, sub_ind, themes in US_CORE_STOCKS:
        stock_symbols.append(ticker)
        stock_meta.append(
            {
                "code": ticker,
                "yahoo_symbol": ticker,
                "name": name,
                "sector": gics_sector,
                "sub_industry": sub_ind,
                "themes": themes,
            }
        )
        conn.execute(
            """
            INSERT INTO dim_securities (market, code, yahoo_symbol, name, sector, sub_industry, themes_json, last_seen_date)
            VALUES ('us', ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(market, code) DO UPDATE SET
                name=excluded.name, sector=excluded.sector, sub_industry=excluded.sub_industry,
                themes_json=excluded.themes_json, last_seen_date=excluded.last_seen_date
            """,
            (ticker, ticker, name, gics_sector, sub_ind, json.dumps(themes, ensure_ascii=False), datetime.now(timezone.utc).strftime("%Y-%m-%d")),
        )
    conn.commit()

    all_symbols = sorted(set(etf_symbols + stock_symbols))
    print(f"[US] Syncing {len(all_symbols)} daily OHLCV series incrementally...")
    bars_by_sym, yf_errs = _sync_yahoo_symbols_incremental(conn, all_symbols, force_full=force_full, market="us")
    errors.extend(yf_errs)

    print("[US] Computing GICS 11 sector rotation, RS rankings, RRG trails, breadth & snapshots...")
    analytics = build_market_analytics(
        market="us",
        stock_meta=stock_meta,
        bars_by_sym=bars_by_sym,
        bench_symbol="SPY",
        sector_etf_map=sector_etf_map,
        sub_etf_list=US_SUBINDUSTRY_ETFS,
        history_days=history_days,
    )

    chart_syms = [s["yahoo_symbol"] for s in analytics["stocks"]]
    print(f"[US] Syncing 1H chart bars for {len(chart_syms)} stocks...")
    bars_1h = _sync_1h_charts(conn, chart_syms)
    for st in analytics["stocks"]:
        st["bars_1h"] = bars_1h.get(st["yahoo_symbol"], [])

    integrity = run_integrity_checks(
        market="us",
        analytics=analytics,
        symbols_requested=len(stock_meta),
        symbols_succeeded=len(analytics["stocks"]),
        errors=errors,
    )
    analytics["integrity"] = integrity
    analytics["sources"] = {
        "sector_etfs": "SPDR GICS 11 Sector ETFs (XLK-XLB)",
        "price_history": "Yahoo Finance v8 (Split & Dividend Adjusted)",
    }

    save_snapshot(conn, "us", analytics["as_of_date"], analytics)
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
    print(f"[US] Done. as_of={analytics['as_of_date']}, stocks={len(analytics['stocks'])}, integrity={integrity['status']}")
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
    bars_by_sym, yf_errs = _sync_yahoo_symbols_incremental(conn, yahoo_syms, force_full=force_full)
    errors.extend(yf_errs)

    # Load Treasury + TPEx index from SQLite cache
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
    """Export sharded static JSON for fast GitHub Pages loading + point-in-time Market Replay."""
    # 1. Core market file (without heavy replay_snapshots & 1H bars)
    light_stocks = []
    charts_bundle: dict[str, Any] = {}
    for st in analytics["stocks"]:
        charts_bundle[st["code"]] = {
            "d1": st["bars_1d"],
            "h1": st.get("bars_1h", []),
        }
        light = {k: v for k, v in st.items() if k not in ("bars_1d", "bars_1h")}
        light_stocks.append(light)

    latest_payload = {
        k: v for k, v in analytics.items() if k not in ("stocks", "replay_snapshots")
    }
    latest_payload["stocks"] = light_stocks
    _write_json(SITE_DATA_DIR / f"latest_{market}.json", latest_payload)

    # 2. Chart bundle (1D + 1H OHLCV)
    _write_json(SITE_DATA_DIR / f"charts_{market}.json", charts_bundle)

    # 3. Point-in-Time Replay bundle (zero lookahead)
    _write_json(
        SITE_DATA_DIR / f"replay_{market}.json",
        {
            "market": market,
            "dates": analytics["replay_dates"],
            "snapshots": analytics["replay_snapshots"],
        },
    )

    # 4. Also write immutable per-date snapshot archive file
    snap_dir = SITE_DATA_DIR / "snapshots" / analytics["as_of_date"]
    _write_json(snap_dir / f"{market}.json", analytics["replay_snapshots"].get(analytics["as_of_date"], {}))


def export_health_manifest(conn: sqlite3.Connection) -> None:
    """Write site/data/manifest.json with latest run timestamps and integrity status per market."""
    manifest: dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "autonomous_mode": "Python + SQLite Incremental Cache + GitHub Actions (Zero LLM)",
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
    parser = argparse.ArgumentParser(description="Market Radar V1.0 Autonomous ETL Pipeline")
    parser.add_argument("--market", choices=["tw", "us", "global", "all"], default="all")
    parser.add_argument("--force-full", action="store_true", help="Force full 15mo history re-fetch")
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
