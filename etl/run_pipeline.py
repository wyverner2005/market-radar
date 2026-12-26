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



def _parse_utc_ts(ts: str | None) -> datetime | None:
    if not ts:
        return None
    s = str(ts).strip()
    if not s:
        return None
    if s.endswith(" UTC"):
        s = s[:-4].strip() + "+00:00"
    elif s.endswith("Z"):
        s = s[:-1] + "+00:00"
    elif len(s) == 10 and s[4] == "-" and s[7] == "-":
        s = s + "T00:00:00+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _compute_data_lag_hours(latest_candle_utc: str | None, now_dt: datetime | None = None) -> float | None:
    dt = _parse_utc_ts(latest_candle_utc)
    if dt is None:
        return None
    now = now_dt or datetime.now(timezone.utc)
    return round(max(0.0, (now - dt).total_seconds() / 3600.0), 2)


def _classify_freshness(
    market: str,
    lag_hours: float | None,
    integrity_status: str,
    live_ok: bool = True,
) -> str:
    m = market.lower()
    if not live_ok or integrity_status in ("FAIL", "STALE"):
        return "STALE"
    if lag_hours is None:
        return "STALE"
    if m == "crypto":
        # 24/7 market: 4H closed candle + 2H grace -> >6.0h is ALWAYS STALE (never MARKET_CLOSED_EXPECTED)
        return "FRESH" if lag_hours <= 6.0 else "STALE"
    # Equity markets (TW/US/Global): allow weekend/holiday closures up to ~108h
    if lag_hours <= 36.0:
        return "FRESH"
    if lag_hours <= 120.0:
        return "MARKET_CLOSED_EXPECTED"
    return "STALE"


def _verify_market_file_consistency(market: str, expected_count: int | None = None) -> dict[str, Any]:
    """Verify manifest/latest/index/shard consistency for a market on disk."""
    m = market.lower()
    latest_path = SITE_DATA_DIR / f"latest_{m}.json"
    chart_dir = SITE_DATA_DIR / "charts" / m
    issues: list[str] = []
    latest_count: int | None = None
    latest_watermark: str | None = None
    if not latest_path.exists():
        issues.append(f"missing_file:{latest_path.name}")
    else:
        try:
            payload = json.loads(latest_path.read_text(encoding="utf-8"))
            stocks = payload.get("stocks")
            if isinstance(stocks, list):
                latest_count = len(stocks)
            latest_watermark = payload.get("as_of_4h_utc") if m == "crypto" else payload.get("as_of_date")
        except Exception as exc:
            issues.append(f"corrupt_json:{latest_path.name}:{exc}")

    if expected_count is not None and latest_count is not None and latest_count != expected_count:
        issues.append(f"count_mismatch:manifest={expected_count},latest={latest_count}")

    shard_files = sorted(chart_dir.glob("s*.json")) if chart_dir.exists() else []
    if m in ("crypto", "tw", "us") and len(shard_files) == 0:
        issues.append(f"missing_shards:charts/{m}")

    index_count: int | None = None
    if m == "crypto":
        idx_path = SITE_DATA_DIR / "crypto_chart_index.json"
        if not idx_path.exists():
            issues.append("missing_file:crypto_chart_index.json")
        else:
            try:
                idx_obj = json.loads(idx_path.read_text(encoding="utf-8"))
                sym_map = idx_obj.get("symbols") if isinstance(idx_obj, dict) else None
                if isinstance(sym_map, dict):
                    index_count = len(sym_map)
                    if latest_count is not None and index_count != latest_count:
                        issues.append(f"index_count_mismatch:index={index_count},latest={latest_count}")
            except Exception as exc:
                issues.append(f"corrupt_json:crypto_chart_index.json:{exc}")

    return {
        "status": "PASS" if not issues else "FAIL",
        "latest_file_exists": latest_path.exists(),
        "latest_count": latest_count,
        "latest_watermark": latest_watermark,
        "shard_files_count": len(shard_files),
        "index_count": index_count,
        "issues": issues,
    }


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

    official_rows = list(official["daily_rows"])
    twse_live = [r for r in official_rows if (r.get("board") or "").upper() == "TWSE"]
    tpex_live = [r for r in official_rows if (r.get("board") or "").upper() == "TPEX"]
    board_fallback_used: list[str] = []

    if len(twse_live) < 800:
        latest_twse_d = conn.execute(
            "SELECT MAX(trade_date) FROM tw_official_daily WHERE board = 'TWSE'"
        ).fetchone()[0]
        if latest_twse_d:
            cached_twse = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM tw_official_daily WHERE board = 'TWSE' AND trade_date = ?",
                    (latest_twse_d,),
                ).fetchall()
            ]
            if len(cached_twse) > len(twse_live):
                live_codes = {r["code"] for r in twse_live}
                twse_live.extend(r for r in cached_twse if r["code"] not in live_codes)
                board_fallback_used.append(f"TWSE:{latest_twse_d}")
                errors.append(f"twse_sqlite_fallback_used:{latest_twse_d}({len(twse_live)})")

    if len(tpex_live) < 700:
        latest_tpex_d = conn.execute(
            "SELECT MAX(trade_date) FROM tw_official_daily WHERE board = 'TPEX'"
        ).fetchone()[0]
        if latest_tpex_d:
            cached_tpex = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM tw_official_daily WHERE board = 'TPEX' AND trade_date = ?",
                    (latest_tpex_d,),
                ).fetchall()
            ]
            if len(cached_tpex) > len(tpex_live):
                live_codes = {r["code"] for r in tpex_live}
                tpex_live.extend(r for r in cached_tpex if r["code"] not in live_codes)
                board_fallback_used.append(f"TPEX:{latest_tpex_d}")
                errors.append(f"tpex_sqlite_fallback_used:{latest_tpex_d}({len(tpex_live)})")

    official_rows = twse_live + tpex_live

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

    twse_out_cnt = sum(1 for s in analytics["stocks"] if (s.get("exchange") or "").upper() == "TWSE")
    tpex_out_cnt = sum(1 for s in analytics["stocks"] if (s.get("exchange") or "").upper() == "TPEX")
    liquid_out_cnt = sum(1 for s in analytics["stocks"] if s.get("liquid"))
    h1_out_cnt = sum(1 for s in analytics["stocks"] if s.get("has_1h"))
    universe_breakdown = {
        "full_universe_count": len(stock_meta),
        "twse_count": twse_out_cnt,
        "tpex_count": tpex_out_cnt,
        "valid_rs_count": len(analytics["stocks"]),
        "dual_tf_1h_count": h1_out_cnt,
        "liquid_count": liquid_out_cnt,
        "tpex_source": official.get("tpex_source", "unknown"),
        "board_fallback_used": board_fallback_used,
    }
    analytics["universe_breakdown"] = universe_breakdown
    integrity["universe_breakdown"] = universe_breakdown

    # Hard fail-closed gate: NEVER overwrite full TW universe with partial board data (e.g. missing TPEx)
    tw_gate_failed = (
        len(analytics["stocks"]) < 1500
        or twse_out_cnt < 800
        or tpex_out_cnt < 700
        or integrity.get("status") == "FAIL"
        or not twse_live or not tpex_live
        or len({r["trade_date"] for r in twse_live + tpex_live}) != 1
    )
    if tw_gate_failed:
        integrity["status"] = "FAIL"
        integrity["preserved_last_valid_data"] = True
        errors.append(
            f"tw_integrity_gate_blocked_overwrite:total={len(analytics['stocks'])},twse={twse_out_cnt},tpex={tpex_out_cnt}"
        )
        record_pipeline_run(
            conn,
            market="tw",
            started_at=started_at,
            status="FAILED_INTEGRITY_GATE",
            as_of_date=analytics["as_of_date"],
            symbols_requested=len(stock_meta),
            symbols_succeeded=len(analytics["stocks"]),
            integrity=integrity,
            errors=errors,
        )
        print(
            f"[TW] INTEGRITY GATE BLOCKED OVERWRITE: stocks={len(analytics['stocks'])} "
            f"(TWSE={twse_out_cnt}, TPEx={tpex_out_cnt}). Preserved existing latest_tw.json.",
            flush=True,
        )
        return analytics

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


def run_crypto_pipeline(
    force_full: bool = False,
    max_workers: int = 10,
    allow_stale_manifest: bool = False,
) -> dict[str, Any]:
    """Autonomous Binance USDT-M Perpetual Futures hourly pipeline (Zero LLM, separate SQLite).

    On live API failure (e.g. HTTP 451 geo-block, HTTP 202 empty/HTML WAF challenge, 429/5xx):
    - Preserves last valid `site/data/latest_crypto.json` and chart shards untouched.
    - Updates `site/data/manifest.json` (`markets.crypto`) with explicit `STALE` status,
      `data_lag_hours`, `api_status`, and sanitized `api_diagnostics`.
    """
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
        BinanceFapiError,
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

            # Fail closed before publishing anything: a fresh BTC 4H alone does
            # not prove the whole dual-timeframe universe is current.
            cutoff_ms = int(datetime.fromisoformat(started_at.replace("Z", "+00:00")).timestamp() * 1000)
            required = ((bars_1d, 86400000), (bars_4h, 14400000), (bars_30m, 1800000))
            def current(sym: str) -> bool:
                return all(
                    arr.get(sym) and
                    cutoff_ms // step * step - 1 <= arr[sym][-1]["close_time_ms"] < int(datetime.now(timezone.utc).timestamp() * 1000)
                    for arr, step in required
                )
            ranked = {x["code"] for x in latest_payload["stocks"]}
            index_symbols = set(chart_idx_payload["symbols"])
            shard_symbols = [sym for shard in shards for sym in shard]
            fresh_count = sum(bool(current(sym)) for sym in ranked)
            if (latest_payload["integrity"]["status"] != "PASS"
                    or not current("BTCUSDT")
                    or fresh_count < 0.9 * len(symbols)
                    or ranked != index_symbols
                    or ranked != set(shard_symbols)
                    or len(shard_symbols) != len(ranked)):
                raise BinanceFapiError(
                    f"Crypto snapshot gate failed: ranked={len(ranked)}, fresh_dual_tf={fresh_count}, universe={len(symbols)}",
                    error_type="SCHEMA_VALIDATION_ERROR", endpoint="snapshot_gate",
                    diagnostics=client.get_diagnostics_summary().get("recent_attempts", []),
                )
            latest_payload["integrity"]["fresh_dual_tf_count"] = fresh_count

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

            # Back up the previous coherent snapshot before replacing any member.
            import shutil
            import tempfile
            paths = [SITE_DATA_DIR / name for name in (
                "latest_crypto.json", "crypto_rs_history.json", "crypto_chart_index.json", "manifest.json"
            )]
            chart_dir = SITE_DATA_DIR / "charts" / "crypto"
            paths += [chart_dir / "top.json"] + [chart_dir / f"s{i}.json" for i in range(len(shards))]
            with tempfile.TemporaryDirectory(prefix="crypto-snapshot-") as tmp:
                backup = Path(tmp)
                original = {path for path in paths if path.exists()}
                for idx, path in enumerate(paths):
                    if path in original:
                        shutil.copy2(path, backup / str(idx))
                try:
                    _write_json(SITE_DATA_DIR / "latest_crypto.json", latest_payload)
                    _write_json(SITE_DATA_DIR / "crypto_rs_history.json", rs_hist_payload)
                    _write_json(SITE_DATA_DIR / "crypto_chart_index.json", chart_idx_payload)
                    _write_json(chart_dir / "top.json", top_bundle)
                    for i, sh_obj in enumerate(shards):
                        _write_json(chart_dir / f"s{i}.json", sh_obj)
                    _merge_crypto_into_manifest(latest_payload, errors, api_diagnostics=client.get_diagnostics_summary())
                    published = json.loads((SITE_DATA_DIR / "manifest.json").read_text(encoding="utf-8"))["markets"]["crypto"]
                    if published["freshness_status"] != "FRESH":
                        raise BinanceFapiError("Crypto export failed freshness/consistency gate", error_type="SCHEMA_VALIDATION_ERROR", endpoint="snapshot_gate")
                except Exception:
                    for idx, path in enumerate(paths):
                        if path in original:
                            shutil.copy2(backup / str(idx), path)
                        elif path.exists():
                            path.unlink()
                    raise
            print(
                f"[CRYPTO] Done. as_of_4h={latest_payload['as_of_4h_utc']}, "
                f"contracts={len(latest_payload['stocks'])}/{len(symbols)}, "
                f"integrity={latest_payload['integrity']['status']}, errors={len(errors)}",
                flush=True,
            )
            return latest_payload
        except Exception as exc:
            diag = client.get_diagnostics_summary()
            err_type = exc.error_type if isinstance(exc, BinanceFapiError) else type(exc).__name__
            errors.append(f"{err_type}: {exc}" if isinstance(exc, BinanceFapiError) else err_type)
            stale_entry = _merge_crypto_stale_into_manifest(
                exc=exc,
                api_diagnostics=diag,
                errors=errors,
            )
            record_crypto_pipeline_run(
                conn,
                started_at=started_at,
                status="STALE_FETCH_FAILED",
                as_of_utc=stale_entry.get("latest_closed_candle_utc") or "",
                as_of_date=stale_entry.get("as_of_date") or "",
                symbols_requested=stale_entry.get("symbols_requested") or 0,
                symbols_succeeded=stale_entry.get("symbols_succeeded") or 0,
                integrity={"status": "STALE", "error_type": err_type, "preserved_last_valid_data": True},
                errors=errors,
            )
            print(
                f"[CRYPTO] LIVE FETCH FAILED ({err_type}). Preserved last valid data "
                f"(as_of_4h={stale_entry.get('latest_closed_candle_utc')}, lag_hours={stale_entry.get('data_lag_hours')}). "
                f"Marked manifest.json markets.crypto as STALE.",
                flush=True,
            )
            if allow_stale_manifest:
                return {"status": "STALE", "manifest_entry": stale_entry}
            raise
    finally:
        conn.close()


def _merge_crypto_stale_into_manifest(
    exc: Exception,
    api_diagnostics: dict[str, Any],
    errors: list[str],
) -> dict[str, Any]:
    """Preserve last valid Crypto data files and explicitly mark markets.crypto as STALE in manifest.json."""
    from .crypto_fetchers import BinanceFapiError

    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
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
            "generated_at_utc": now_dt.strftime("%Y-%m-%d %H:%M UTC"),
            "autonomous_mode": "Python 3.12 + TWSE/TPEx + Nasdaq Trader + Binance FAPI + SQLite Cache + GitHub Actions (Zero LLM)",
            "universe_tier": "Full-Market V3 (TW + US + Binance USDT Perpetuals)",
            "markets": {},
        }

    prev_crypto = dict((existing.get("markets") or {}).get("crypto") or {})
    latest_path = SITE_DATA_DIR / "latest_crypto.json"
    preserved_as_of_4h = prev_crypto.get("latest_closed_candle_utc") or prev_crypto.get("as_of_4h_utc")
    preserved_as_of_date = prev_crypto.get("as_of_date")
    preserved_last_ok = prev_crypto.get("last_successful_update_utc") or prev_crypto.get("updated_at_utc")
    preserved_count = prev_crypto.get("symbols_succeeded")
    preserved_req = prev_crypto.get("symbols_requested")

    if latest_path.exists():
        try:
            prev_payload = json.loads(latest_path.read_text(encoding="utf-8"))
            preserved_as_of_4h = prev_payload.get("as_of_4h_utc") or preserved_as_of_4h
            preserved_as_of_date = prev_payload.get("as_of_date") or preserved_as_of_date
            preserved_last_ok = prev_payload.get("generated_at_utc") or preserved_last_ok
            stocks = prev_payload.get("stocks")
            if isinstance(stocks, list):
                preserved_count = len(stocks)
            preserved_req = (
                prev_payload.get("universe_meta", {}).get("usdt_perpetual_trading")
                or preserved_req
                or preserved_count
            )
        except Exception:
            pass

    err_type = exc.error_type if isinstance(exc, BinanceFapiError) else type(exc).__name__
    lag_hours = _compute_data_lag_hours(preserved_as_of_4h, now_dt=now_dt)
    consistency = _verify_market_file_consistency("crypto", expected_count=preserved_count)

    stale_entry: dict[str, Any] = {
        **prev_crypto,
        "as_of_date": preserved_as_of_date,
        "as_of_4h_utc": preserved_as_of_4h,
        "latest_closed_candle_utc": preserved_as_of_4h,
        "last_successful_update_utc": preserved_last_ok,
        "last_attempt_utc": now_iso,
        "updated_at_utc": preserved_last_ok or now_iso,
        "data_lag_hours": lag_hours,
        "freshness_status": "STALE",
        "status": "STALE",
        "api_status": err_type,
        "stale_reason": str(exc)[:400] if isinstance(exc, BinanceFapiError) else err_type,
        "preserved_last_valid_data": bool(latest_path.exists()),
        "symbols_succeeded": preserved_count or 0,
        "symbols_requested": preserved_req or 0,
        "integrity_status": "STALE",
        "consistency_checks": consistency,
        "api_diagnostics": api_diagnostics,
        "recent_errors": errors[:10],
    }

    existing["schema_version"] = "3.0"
    existing["generated_at_utc"] = now_dt.strftime("%Y-%m-%d %H:%M UTC")
    existing.setdefault("markets", {})["crypto"] = stale_entry
    _write_json(manifest_path, existing)
    return stale_entry


def _merge_crypto_into_manifest(
    latest_payload: dict[str, Any],
    errors: list[str],
    api_diagnostics: dict[str, Any] | None = None,
) -> None:
    """Safely update markets.crypto in site/data/manifest.json without touching TW/US/Global entries."""
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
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
            "generated_at_utc": now_dt.strftime("%Y-%m-%d %H:%M UTC"),
            "autonomous_mode": "Python 3.12 + TWSE/TPEx + Nasdaq Trader + Binance FAPI + SQLite Cache + GitHub Actions (Zero LLM)",
            "universe_tier": "Full-Market V3 (TW + US + Binance USDT Perpetuals)",
            "markets": {},
        }
    existing["schema_version"] = "3.0"
    existing["generated_at_utc"] = now_dt.strftime("%Y-%m-%d %H:%M UTC")
    existing.setdefault("markets", {})
    integ = latest_payload.get("integrity", {})
    req = latest_payload.get("universe_meta", {}).get("usdt_perpetual_trading", len(latest_payload["stocks"]))
    as_of_4h = latest_payload["as_of_4h_utc"]
    lag_hours = _compute_data_lag_hours(as_of_4h, now_dt=now_dt)
    integrity_status = integ.get("status", "PASS")
    freshness = _classify_freshness("crypto", lag_hours, integrity_status, live_ok=True)
    consistency = _verify_market_file_consistency("crypto", expected_count=len(latest_payload["stocks"]))
    if consistency["status"] == "FAIL":
        integrity_status = "FAIL"
        freshness = "STALE"

    existing["markets"]["crypto"] = {
        "as_of_date": latest_payload["as_of_date"],
        "as_of_4h_utc": as_of_4h,
        "latest_closed_candle_utc": as_of_4h,
        "last_successful_update_utc": latest_payload["generated_at_utc"],
        "last_attempt_utc": now_iso,
        "updated_at_utc": latest_payload["generated_at_utc"],
        "data_lag_hours": lag_hours,
        "freshness_status": freshness,
        "status": "SUCCESS" if freshness == "FRESH" else "STALE",
        "api_status": "OK",
        "preserved_last_valid_data": False,
        "formula_version": latest_payload.get("formula_version", "crypto_rs_v3.0"),
        "coverage_pct": integ.get("coverage_pct", 100.0),
        "symbols_succeeded": len(latest_payload["stocks"]),
        "symbols_requested": req,
        "integrity_status": integrity_status,
        "integrity": integ,
        "consistency_checks": consistency,
        "api_diagnostics": api_diagnostics or {},
        "recent_errors": errors[:10],
    }
    _write_json(manifest_path, existing)


def export_health_manifest(conn: sqlite3.Connection, tax: dict[str, Any] | None = None) -> None:
    """Write site/data/manifest.json with latest run timestamps and V3 Data Health (preserves & re-checks crypto)."""
    now_dt = datetime.now(timezone.utc)
    manifest_path = SITE_DATA_DIR / "manifest.json"
    existing_crypto = None
    existing_markets = {}
    if manifest_path.exists():
        try:
            prev = json.loads(manifest_path.read_text(encoding="utf-8"))
            existing_markets = prev.get("markets", {})
            existing_crypto = existing_markets.get("crypto")
        except Exception:
            existing_crypto = None

    manifest: dict[str, Any] = {
        "schema_version": "3.0" if existing_crypto else "2.1",
        "generated_at_utc": now_dt.strftime("%Y-%m-%d %H:%M UTC"),
        "autonomous_mode": "Python 3.12 + TWSE/TPEx + Nasdaq Trader + Binance FAPI + SQLite Cache + GitHub Actions (Zero LLM)",
        "universe_tier": "Full-Market V3 (TW TWSE+TPEx · US NYSE/NASDAQ/AMEX · Binance USDT Perpetuals)",
        "source_freshness": get_external_source_freshness(tax) if tax else {},
        "markets": dict(existing_markets),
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
            latest_candle_utc = f"{row['as_of_date']}T00:00:00Z" if row["as_of_date"] else None
            lag_hours = _compute_data_lag_hours(latest_candle_utc, now_dt=now_dt)
            live_ok = row["status"] == "SUCCESS"
            freshness = _classify_freshness(m, lag_hours, row["integrity_status"] or "PASS", live_ok=live_ok)
            consistency = _verify_market_file_consistency(m, expected_count=row["symbols_succeeded"]) if m in ("tw", "us") else None
            entry: dict[str, Any] = {
                "as_of_date": row["as_of_date"],
                "latest_closed_candle_utc": latest_candle_utc,
                "last_successful_update_utc": row["finished_at"] if live_ok else None,
                "updated_at_utc": row["finished_at"],
                "data_lag_hours": lag_hours,
                "freshness_status": freshness,
                "status": row["status"],
                "api_status": "OK" if live_ok else row["status"],
                "coverage_pct": row["coverage_pct"],
                "coverage_3d": integ.get("coverage_3d", {}),
                "data_health": integ.get("data_health", {}),
                "symbols_succeeded": row["symbols_succeeded"],
                "symbols_requested": row["symbols_requested"],
                "integrity_status": row["integrity_status"],
                "integrity": integ,
                "recent_errors": json.loads(row["errors_json"] or "[]")[:10],
            }
            if row["status"] == "FAILED_INTEGRITY_GATE" and m in existing_markets:
                entry = {**existing_markets[m], "last_attempt_utc": row["finished_at"],
                         "status": row["status"], "api_status": row["status"],
                         "integrity_status": "FAIL", "freshness_status": "STALE",
                         "preserved_last_valid_data": (SITE_DATA_DIR / f"latest_{m}.json").exists(),
                         "attempt_integrity": integ, "recent_errors": entry["recent_errors"]}
                consistency = _verify_market_file_consistency(m, expected_count=entry.get("symbols_succeeded"))
            elif integ.get("universe_breakdown"):
                entry["universe_breakdown"] = integ["universe_breakdown"]
            if consistency is not None:
                entry["consistency_checks"] = consistency
            manifest["markets"][m] = entry

    if existing_crypto:
        # Re-evaluate crypto lag on every manifest write so 24/7 crypto NEVER stays falsely FRESH
        cr = dict(existing_crypto)
        cr_as_of = cr.get("latest_closed_candle_utc") or cr.get("as_of_4h_utc")
        cr_lag = _compute_data_lag_hours(cr_as_of, now_dt=now_dt)
        cr["latest_closed_candle_utc"] = cr_as_of
        cr["data_lag_hours"] = cr_lag
        if cr_lag is not None and cr_lag > 6.0:
            cr["freshness_status"] = "STALE"
            if cr.get("status") == "SUCCESS":
                cr["status"] = "STALE"
            if not cr.get("stale_reason"):
                cr["stale_reason"] = f"24/7 crypto watermark lagged {cr_lag}h (>6.0h threshold)"
        manifest["markets"]["crypto"] = cr
    _write_json(manifest_path, manifest)


def main() -> int:
    parser = argparse.ArgumentParser(description="Market Radar V3 Full-Market Autonomous ETL Pipeline")
    parser.add_argument("--market", choices=["tw", "us", "global", "crypto", "all"], default="all")
    parser.add_argument("--force-full", action="store_true", help="Force full history re-fetch")
    parser.add_argument("--backfill-days", type=int, default=60, help="Replay/matrix lookback trading days")
    parser.add_argument("--max-1h-seconds", type=int, default=DEFAULT_MAX_1H_SECONDS, help="Per-market 1H time budget in seconds")
    parser.add_argument("--respect-schedule", action="store_true", help="Respect market close & DST guard")
    parser.add_argument("--refresh-external-taxonomy", action="store_true", help="Force refresh TPEx chains & US ETF holdings")
    parser.add_argument(
        "--allow-stale-manifest",
        action="store_true",
        help="On Crypto live fetch failure, preserve valid data and write STALE manifest without crashing immediately",
    )
    args = parser.parse_args()

    if args.market == "crypto":
        run_crypto_pipeline(force_full=args.force_full, allow_stale_manifest=args.allow_stale_manifest)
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
        run_crypto_pipeline(force_full=args.force_full, allow_stale_manifest=args.allow_stale_manifest)
    return 0


if __name__ == "__main__":
    sys.exit(main())
