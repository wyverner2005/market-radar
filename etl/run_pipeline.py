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
import os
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
    ensure_sqlite_healthy_and_backup,
    get_all_latest_bar_dates,
    get_conn,
    load_1h_cache_meta,
    record_pipeline_run,
    record_sqlite_generation_watermark,
    save_snapshot,
    sync_security_lifecycle,
    upsert_1h_bars,
    upsert_daily_bars,
    verify_sqlite_watermark_monotonic,
)
from .fetchers import (
    fetch_tw_official_universe,
    fetch_us_full_universe,
    fetch_us_treasury_yields,
    fetch_yahoo_batch,
    fetch_yfinance_daily_chunked,
)
from .market_calendar import (
    candle_close_time_ms,
    classify_market_freshness,
    daily_close_utc_iso,
    expected_latest_closed_bar_utc,
    get_session_phase,
    is_early_close_day,
    is_market_open,
    is_trading_day,
    normalize_and_validate_bar_close_ms,
    parse_utc_iso,
    sanitize_intraday_bars,
    session_close_local,
    to_utc_iso,
    validate_manifest_entry_fail_closed,
    validate_manifest_fail_closed,
)
from .equity_hourly import reconcile as reconcile_equity_hourly, contiguous_hourly_tail
from .verify_update_chain import (
    compute_snapshot_evidence,
    _validate_ohlcv_series,
    verify_market_snapshot_consistency,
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
STRUCTURE_MIN_CLOSED_BARS = 52  # LuxAlgo SMC swingLength=50 requires > swingLength+1 closed bars


def shard_for_code(code: str, num_shards: int = NUM_CHART_SHARDS) -> int:
    """Deterministic shard bucket 0..31 matching frontend JS hash."""
    h = 0
    for ch in code:
        h = (h * 31 + ord(ch)) & 0xFFFFFFFF
    return h % num_shards


def _should_run_market_now(
    market: str,
    intraday_1h: bool = False,
    *,
    now_utc: datetime | None = None,
    manifest_path: Path | None = None,
) -> tuple[bool, str]:
    """Timezone, holiday, early-close, DST & delayed-cron catch-up guard for GitHub Actions schedules.

    Fixes the midnight-rollover bug where delayed GitHub Actions crons landing after 00:00 local time
    (pre-open) or on holidays/weekends were falsely rejected even when the prior closed session had
    not yet been published into `manifest.json`.
    """
    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    mf_path = manifest_path if manifest_path is not None else (SITE_DATA_DIR / "manifest.json")
    m = market.lower()

    if m not in ("tw", "us"):
        return True, "Global cross-asset update"

    tz = ZoneInfo("Asia/Taipei" if m == "tw" else "America/New_York")
    tz_label = "TST" if m == "tw" else "ET"
    local = now.astimezone(tz)
    d = local.date()
    trading_today = is_trading_day(m, d)
    open_dt = datetime.combine(d, datetime.min.time(), tzinfo=tz).replace(hour=9, minute=0 if m == "tw" else 30)
    close_dt = session_close_local(m, d)
    settle_min = 5 if m == "tw" else 15
    ready_dt = close_dt + timedelta(minutes=settle_min)

    if intraday_1h:
        if not trading_today:
            return False, f"{m.upper()} non-trading day/holiday ({local.strftime('%Y-%m-%d %H:%M')} {tz_label})"
        first_closed_1h = open_dt + timedelta(hours=1)
        if local < first_closed_1h or local > close_dt + timedelta(hours=1):
            return False, f"Outside {m.upper()} 1H closed-bar window ({local.strftime('%H:%M')} {tz_label})"
        return True, f"{m.upper()} intraday 1H window ({local.strftime('%Y-%m-%d %H:%M')} {tz_label})"

    # Daily post-close window on an active trading day
    if trading_today and local >= ready_dt:
        ec_note = " (early close 13:00 ET)" if is_early_close_day(m, d) else ""
        return True, f"{m.upper()} post-close window{ec_note} ({local.strftime('%Y-%m-%d %H:%M')} {tz_label})"

    # During active intraday trading session (open .. close + settle buffer): strictly block daily run
    if trading_today and open_dt <= local < ready_dt:
        ec_note = " (early close 13:00 ET)" if is_early_close_day(m, d) else ""
        return (
            False,
            f"INTRADAY_NOT_CLOSED: Before {m.upper()} market close{ec_note} ({local.strftime('%H:%M')} {tz_label})",
        )

    # Pre-open (e.g. delayed GH Actions cron past 00:00 local) OR weekend/holiday:
    # Check existing manifest fail-closed; if last completed trading session is missing/stale/error, catch up!
    mf_check = validate_manifest_fail_closed(mf_path, m, now_utc=now)
    if not mf_check.get("manifest_valid"):
        exp_iso = mf_check.get("expected_latest_closed_bar_utc") or ""
        return (
            True,
            f"{m.upper()} delayed post-close catch-up ({local.strftime('%Y-%m-%d %H:%M')} {tz_label}; "
            f"manifest={mf_check.get('freshness_status')}, expected={exp_iso})",
        )

    if not trading_today:
        return False, f"{m.upper()} non-trading day/holiday and already current ({local.strftime('%Y-%m-%d %H:%M')} {tz_label})"
    return False, f"Pre-open {m.upper()} already current for prior session ({local.strftime('%H:%M')} {tz_label})"


def _cutoff_completed_date(market: str, *, now_utc: datetime | None = None) -> str | None:
    """Return latest disallowed in-progress trading date (prevents partial intraday daily bars)."""
    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    m = market.lower()
    if m == "us":
        ny_now = now.astimezone(ZoneInfo("America/New_York"))
        if is_trading_day("us", ny_now.date()):
            close_dt = session_close_local("us", ny_now.date()) + timedelta(minutes=5)
            if ny_now < close_dt:
                return ny_now.strftime("%Y-%m-%d")
    elif m == "tw":
        tw_now = now.astimezone(ZoneInfo("Asia/Taipei"))
        if is_trading_day("tw", tw_now.date()):
            close_dt = session_close_local("tw", tw_now.date()) + timedelta(minutes=5)
            if tw_now < close_dt:
                return tw_now.strftime("%Y-%m-%d")
    elif m == "global":
        # Prevent Asian-morning / US-evening runs (e.g. 03:00 UTC) from stamping unclosed next-day Asian/futures bars
        tw_now = now.astimezone(ZoneInfo("Asia/Taipei"))
        if is_trading_day("tw", tw_now.date()):
            close_dt = session_close_local("tw", tw_now.date()) + timedelta(minutes=5)
            if tw_now < close_dt:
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
    market: str = "tw",
) -> dict[str, dict[str, Any]]:
    """Fetch prioritized 1H bars within time budget, strictly sanitizing unclosed & synthetic zero-vol bars."""
    import hashlib
    now_dt = datetime.now(timezone.utc)
    merged: dict[str, dict[str, Any]] = {}
    # Immutable source observations (including quarantine) survive cache normalization.
    conn.execute("""CREATE TABLE IF NOT EXISTS equity_hourly_receipt(
        market TEXT, symbol TEXT, digest TEXT, raw_json TEXT NOT NULL,
        reconciliation_json TEXT NOT NULL, observed_at TEXT NOT NULL,
        PRIMARY KEY(market,symbol,digest))""")

    def normalize(sym, raw):
        clean, evidence = reconcile_equity_hourly(market, raw, now_dt)
        original = json.dumps(raw,ensure_ascii=False,separators=(",",":"))
        ev_json = json.dumps(evidence,ensure_ascii=False,separators=(",",":"))
        key = hashlib.sha256((original+"\n"+ev_json).encode()).hexdigest()
        conn.execute("INSERT OR IGNORE INTO equity_hourly_receipt VALUES(?,?,?,?,?,?)",
                     (market,sym,key,original,ev_json,now_dt.isoformat()))
        # Consumers see only the last contiguous segment. Older valid segments
        # remain in the receipt; a missing interval cannot bridge a moving average.
        size = min(180,evidence["contiguous_tail"])
        return clean[-size:] if size else [], evidence

    def cache_rows(bars):
        return [dict(zip(("t","o","h","l","c","v"),b)) for b in bars]

    for sym, entry in cached_meta.items():
        clean, evidence = normalize(sym, entry.get("bars", []))
        merged[sym] = {**entry, "bars": clean}
        if clean != entry.get("bars", []):
            # Preserve original timestamp: repairing an archive is not a current fetch.
            conn.execute("UPDATE ohlcv_1h_cache SET bars_json=? WHERE symbol=?",
                         (json.dumps(cache_rows(clean),separators=(",",":")),sym))
    conn.commit()
    if not to_fetch or max_seconds <= 0:
        return merged

    fetched, _ = fetch_yahoo_batch(
        to_fetch, interval="60m", default_range="3mo", max_workers=4,
        pace_sec=0.052, max_seconds=float(max_seconds),
    )
    for sym, bars in fetched.items():
        trimmed, evidence = normalize(sym, bars)
        old=merged.get(sym, {})
        old_bars=old.get("bars") or []
        if old_bars and (evidence["fatal"] or evidence["unresolved_sessions"]):
            z=ZoneInfo("Asia/Taipei" if market=="tw" else "America/New_York")
            bad=set(evidence["unresolved_sessions"])
            if evidence["fatal"] or any(datetime.fromtimestamp(b[0],timezone.utc).astimezone(z).date().isoformat() in bad for b in old_bars):
                # Contradicted cached observations cannot stay fresh. Preserve
                # old raw receipt, quarantine affected sessions, use safe tail.
                safe=[] if evidence["fatal"] else [b for b in old_bars if datetime.fromtimestamp(b[0],timezone.utc).astimezone(z).date().isoformat() not in bad]
                tail=contiguous_hourly_tail(market,safe)
                old_bars=safe[-tail:] if tail else []
                merged[sym]={**old,"bars":old_bars}
                conn.execute("UPDATE ohlcv_1h_cache SET bars_json=? WHERE symbol=?",
                             (json.dumps(cache_rows(old_bars),separators=(",",":")),sym))
        if not trimmed or (old_bars and trimmed[-1][0]<old_bars[-1][0]):
            continue
        if len(trimmed)<STRUCTURE_MIN_CLOSED_BARS and len(old_bars)>=STRUCTURE_MIN_CLOSED_BARS:
            # Never bridge disjoint observations or shorten a usable prior cache.
            continue
        tier=tier_by_sym.get(sym,"")
        updated_at=upsert_1h_bars(conn,sym,cache_rows(trimmed),tier=tier)
        merged[sym]={"updated_at":updated_at,"tier":tier,"bars":trimmed}
    conn.commit()
    return merged


def _build_equity_timeframe_validation(
    market: str,
    stocks: list[dict[str, Any]],
    official_universe_count: int,
    as_of_date: str | None,
    now_dt: datetime | None = None,
    source_error_1d_count: int = 0,
    source_error_1h_count: int = 0,
) -> dict[str, Any]:
    """Per-symbol, per-timeframe (1D & 1H) freshness, history-sufficiency & structure-eligibility validation."""
    now = (now_dt or datetime.now(timezone.utc)).astimezone(timezone.utc)
    exp_1d = expected_latest_closed_bar_utc(market, "1d", now_utc=now)
    exp_1h = expected_latest_closed_bar_utc(market, "1h", now_utc=now)
    exp_1d_date = exp_1d.astimezone(ZoneInfo("Asia/Taipei" if market == "tw" else "America/New_York")).date().isoformat()
    exp_1h_ms = int(exp_1h.timestamp() * 1000)

    d1_valid = 0
    d1_hist_ok = 0
    d1_fresh = 0
    d1_future = 0
    h1_valid = 0
    h1_fresh = 0
    h1_future = 0
    h1_struct_eligible = 0
    h1_struct_fresh = 0
    h1_mismatch = 0
    latest_h1_close_ms = 0

    for st in stocks:
        b1d = st.get("bars_1d") or []
        if b1d:
            d1_valid += 1
            if len(b1d) >= 25:
                d1_hist_ok += 1
            last_d = str(b1d[-1][0])[:10]
            if last_d == exp_1d_date:
                d1_fresh += 1
            elif last_d > exp_1d_date:
                d1_future += 1

        b1h = st.get("bars_1h") or []
        if len(b1h) >= 5:
            h1_valid += 1
            valid, _ = _validate_ohlcv_series(b1h, market=market, tf="1h", max_close_ms=exp_1h_ms)
            if not valid:
                h1_future += 1
                continue
            eligible = contiguous_hourly_tail(market, b1h) >= STRUCTURE_MIN_CLOSED_BARS
            if eligible:
                h1_struct_eligible += 1
            last_open_ms = int(b1h[-1][0]) * 1000
            try:
                last_close_ms = normalize_and_validate_bar_close_ms(market, "1h", last_open_ms)
            except ValueError:
                h1_future += 1
                continue
            if last_close_ms > latest_h1_close_ms:
                latest_h1_close_ms = last_close_ms
            if last_close_ms == exp_1h_ms:
                h1_fresh += 1
                h1_struct_fresh += int(eligible)
            elif last_close_ms > exp_1h_ms:
                h1_future += 1
            # Same-day 1D vs last closed 1H consistency check (<= 0.5% tolerance)
            if b1d and str(b1d[-1][0])[:10] == as_of_date:
                tz = ZoneInfo("Asia/Taipei" if market == "tw" else "America/New_York")
                h1_date = datetime.fromtimestamp(last_open_ms / 1000.0, tz=timezone.utc).astimezone(tz).date().isoformat()
                d_close = float(b1d[-1][4])
                h_close = float(b1h[-1][4])
                session_close_ms = int(session_close_local(market, datetime.fromisoformat(h1_date).date()).timestamp()*1000)
                if h1_date == as_of_date and last_close_ms == session_close_ms and d_close > 0 and abs(h_close - d_close) / d_close * 100.0 > 0.5:
                    h1_mismatch += 1

    latest_1d_utc = daily_close_utc_iso(market, as_of_date)
    latest_1h_utc = to_utc_iso(datetime.fromtimestamp(latest_h1_close_ms / 1000.0, tz=timezone.utc)) if latest_h1_close_ms else None
    denom = max(1, official_universe_count)

    d1_cov_pct = round(100.0 * d1_valid / denom, 2)
    d1_hist_cov_pct = round(100.0 * d1_hist_ok / denom, 2)
    d1_fresh_pct = round(100.0 * d1_fresh / denom, 2)
    h1_cov_pct = round(100.0 * h1_valid / denom, 2)
    h1_hist_cov_pct = round(100.0 * h1_struct_eligible / denom, 2)
    h1_fresh_pct = round(100.0 * h1_fresh / denom, 2)
    # Structure-eligible & fresh 1H scan rate (symbols that have both >=52 closed 1H bars AND exact aligned expected 1H bar)
    h1_scan_rate_pct = round(100.0 * h1_struct_fresh / denom, 2)

    d1_fresh_info = classify_market_freshness(
        market,
        latest_1d_utc,
        primary_timeframe="1d",
        now_utc=now,
        coverage_pct=d1_cov_pct,
        fresh_coverage_pct=d1_fresh_pct,
        min_coverage_pct=85.0,
        source_error=(d1_valid == 0 or d1_future > 0),
    )
    h1_fresh_info = classify_market_freshness(
        market,
        latest_1h_utc,
        primary_timeframe="1h",
        now_utc=now,
        coverage_pct=h1_cov_pct,
        fresh_coverage_pct=h1_fresh_pct,
        min_coverage_pct=20.0,
        source_error=(h1_valid == 0 or h1_future > 0),
    )

    return {
        "official_universe_count": official_universe_count,
        "valid_market_data_count": d1_valid,
        "history_sufficient_count": d1_hist_ok,
        "latest_bar_fresh_count": d1_fresh,
        "structure_scanned_count": h1_struct_fresh,
        "future_bar_anomaly_count": d1_future,
        "stale_symbols": max(0, d1_valid - d1_fresh - d1_future),
        "source_error_symbols": source_error_1d_count,
        "coverage_pct": d1_cov_pct,
        "historical_coverage_pct": d1_hist_cov_pct,
        "fresh_coverage_pct": d1_fresh_pct,
        "structure_scan_rate_pct": h1_scan_rate_pct,
        "session_phase": d1_fresh_info["session_phase"],
        "intraday_bar_pending": d1_fresh_info["intraday_bar_pending"],
        "latest_closed_bar_utc": {
            "1d": latest_1d_utc,
            "1h": latest_1h_utc,
        },
        "by_timeframe": {
            "1d": {
                "expected_closed_bar_utc": to_utc_iso(exp_1d),
                "latest_closed_bar_utc": latest_1d_utc,
                "tf_freshness_status": d1_fresh_info["freshness_status"],
                "session_phase": d1_fresh_info["session_phase"],
                "intraday_bar_pending": d1_fresh_info["intraday_bar_pending"],
                "valid_symbols": d1_valid,
                "history_sufficient_symbols": d1_hist_ok,
                "fresh_symbols": d1_fresh,
                "future_anomaly_symbols": d1_future,
                "stale_symbols": max(0, d1_valid - d1_fresh - d1_future),
                "missing_symbols": max(0, official_universe_count - d1_valid),
                "source_error_symbols": source_error_1d_count,
                "coverage_pct": d1_cov_pct,
                "historical_coverage_pct": d1_hist_cov_pct,
                "fresh_coverage_pct": d1_fresh_pct,
                "fresh_pct": d1_fresh_pct,
            },
            "1h": {
                "expected_closed_bar_utc": to_utc_iso(exp_1h),
                "latest_closed_bar_utc": latest_1h_utc,
                "tf_freshness_status": h1_fresh_info["freshness_status"],
                "session_phase": h1_fresh_info["session_phase"],
                "intraday_bar_pending": h1_fresh_info["intraday_bar_pending"],
                "valid_symbols": h1_valid,
                "history_sufficient_symbols": h1_struct_eligible,
                "fresh_symbols": h1_fresh,
                "future_anomaly_symbols": h1_future,
                "stale_symbols": max(0, h1_valid - h1_fresh - h1_future),
                "missing_symbols": max(0, official_universe_count - h1_valid),
                "source_error_symbols": source_error_1h_count,
                "structure_eligible_symbols": h1_struct_eligible,
                "structure_scannable_symbols": h1_struct_fresh,
                "coverage_pct": h1_cov_pct,
                "historical_coverage_pct": h1_hist_cov_pct,
                "fresh_coverage_pct": h1_fresh_pct,
                "fresh_pct": h1_fresh_pct,
                "structure_scan_rate_pct": h1_scan_rate_pct,
                "daily_1h_mismatch_count": h1_mismatch,
            },
        },
    }


def _build_crypto_timeframe_validation(
    symbols: list[str],
    bars_1d: dict[str, list[dict[str, Any]]],
    bars_4h: dict[str, list[dict[str, Any]]],
    bars_30m: dict[str, list[dict[str, Any]]],
    now_dt: datetime | None = None,
    source_errors_by_tf: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Per-symbol, per-timeframe (1D, 4H, 30M) validation for Binance USDT-M Perpetuals."""
    now = (now_dt or datetime.now(timezone.utc)).astimezone(timezone.utc)
    total = len(symbols)
    denom = max(1, total)
    err_counts = source_errors_by_tf or {}
    by_tf: dict[str, Any] = {}
    latest_map: dict[str, str | None] = {}

    for tf_name, bar_map, step_ms in [
        ("1d", bars_1d, 86_400_000),
        ("4h", bars_4h, 14_400_000),
        ("30m", bars_30m, 1_800_000),
    ]:
        exp_dt = expected_latest_closed_bar_utc("crypto", tf_name, now_utc=now)
        exp_ms = int(exp_dt.timestamp() * 1000)
        valid = 0
        fresh = 0
        future = 0
        struct_elig = 0
        struct_scannable = 0
        max_close_ms = 0
        for sym in symbols:
            arr = bar_map.get(sym) or []
            if not arr:
                continue
            valid += 1
            has_hist = len(arr) >= STRUCTURE_MIN_CLOSED_BARS
            if has_hist:
                struct_elig += 1
            # Strict Binance close_time_ms normalization (open + step or open + step - 1ms ONLY; non-aligned fails)
            last_bar = arr[-1]
            raw_close = int(last_bar["close_time_ms"])
            if "open_time_ms" in last_bar and last_bar["open_time_ms"] is not None:
                try:
                    c_ms = normalize_and_validate_bar_close_ms("crypto", tf_name, int(last_bar["open_time_ms"]), raw_close)
                except ValueError:
                    future += 1
                    continue
            else:
                # Minimal fixture fallback (only close_time_ms provided): allow exact step boundary or -1ms ONLY
                if raw_close % step_ms == 0:
                    c_ms = raw_close
                elif (raw_close + 1) % step_ms == 0:
                    c_ms = raw_close + 1
                else:
                    future += 1
                    continue
            if c_ms > max_close_ms:
                max_close_ms = c_ms
            if c_ms == exp_ms:
                fresh += 1
                if has_hist:
                    struct_scannable += 1
            elif c_ms > exp_ms:
                future += 1
        latest_iso = to_utc_iso(datetime.fromtimestamp(max_close_ms / 1000.0, tz=timezone.utc)) if max_close_ms else None
        latest_map[tf_name] = latest_iso
        cov_pct = round(100.0 * valid / denom, 2)
        hist_cov_pct = round(100.0 * struct_elig / denom, 2)
        fresh_pct = round(100.0 * fresh / denom, 2)
        scan_rate_pct = round(100.0 * struct_scannable / denom, 2)
        tf_fresh = classify_market_freshness(
            "crypto",
            latest_iso,
            primary_timeframe=tf_name,
            now_utc=now,
            coverage_pct=cov_pct,
            fresh_coverage_pct=fresh_pct,
            min_coverage_pct=90.0,
            source_error=(valid == 0 or future > 0),
        )
        by_tf[tf_name] = {
            "expected_closed_bar_utc": to_utc_iso(exp_dt),
            "latest_closed_bar_utc": latest_iso,
            "tf_freshness_status": tf_fresh["freshness_status"],
            "session_phase": tf_fresh["session_phase"],
            "intraday_bar_pending": False,
            "valid_symbols": valid,
            "history_sufficient_symbols": struct_elig,
            "fresh_symbols": fresh,
            "future_anomaly_symbols": future,
            "stale_symbols": max(0, valid - fresh - future),
            "missing_symbols": max(0, total - valid),
            "source_error_symbols": int(err_counts.get(tf_name, 0)),
            "structure_eligible_symbols": struct_elig,
            "structure_scannable_symbols": struct_scannable,
            "coverage_pct": cov_pct,
            "historical_coverage_pct": hist_cov_pct,
            "fresh_coverage_pct": fresh_pct,
            "fresh_pct": fresh_pct,
            "structure_scan_rate_pct": scan_rate_pct,
        }

    return {
        "official_universe_count": total,
        "valid_market_data_count": by_tf["4h"]["valid_symbols"],
        "history_sufficient_count": by_tf["4h"]["history_sufficient_symbols"],
        "latest_bar_fresh_count": by_tf["4h"]["fresh_symbols"],
        "structure_scanned_count": by_tf["4h"]["structure_scannable_symbols"],
        "future_bar_anomaly_count": by_tf["4h"]["future_anomaly_symbols"],
        "stale_symbols": by_tf["4h"]["stale_symbols"],
        "source_error_symbols": sum(int(v) for v in err_counts.values()),
        "coverage_pct": by_tf["4h"]["coverage_pct"],
        "historical_coverage_pct": by_tf["4h"]["historical_coverage_pct"],
        "fresh_coverage_pct": by_tf["4h"]["fresh_coverage_pct"],
        "structure_scan_rate_pct": by_tf["4h"]["structure_scan_rate_pct"],
        "session_phase": "CONTINUOUS_24_7",
        "intraday_bar_pending": False,
        "latest_closed_bar_utc": latest_map,
        "by_timeframe": by_tf,
    }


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
    if len(s) == 10 and s[4] == "-" and s[7] == "-":
        s = s + "T00:00:00Z"
    return parse_utc_iso(s)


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
    *,
    latest_closed_bar_utc: str | None = None,
    coverage_pct: float = 100.0,
    prev_watermark_utc: str | None = None,
    now_dt: datetime | None = None,
) -> str:
    """Delegate to P0 6-state classifier (FRESH / MARKET_CLOSED_EXPECTED / NO_NEW_CANDLE / STALE / PARTIAL_COVERAGE / SOURCE_ERROR)."""
    m = market.lower()
    if m == "global":
        if not live_ok or integrity_status == "FAIL":
            return "SOURCE_ERROR"
        if lag_hours is None or lag_hours > 96.0:
            return "STALE"
        return "FRESH" if lag_hours <= 36.0 else "MARKET_CLOSED_EXPECTED"

    primary_tf = "4h" if m == "crypto" else "1d"
    res = classify_market_freshness(
        m,
        latest_closed_bar_utc,
        primary_timeframe=primary_tf,
        now_utc=now_dt,
        coverage_pct=coverage_pct,
        min_coverage_pct=90.0,
        source_error=(not live_ok or integrity_status == "FAIL"),
        prev_watermark_utc=prev_watermark_utc,
    )
    return res["freshness_status"]


def _verify_market_file_consistency(market: str, expected_count: int | None = None) -> dict[str, Any]:
    """Delegate strictly to the unified P0-3 snapshot content consistency verifier."""
    res = verify_market_snapshot_consistency(SITE_DATA_DIR, market)
    if expected_count is not None and res.get("latest_count") is not None and res["latest_count"] != expected_count:
        res = {
            **res,
            "status": "FAIL",
            "issues": [*res.get("issues", []), f"count_mismatch:manifest={expected_count},latest={res['latest_count']}"],
        }
    return res


def run_tw_pipeline(
    conn: sqlite3.Connection,
    tax: dict[str, Any],
    force_full: bool = False,
    history_days: int = 60,
    max_1h_seconds: int = DEFAULT_MAX_1H_SECONDS,
) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc).isoformat()
    print("[TW] Fetching official TWSE/TPEx full-market quotes, shares/capital, sectors & T86 flows...", flush=True)
    official = fetch_tw_official_universe(conn=conn)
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
    merged_1h = _sync_1h_dynamic(conn, to_fetch_1h, tier_by_sym, cached_1h, max_seconds=max_1h_seconds, market="tw")

    for st in analytics["stocks"]:
        ys = st["yahoo_symbol"]
        entry = merged_1h.get(ys)
        b1h = entry["bars"] if entry else []
        st["bars_1h"] = b1h
        st["has_1h"] = len(b1h) >= 5
        st["h1_updated_at"] = (entry["updated_at"][:16] + "Z") if (entry and entry.get("updated_at")) else ""
        st["h1_tier"] = tier_by_sym.get(ys) or (entry.get("tier", "") if entry else "")
        st["sh"] = shard_for_code(st["code"])

    official_universe_cnt = max(int(official.get("official_eligible_count") or 0), len(stock_meta))
    tf_validation = _build_equity_timeframe_validation(
        market="tw",
        stocks=analytics["stocks"],
        official_universe_count=official_universe_cnt,
        as_of_date=analytics["as_of_date"],
        source_error_1d_count=len(yf_errs),
    )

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
        symbols_requested=official_universe_cnt,
        symbols_succeeded=len(analytics["stocks"]),
        errors=errors,
        source_freshness=tw_freshness,
    )
    integrity["timeframe_validation"] = tf_validation
    if official.get("board_completeness"):
        integrity["board_completeness"] = official["board_completeness"]
        analytics["board_completeness"] = official["board_completeness"]
    analytics["integrity"] = integrity
    analytics["timeframe_validation"] = tf_validation
    analytics["market_data_as_of_utc"] = tf_validation["latest_closed_bar_utc"]["1d"]
    analytics["latest_closed_bar_utc"] = tf_validation["latest_closed_bar_utc"]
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
    expected_tw_date = (
        official.get("expected_tw_date")
        or expected_latest_closed_bar_utc("tw", "1d").astimezone(ZoneInfo("Asia/Taipei")).date().isoformat()
    )
    twse_live_dates = {r["trade_date"] for r in twse_live}
    tpex_live_dates = {r["trade_date"] for r in tpex_live}
    twse_matches_expected = (twse_live_dates == {expected_tw_date}) and (official.get("twse_date") == expected_tw_date)
    tpex_matches_expected = (tpex_live_dates == {expected_tw_date}) and (official.get("tpex_date") == expected_tw_date)
    tf_1d_obj = tf_validation["by_timeframe"]["1d"]
    tf_1h_obj = tf_validation["by_timeframe"]["1h"]
    d1_fresh_cov = float(tf_1d_obj["fresh_coverage_pct"])
    d1_future_anomalies = int(tf_1d_obj.get("future_anomaly_symbols", 0))
    h1_future_anomalies = int(tf_1h_obj.get("future_anomaly_symbols", 0))
    d1_tf_status = str(tf_1d_obj.get("tf_freshness_status") or "SOURCE_ERROR")

    bc = official.get("board_completeness") if isinstance(official.get("board_completeness"), dict) else None
    bc_reasons: list[str] = []
    if bc is None:
        bc_reasons.append("missing_board_completeness")
    else:
        if not bc.get("official_universe_trusted"):
            bc_reasons.append("official_universe_untrusted")
        if not bc.get("completeness_gate_passed"):
            for rsn in bc.get("completeness_gate_reasons") or ["completeness_gate_failed"]:
                if rsn not in bc_reasons:
                    bc_reasons.append(str(rsn))
        twse_bc = bc.get("twse") if isinstance(bc.get("twse"), dict) else {}
        tpex_bc = bc.get("tpex") if isinstance(bc.get("tpex"), dict) else {}
        if not twse_bc.get("official_master_trusted"):
            if "twse_official_master_untrusted" not in bc_reasons:
                bc_reasons.append("twse_official_master_untrusted")
        if not tpex_bc.get("official_master_trusted"):
            if "tpex_official_master_untrusted" not in bc_reasons:
                bc_reasons.append("tpex_official_master_untrusted")
        if bc.get("total_official_universe_count") is None or int(bc.get("total_official_universe_count") or 0) <= 0:
            bc_reasons.append("total_official_universe_count_missing")
    board_completeness_ok = len(bc_reasons) == 0

    universe_breakdown = {
        "official_universe_count": official_universe_cnt,
        "full_universe_count": len(stock_meta),
        "twse_count": twse_out_cnt,
        "tpex_count": tpex_out_cnt,
        "valid_rs_count": len(analytics["stocks"]),
        "dual_tf_1h_count": h1_out_cnt,
        "liquid_count": liquid_out_cnt,
        "expected_tw_date": expected_tw_date,
        "twse_date": official.get("twse_date"),
        "tpex_date": official.get("tpex_date"),
        "twse_matches_expected": twse_matches_expected,
        "tpex_matches_expected": tpex_matches_expected,
        "twse_source": official.get("twse_source", "unknown"),
        "tpex_source": official.get("tpex_source", "unknown"),
        "board_fallback_used": board_fallback_used,
        "board_completeness_ok": board_completeness_ok,
        "board_completeness_reasons": bc_reasons,
        "official_universe_trusted": bool(bc.get("official_universe_trusted")) if bc else False,
        "twse_master_source": ((bc.get("twse") or {}).get("official_master_source")) if bc else "missing",
        "tpex_master_source": ((bc.get("tpex") or {}).get("official_master_source")) if bc else "missing",
    }
    analytics["universe_breakdown"] = universe_breakdown
    integrity["universe_breakdown"] = universe_breakdown

    # Hard fail-closed gate: NEVER overwrite full TW universe with partial, mismatched, future-anomalous,
    # untrusted official-universe, or stale-board data.
    # BOTH TWSE and TPEx dates MUST strictly equal `expected_tw_date`, board_completeness MUST be trusted & healthy,
    # AND 1D/1H TF anomalies MUST be zero.
    tw_gate_failed = (
        len(analytics["stocks"]) < 1500
        or twse_out_cnt < 800
        or tpex_out_cnt < 700
        or integrity.get("status") == "FAIL"
        or not twse_live
        or not tpex_live
        or not twse_matches_expected
        or not tpex_matches_expected
        or not board_completeness_ok
        or analytics.get("as_of_date") != expected_tw_date
        or d1_fresh_cov < 85.0
        or d1_future_anomalies > 0
        or h1_future_anomalies > 0
        or d1_tf_status not in ("FRESH", "MARKET_CLOSED_EXPECTED", "NO_NEW_CANDLE")
    )
    if tw_gate_failed:
        integrity["status"] = "FAIL"
        integrity["preserved_last_valid_data"] = True
        errors.append(
            f"tw_integrity_gate_blocked_overwrite:total={len(analytics['stocks'])},official={official_universe_cnt},"
            f"twse={twse_out_cnt},tpex={tpex_out_cnt},expected_tw_date={expected_tw_date},"
            f"twse_date={official.get('twse_date')},tpex_date={official.get('tpex_date')},"
            f"as_of_date={analytics.get('as_of_date')},d1_fresh_cov={d1_fresh_cov},"
            f"d1_future={d1_future_anomalies},h1_future={h1_future_anomalies},d1_tf_status={d1_tf_status},"
            f"board_completeness_ok={board_completeness_ok},bc_reasons={bc_reasons}"
        )
        record_pipeline_run(
            conn,
            market="tw",
            started_at=started_at,
            status="FAILED_INTEGRITY_GATE",
            as_of_date=analytics["as_of_date"],
            symbols_requested=official_universe_cnt,
            symbols_succeeded=len(analytics["stocks"]),
            integrity=integrity,
            errors=errors,
        )
        print(
            f"[TW] INTEGRITY GATE BLOCKED OVERWRITE: stocks={len(analytics['stocks'])} "
            f"(TWSE={twse_out_cnt}, TPEx={tpex_out_cnt}, twse_date={official.get('twse_date')}, "
            f"tpex_date={official.get('tpex_date')}, d1_status={d1_tf_status}, d1_fut={d1_future_anomalies}, h1_fut={h1_future_anomalies}). "
            f"Preserved existing latest_tw.json.",
            flush=True,
        )
        return analytics

    save_snapshot(conn, "tw", analytics["as_of_date"], {k: v for k, v in analytics.items() if k not in ("stocks", "concepts_data")})
    record_sqlite_generation_watermark(conn, "tw", analytics["as_of_date"])
    record_pipeline_run(
        conn,
        market="tw",
        started_at=started_at,
        status="SUCCESS",
        as_of_date=analytics["as_of_date"],
        symbols_requested=official_universe_cnt,
        symbols_succeeded=len(analytics["stocks"]),
        integrity=integrity,
        errors=errors,
    )
    staged_ok, staged_reason = _export_market_sharded_staged("tw", analytics, conn=conn, tax=tax)
    if not staged_ok:
        integrity["status"] = "FAIL"
        integrity["preserved_last_valid_data"] = True
        errors.append(f"tw_staged_publish_gate_failed:{staged_reason}")
        record_pipeline_run(
            conn,
            market="tw",
            started_at=started_at,
            status="FAILED_INTEGRITY_GATE",
            as_of_date=analytics["as_of_date"],
            symbols_requested=official_universe_cnt,
            symbols_succeeded=len(analytics["stocks"]),
            integrity=integrity,
            errors=errors,
        )
        print(f"[TW] STAGED SNAPSHOT GATE FAILED ({staged_reason}). Rolled back to last valid snapshot.", flush=True)
        return analytics

    ensure_sqlite_healthy_and_backup(create_backup=True)
    print(
        f"[TW] Done. as_of={analytics['as_of_date']}, stocks={len(analytics['stocks'])}/{official_universe_cnt}, "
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
    merged_1h = _sync_1h_dynamic(conn, to_fetch_1h, tier_by_sym, cached_1h, max_seconds=max_1h_seconds, market="us")

    for st in analytics["stocks"]:
        ys = st["yahoo_symbol"]
        entry = merged_1h.get(ys)
        b1h = entry["bars"] if entry else []
        st["bars_1h"] = b1h
        st["has_1h"] = len(b1h) >= 5
        st["h1_updated_at"] = (entry["updated_at"][:16] + "Z") if (entry and entry.get("updated_at")) else ""
        st["h1_tier"] = tier_by_sym.get(ys) or (entry.get("tier", "") if entry else "")
        st["sh"] = shard_for_code(st["code"])

    us_official_universe_cnt = max(int(us_stats.get("official_eligible_count") or 0), len(stock_meta))
    tf_validation = _build_equity_timeframe_validation(
        market="us",
        stocks=analytics["stocks"],
        official_universe_count=us_official_universe_cnt,
        as_of_date=analytics["as_of_date"],
        source_error_1d_count=len(yf_errs),
    )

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
        symbols_requested=us_official_universe_cnt,
        symbols_succeeded=len(analytics["stocks"]),
        errors=errors,
        source_freshness=us_freshness,
    )
    integrity["timeframe_validation"] = tf_validation
    analytics["integrity"] = integrity
    analytics["timeframe_validation"] = tf_validation
    analytics["market_data_as_of_utc"] = tf_validation["latest_closed_bar_utc"]["1d"]
    analytics["latest_closed_bar_utc"] = tf_validation["latest_closed_bar_utc"]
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

    expected_us_date = expected_latest_closed_bar_utc("us", "1d").astimezone(ZoneInfo("America/New_York")).date().isoformat()
    us_tf_1d = tf_validation["by_timeframe"]["1d"]
    us_tf_1h = tf_validation["by_timeframe"]["1h"]
    us_d1_fresh_cov = float(us_tf_1d["fresh_coverage_pct"])
    us_d1_future = int(us_tf_1d.get("future_anomaly_symbols", 0))
    us_h1_future = int(us_tf_1h.get("future_anomaly_symbols", 0))
    us_d1_status = str(us_tf_1d.get("tf_freshness_status") or "SOURCE_ERROR")

    # Hard fail-closed gate: enforce exact expected latest US trading day, fresh coverage >= 85%, and zero TF anomalies.
    us_gate_failed = (
        len(analytics["stocks"]) < 3000
        or integrity.get("status") == "FAIL"
        or not analytics.get("as_of_date")
        or analytics.get("as_of_date") != expected_us_date
        or us_d1_fresh_cov < 85.0
        or us_d1_future > 0
        or us_h1_future > 0
        or us_d1_status not in ("FRESH", "MARKET_CLOSED_EXPECTED", "NO_NEW_CANDLE")
    )
    if us_gate_failed:
        integrity["status"] = "FAIL"
        integrity["preserved_last_valid_data"] = True
        errors.append(
            f"us_integrity_gate_blocked_overwrite:total={len(analytics['stocks'])},official={us_official_universe_cnt},"
            f"as_of_date={analytics.get('as_of_date')},expected_us_date={expected_us_date},"
            f"d1_fresh_cov={us_d1_fresh_cov},d1_future={us_d1_future},h1_future={us_h1_future},d1_status={us_d1_status}"
        )
        record_pipeline_run(
            conn,
            market="us",
            started_at=started_at,
            status="FAILED_INTEGRITY_GATE",
            as_of_date=analytics.get("as_of_date") or "",
            symbols_requested=us_official_universe_cnt,
            symbols_succeeded=len(analytics["stocks"]),
            integrity=integrity,
            errors=errors,
        )
        print(
            f"[US] INTEGRITY GATE BLOCKED OVERWRITE: stocks={len(analytics['stocks'])}/{us_official_universe_cnt}, "
            f"as_of={analytics.get('as_of_date')} vs expected={expected_us_date}, d1_fresh={us_d1_fresh_cov}%, "
            f"d1_status={us_d1_status}. Preserved existing latest_us.json.",
            flush=True,
        )
        return analytics

    save_snapshot(conn, "us", analytics["as_of_date"], {k: v for k, v in analytics.items() if k not in ("stocks", "concepts_data")})
    record_sqlite_generation_watermark(conn, "us", analytics["as_of_date"])
    record_pipeline_run(
        conn,
        market="us",
        started_at=started_at,
        status="SUCCESS",
        as_of_date=analytics["as_of_date"],
        symbols_requested=us_official_universe_cnt,
        symbols_succeeded=len(analytics["stocks"]),
        integrity=integrity,
        errors=errors,
    )
    staged_ok, staged_reason = _export_market_sharded_staged("us", analytics, conn=conn, tax=tax)
    if not staged_ok:
        integrity["status"] = "FAIL"
        integrity["preserved_last_valid_data"] = True
        errors.append(f"us_staged_publish_gate_failed:{staged_reason}")
        record_pipeline_run(
            conn,
            market="us",
            started_at=started_at,
            status="FAILED_INTEGRITY_GATE",
            as_of_date=analytics["as_of_date"],
            symbols_requested=us_official_universe_cnt,
            symbols_succeeded=len(analytics["stocks"]),
            integrity=integrity,
            errors=errors,
        )
        print(f"[US] STAGED SNAPSHOT GATE FAILED ({staged_reason}). Rolled back to last valid snapshot.", flush=True)
        return analytics

    ensure_sqlite_healthy_and_backup(create_backup=True)
    print(
        f"[US] Done. as_of={analytics['as_of_date']}, stocks={len(analytics['stocks'])}/{us_official_universe_cnt}, "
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


def _export_market_sharded(market: str, analytics: dict[str, Any]) -> dict[str, Any]:
    """Export lightweight latest JSON + concepts JSON + 32 sharded chart bundles + Top 150 warm bundle + snapshot evidence."""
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

    # 32 Sharded charts directory: site/data/charts/{market}/top.json + s0..s31.json
    chart_dir = SITE_DATA_DIR / "charts" / market
    _write_json(chart_dir / "top.json", top_bundle)
    shard_objs_by_idx: dict[int, dict[str, Any]] = {}
    shard_bytes_by_idx: dict[int, bytes] = {}
    for i, sh_obj in enumerate(shards):
        sp = chart_dir / f"s{i}.json"
        _write_json(sp, sh_obj)
        shard_objs_by_idx[i] = sh_obj
        shard_bytes_by_idx[i] = sp.read_bytes()
    top_bytes = (chart_dir / "top.json").read_bytes()

    snap_ev = compute_snapshot_evidence(
        market,
        str(analytics.get("as_of_date") or ""),
        light_stocks,
        shard_objs_by_idx,
        shard_bytes_by_idx,
        top_bytes,
        expected_shards=NUM_CHART_SHARDS,
    )
    analytics["snapshot_id"] = snap_ev["snapshot_id"]
    analytics["snapshot_evidence"] = snap_ev

    latest_payload = {
        k: v for k, v in analytics.items() if k not in ("stocks", "replay_snapshots", "concepts_data")
    }
    latest_payload["snapshot_id"] = snap_ev["snapshot_id"]
    latest_payload["snapshot_evidence"] = snap_ev
    latest_payload["stocks"] = light_stocks
    _write_json(SITE_DATA_DIR / f"latest_{market}.json", latest_payload)

    # Dedicated L3 Concept Rotation & 60D Matrix bundle
    if analytics.get("concepts_data"):
        _write_json(SITE_DATA_DIR / f"concepts_{market}.json", analytics["concepts_data"])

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
    return snap_ev


def _export_market_sharded_staged(
    market: str,
    analytics: dict[str, Any],
    *,
    conn: sqlite3.Connection,
    tax: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    """Atomic staging wrapper for TW/US export: backs up existing snapshot, writes + validates via unified
    manifest validator & snapshot content verifier, and rolls back completely if any gate fails.
    """
    import shutil
    import tempfile

    m = market.lower()
    chart_dir = SITE_DATA_DIR / "charts" / m
    paths = [
        SITE_DATA_DIR / f"latest_{m}.json",
        SITE_DATA_DIR / f"concepts_{m}.json",
        SITE_DATA_DIR / f"replay_{m}.json",
        SITE_DATA_DIR / "alpha_radar_concepts.json",
        SITE_DATA_DIR / "manifest.json",
        chart_dir / "top.json",
    ] + [chart_dir / f"s{i}.json" for i in range(NUM_CHART_SHARDS)]

    with tempfile.TemporaryDirectory(prefix=f"{m}-snapshot-stage-") as tmp:
        backup = Path(tmp)
        original = {p for p in paths if p.exists()}
        for idx, p in enumerate(paths):
            if p in original:
                shutil.copy2(p, backup / str(idx))
        try:
            _export_market_sharded(m, analytics)
            if tax is not None:
                _export_alpha_radar_contract(tax)
            export_health_manifest(conn, tax=tax)

            mf_res = validate_manifest_fail_closed(SITE_DATA_DIR / "manifest.json", m)
            if not mf_res.get("manifest_valid"):
                raise RuntimeError(f"manifest_gate_failed:{mf_res.get('reason')}")
            snap_res = verify_market_snapshot_consistency(SITE_DATA_DIR, m)
            if snap_res.get("status") != "PASS":
                raise RuntimeError(f"snapshot_gate_failed:{','.join(snap_res.get('issues', [])[:5])}")
            return True, "OK"
        except Exception as exc:
            for idx, p in enumerate(paths):
                if p in original:
                    p.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(backup / str(idx), p)
                elif p.exists():
                    p.unlink()
            return False, str(exc)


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
        ensure_crypto_sqlite_healthy_and_backup,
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
    kline_errors_by_tf: dict[str, int] = {"1d": 0, "4h": 0, "30m": 0}

    client = BinanceFapiClient()
    conn = get_crypto_conn(site_data_dir=SITE_DATA_DIR)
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
                kline_errors_by_tf[iv] = len(k_errs)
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

            tf_validation = _build_crypto_timeframe_validation(
                symbols=symbols,
                bars_1d=bars_1d,
                bars_4h=bars_4h,
                bars_30m=bars_30m,
                source_errors_by_tf=kline_errors_by_tf,
            )
            latest_payload["timeframe_validation"] = tf_validation
            latest_payload["latest_closed_bar_utc"] = tf_validation["latest_closed_bar_utc"]
            latest_payload["market_data_as_of_utc"] = latest_payload["as_of_4h_utc"]
            latest_payload["integrity"]["timeframe_validation"] = tf_validation

            # Fail closed before publishing anything: a fresh BTC 4H alone does
            # not prove the whole multi-timeframe universe (1D, 4H, 30M) is current.
            # Exact closed-bar equality + strict Binance close_time_ms alignment for 1D, 4H, 30M.
            now_gate = datetime.now(timezone.utc)
            required = (
                ("1d", bars_1d, int(expected_latest_closed_bar_utc("crypto", "1d", now_utc=now_gate).timestamp() * 1000)),
                ("4h", bars_4h, int(expected_latest_closed_bar_utc("crypto", "4h", now_utc=now_gate).timestamp() * 1000)),
                ("30m", bars_30m, int(expected_latest_closed_bar_utc("crypto", "30m", now_utc=now_gate).timestamp() * 1000)),
            )
            def current(sym: str) -> bool:
                for tf_n, arr, exp_ms in required:
                    bars = arr.get(sym)
                    if not bars:
                        return False
                    try:
                        c_ms = normalize_and_validate_bar_close_ms(
                            "crypto", tf_n, int(bars[-1]["open_time_ms"]), int(bars[-1]["close_time_ms"])
                        )
                    except (ValueError, KeyError, TypeError):
                        return False
                    if c_ms != exp_ms:
                        return False
                return True
            ranked = {x["code"] for x in latest_payload["stocks"]}
            index_symbols = set(chart_idx_payload["symbols"])
            shard_symbols = [sym for shard in shards for sym in shard]
            fresh_count = sum(bool(current(sym)) for sym in ranked)
            tf_by = tf_validation.get("by_timeframe") or {}
            all_3_tfs_healthy = all(
                tf_by.get(tf_k, {}).get("tf_freshness_status") in ("FRESH", "NO_NEW_CANDLE")
                and int(tf_by.get(tf_k, {}).get("future_anomaly_symbols", 0)) == 0
                and float(tf_by.get(tf_k, {}).get("fresh_coverage_pct", 0.0)) >= 90.0
                for tf_k in ("1d", "4h", "30m")
            )
            if (latest_payload["integrity"]["status"] != "PASS"
                    or not all_3_tfs_healthy
                    or not current("BTCUSDT")
                    or fresh_count < 0.9 * len(symbols)
                    or ranked != index_symbols
                    or ranked != set(shard_symbols)
                    or len(shard_symbols) != len(ranked)):
                raise BinanceFapiError(
                    f"Crypto snapshot gate failed: ranked={len(ranked)}, fresh_all3_tf={fresh_count}, universe={len(symbols)}, all_3_tfs_healthy={all_3_tfs_healthy}",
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
            ensure_crypto_sqlite_healthy_and_backup(create_backup=True)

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
                    _write_json(chart_dir / "top.json", top_bundle)
                    shard_objs_by_idx: dict[int, dict[str, Any]] = {}
                    shard_bytes_by_idx: dict[int, bytes] = {}
                    for i, sh_obj in enumerate(shards):
                        sp = chart_dir / f"s{i}.json"
                        _write_json(sp, sh_obj)
                        shard_objs_by_idx[i] = sh_obj
                        shard_bytes_by_idx[i] = sp.read_bytes()
                    top_bytes = (chart_dir / "top.json").read_bytes()

                    snap_ev = compute_snapshot_evidence(
                        "crypto",
                        str(latest_payload["as_of_4h_utc"]),
                        latest_payload["stocks"],
                        shard_objs_by_idx,
                        shard_bytes_by_idx,
                        top_bytes,
                        expected_shards=len(shards),
                    )
                    latest_payload["snapshot_id"] = snap_ev["snapshot_id"]
                    latest_payload["snapshot_evidence"] = snap_ev
                    _write_json(SITE_DATA_DIR / "latest_crypto.json", latest_payload)
                    _write_json(SITE_DATA_DIR / "crypto_rs_history.json", rs_hist_payload)
                    _write_json(SITE_DATA_DIR / "crypto_chart_index.json", chart_idx_payload)
                    _merge_crypto_into_manifest(latest_payload, errors, api_diagnostics=client.get_diagnostics_summary())

                    mf_check = validate_manifest_fail_closed(SITE_DATA_DIR / "manifest.json", "crypto")
                    if not mf_check.get("manifest_valid"):
                        raise BinanceFapiError(
                            f"Crypto unified manifest gate failed: {mf_check.get('reason')}",
                            error_type="SCHEMA_VALIDATION_ERROR",
                            endpoint="snapshot_gate",
                        )
                    snap_check = verify_market_snapshot_consistency(SITE_DATA_DIR, "crypto")
                    if snap_check.get("status") != "PASS":
                        raise BinanceFapiError(
                            f"Crypto snapshot content consistency failed: {','.join(snap_check.get('issues', [])[:5])}",
                            error_type="SCHEMA_VALIDATION_ERROR",
                            endpoint="snapshot_gate",
                        )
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
                status="SOURCE_ERROR",
                as_of_utc=stale_entry.get("latest_closed_candle_utc") or "",
                as_of_date=stale_entry.get("as_of_date") or "",
                symbols_requested=stale_entry.get("symbols_requested") or 0,
                symbols_succeeded=stale_entry.get("symbols_succeeded") or 0,
                integrity={"status": "SOURCE_ERROR", "error_type": err_type, "preserved_last_valid_data": True},
                errors=errors,
            )
            print(
                f"[CRYPTO] LIVE FETCH FAILED ({err_type}). Preserved last valid data "
                f"(as_of_4h={stale_entry.get('latest_closed_candle_utc')}, lag_hours={stale_entry.get('data_lag_hours')}). "
                f"Marked manifest.json markets.crypto as {stale_entry.get('freshness_status')}.",
                flush=True,
            )
            if allow_stale_manifest:
                return {"status": stale_entry.get("freshness_status", "SOURCE_ERROR"), "manifest_entry": stale_entry}
            raise
    finally:
        conn.close()


def _detect_runner_environment() -> dict[str, Any]:
    """Record non-sensitive runtime environment metadata for P0 source diagnostics."""
    is_gha = os.environ.get("GITHUB_ACTIONS", "").lower() == "true"
    runner_name = os.environ.get("RUNNER_NAME", "")
    runner_os = os.environ.get("RUNNER_OS", "")
    is_github_hosted = is_gha and (
        runner_name.startswith("GitHub Actions") or runner_name.startswith("Hosted Agent")
    )
    return {
        "github_actions": is_gha,
        "github_hosted_runner": is_github_hosted,
        "runner_os": runner_os or os.uname().sysname,
        "binance_fapi_base_url_override": bool(os.environ.get("BINANCE_FAPI_BASE_URL", "").strip()),
    }


def _merge_crypto_stale_into_manifest(
    exc: Exception,
    api_diagnostics: dict[str, Any],
    errors: list[str],
) -> dict[str, Any]:
    """Preserve last valid Crypto data files and explicitly mark markets.crypto as SOURCE_ERROR in manifest.json."""
    from .crypto_fetchers import BinanceFapiError

    now_dt = datetime.now(timezone.utc)
    now_iso = to_utc_iso(now_dt)
    manifest_path = SITE_DATA_DIR / "manifest.json"
    existing: dict[str, Any] = {}
    if manifest_path.exists():
        try:
            existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        except Exception:
            existing = {}
    if not existing:
        existing = {
            "schema_version": "3.1",
            "generated_at_utc": now_dt.strftime("%Y-%m-%d %H:%M UTC"),
            "data_generated_at_utc": now_iso,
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
    preserved_tf_bars = prev_crypto.get("latest_closed_bar_utc")

    if latest_path.exists():
        try:
            prev_payload = json.loads(latest_path.read_text(encoding="utf-8"))
            preserved_as_of_4h = prev_payload.get("as_of_4h_utc") or preserved_as_of_4h
            preserved_as_of_date = prev_payload.get("as_of_date") or preserved_as_of_date
            preserved_last_ok = prev_payload.get("generated_at_utc") or preserved_last_ok
            if isinstance(prev_payload.get("latest_closed_bar_utc"), dict):
                preserved_tf_bars = prev_payload["latest_closed_bar_utc"]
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
    fresh_info = classify_market_freshness(
        "crypto",
        preserved_as_of_4h,
        primary_timeframe="4h",
        now_utc=now_dt,
        coverage_pct=(100.0 * (preserved_count or 0) / max(1, preserved_req or 1)),
        source_error=True,
    )
    consistency = _verify_market_file_consistency("crypto", expected_count=preserved_count)

    stale_entry: dict[str, Any] = {
        **prev_crypto,
        "as_of_date": preserved_as_of_date,
        "as_of_4h_utc": preserved_as_of_4h,
        "data_generated_at_utc": now_iso,
        "market_data_as_of_utc": preserved_as_of_4h,
        "latest_closed_candle_utc": preserved_as_of_4h,
        "latest_closed_bar_utc": preserved_tf_bars or {"4h": preserved_as_of_4h},
        "last_successful_update_utc": preserved_last_ok,
        "last_attempt_utc": now_iso,
        "updated_at_utc": preserved_last_ok or now_iso,
        "data_lag_hours": fresh_info["data_lag_hours"],
        "freshness_status": "SOURCE_ERROR",
        "freshness_detail": fresh_info,
        "status": "SOURCE_ERROR",
        "api_status": err_type,
        "stale_reason": str(exc)[:400] if isinstance(exc, BinanceFapiError) else err_type,
        "preserved_last_valid_data": bool(latest_path.exists()),
        "symbols_succeeded": preserved_count or 0,
        "symbols_requested": preserved_req or 0,
        "integrity_status": "FAIL",
        "consistency_checks": consistency,
        "runner_environment": _detect_runner_environment(),
        "api_diagnostics": api_diagnostics,
        "recent_errors": errors[:10],
    }

    existing["schema_version"] = "3.1"
    existing["generated_at_utc"] = now_dt.strftime("%Y-%m-%d %H:%M UTC")
    existing["data_generated_at_utc"] = now_iso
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
    now_iso = to_utc_iso(now_dt)
    manifest_path = SITE_DATA_DIR / "manifest.json"
    existing: dict[str, Any] = {}
    if manifest_path.exists():
        try:
            existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        except Exception:
            existing = {}
    if not existing:
        existing = {
            "schema_version": "3.1",
            "generated_at_utc": now_dt.strftime("%Y-%m-%d %H:%M UTC"),
            "data_generated_at_utc": now_iso,
            "autonomous_mode": "Python 3.12 + TWSE/TPEx + Nasdaq Trader + Binance FAPI + SQLite Cache + GitHub Actions (Zero LLM)",
            "universe_tier": "Full-Market V3 (TW + US + Binance USDT Perpetuals)",
            "markets": {},
        }
    prev_crypto = dict((existing.get("markets") or {}).get("crypto") or {})
    prev_4h_wm = prev_crypto.get("market_data_as_of_utc") or prev_crypto.get("as_of_4h_utc")
    existing["schema_version"] = "3.1"
    existing["generated_at_utc"] = now_dt.strftime("%Y-%m-%d %H:%M UTC")
    existing["data_generated_at_utc"] = now_iso
    existing.setdefault("markets", {})

    integ = latest_payload.get("integrity", {})
    tf_val = latest_payload.get("timeframe_validation") or integ.get("timeframe_validation") or {}
    by_tf = tf_val.get("by_timeframe") or {}
    tf_4h = by_tf.get("4h") or {}
    req = int(tf_val.get("official_universe_count") or latest_payload.get("universe_meta", {}).get("usdt_perpetual_trading") or len(latest_payload["stocks"]))
    valid_cnt = int(tf_val.get("valid_market_data_count") if tf_val.get("valid_market_data_count") is not None else len(latest_payload["stocks"]))
    hist_cnt = int(tf_val["history_sufficient_count"]) if tf_val.get("history_sufficient_count") is not None else None
    fresh_cnt = int(tf_val["latest_bar_fresh_count"]) if tf_val.get("latest_bar_fresh_count") is not None else None
    scanned_cnt = int(tf_val["structure_scanned_count"]) if tf_val.get("structure_scanned_count") is not None else (
        int(tf_4h["structure_scannable_symbols"]) if tf_4h.get("structure_scannable_symbols") is not None else None
    )
    as_of_4h = latest_payload["as_of_4h_utc"]
    cov_pct = round(100.0 * valid_cnt / max(1, req), 2) if req > 0 else None
    hist_cov_pct = float(tf_val["historical_coverage_pct"]) if tf_val.get("historical_coverage_pct") is not None else None
    fresh_cov_pct = float(tf_val["fresh_coverage_pct"]) if tf_val.get("fresh_coverage_pct") is not None else None
    scan_rate_pct = float(tf_val["structure_scan_rate_pct"]) if tf_val.get("structure_scan_rate_pct") is not None else None
    integrity_status = integ.get("status", "PASS")

    missing_required_metrics = any(x is None for x in (cov_pct, hist_cov_pct, fresh_cov_pct, scan_rate_pct, hist_cnt, fresh_cnt, scanned_cnt))
    if missing_required_metrics:
        integrity_status = "FAIL"

    fresh_info = classify_market_freshness(
        "crypto",
        as_of_4h,
        primary_timeframe="4h",
        now_utc=now_dt,
        coverage_pct=cov_pct if cov_pct is not None else -1.0,
        fresh_coverage_pct=fresh_cov_pct if fresh_cov_pct is not None else -1.0,
        min_coverage_pct=90.0,
        source_error=(integrity_status == "FAIL" or missing_required_metrics),
        prev_watermark_utc=prev_4h_wm,
    )
    freshness = fresh_info["freshness_status"]
    counts_obj = {
        "official_universe_count": req,
        "valid_market_data_count": valid_cnt,
        "history_sufficient_count": hist_cnt,
        "latest_bar_fresh_count": fresh_cnt,
        "structure_scanned_count": scanned_cnt,
        "stale_symbols": tf_4h.get("stale_symbols"),
    }

    existing["markets"]["crypto"] = {
        "as_of_date": latest_payload["as_of_date"],
        "as_of_4h_utc": as_of_4h,
        "data_generated_at_utc": latest_payload["generated_at_utc"],
        "market_data_as_of_utc": as_of_4h,
        "latest_closed_candle_utc": as_of_4h,
        "latest_closed_bar_utc": tf_val.get("latest_closed_bar_utc") or {"4h": as_of_4h},
        "last_successful_update_utc": latest_payload["generated_at_utc"],
        "last_attempt_utc": now_iso,
        "updated_at_utc": latest_payload["generated_at_utc"],
        "data_lag_hours": fresh_info["data_lag_hours"],
        "freshness_status": freshness,
        "freshness_detail": fresh_info,
        "status": "SUCCESS" if freshness in ("FRESH", "NO_NEW_CANDLE") else freshness,
        "api_status": "OK",
        "preserved_last_valid_data": False,
        "formula_version": latest_payload.get("formula_version", "crypto_rs_v3.0"),
        "counts": counts_obj,
        "coverage_pct": cov_pct,
        "historical_coverage_pct": hist_cov_pct,
        "fresh_coverage_pct": fresh_cov_pct,
        "structure_scan_rate_pct": scan_rate_pct,
        "symbols_succeeded": valid_cnt,
        "symbols_requested": req,
        "snapshot_id": latest_payload.get("snapshot_id"),
        "snapshot_evidence": latest_payload.get("snapshot_evidence"),
        "integrity_status": integrity_status,
        "integrity": integ,
        "timeframe_validation": tf_val,
        "runner_environment": _detect_runner_environment(),
        "api_diagnostics": api_diagnostics or {},
        "recent_errors": errors[:10],
    }
    _write_json(manifest_path, existing)
    consistency = _verify_market_file_consistency("crypto", expected_count=valid_cnt)
    if consistency["status"] == "FAIL":
        existing["markets"]["crypto"]["integrity_status"] = "FAIL"
        existing["markets"]["crypto"]["freshness_status"] = "SOURCE_ERROR"
        existing["markets"]["crypto"]["status"] = "SOURCE_ERROR"
    existing["markets"]["crypto"]["consistency_checks"] = consistency
    _write_json(manifest_path, existing)


def export_health_manifest(conn: sqlite3.Connection, tax: dict[str, Any] | None = None) -> None:
    """Write site/data/manifest.json with separated watermarks & 6-state freshness taxonomy (re-evaluates all markets)."""
    now_dt = datetime.now(timezone.utc)
    now_iso = to_utc_iso(now_dt)
    manifest_path = SITE_DATA_DIR / "manifest.json"
    existing_crypto = None
    existing_markets: dict[str, Any] = {}
    manifest_corrupt_recovered = False
    if manifest_path.exists():
        try:
            prev = json.loads(manifest_path.read_text(encoding="utf-8"))
            if not isinstance(prev, dict) or not isinstance(prev.get("markets"), dict):
                raise ValueError("manifest root missing markets dict")
            existing_markets = dict(prev.get("markets") or {})
            existing_crypto = existing_markets.get("crypto")
        except Exception:
            existing_markets = {}
            existing_crypto = None
            manifest_corrupt_recovered = True

    manifest: dict[str, Any] = {
        "schema_version": "3.1",
        "generated_at_utc": now_dt.strftime("%Y-%m-%d %H:%M UTC"),
        "data_generated_at_utc": now_iso,
        "autonomous_mode": "Python 3.12 + TWSE/TPEx + Nasdaq Trader + Binance FAPI + SQLite Cache + GitHub Actions (Zero LLM)",
        "universe_tier": "Full-Market V3 (TW TWSE+TPEx · US NYSE/NASDAQ/AMEX · Binance USDT Perpetuals)",
        "source_freshness": get_external_source_freshness(tax) if tax else {},
        "markets": dict(existing_markets),
    }
    if manifest_corrupt_recovered:
        manifest["manifest_corrupt_recovered"] = True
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
            tf_val = integ.get("timeframe_validation") or {}
            prev_m = existing_markets.get(m) or {}
            prev_1d_wm = prev_m.get("market_data_as_of_utc")

            # Use true exchange session close UTC (fixes legacy T00:00:00Z bug)
            latest_1d_utc = (
                (tf_val.get("latest_closed_bar_utc") or {}).get("1d")
                or daily_close_utc_iso(m, row["as_of_date"])
            )
            latest_1h_utc = (tf_val.get("latest_closed_bar_utc") or {}).get("1h")
            live_ok = row["status"] == "SUCCESS"
            tf_by = tf_val.get("by_timeframe") or {}
            tf_1d = tf_by.get("1d") or {}
            tf_1h = tf_by.get("1h") or {}

            # Strict NO-FALLBACK extraction for TW/US metrics
            off_cnt = int(tf_val["official_universe_count"]) if isinstance(tf_val.get("official_universe_count"), int) else int(row["symbols_requested"] or 0)
            val_cnt = int(tf_val["valid_market_data_count"]) if isinstance(tf_val.get("valid_market_data_count"), int) else int(row["symbols_succeeded"] or 0)
            hist_cnt = tf_val.get("history_sufficient_count") if isinstance(tf_val.get("history_sufficient_count"), int) else tf_1d.get("history_sufficient_symbols")
            fresh_cnt = tf_val.get("latest_bar_fresh_count") if isinstance(tf_val.get("latest_bar_fresh_count"), int) else tf_1d.get("fresh_symbols")
            scanned_cnt = tf_val.get("structure_scanned_count") if isinstance(tf_val.get("structure_scanned_count"), int) else tf_1h.get("structure_scannable_symbols")

            cov_pct = round(100.0 * val_cnt / off_cnt, 2) if off_cnt > 0 else None
            hist_cov_pct = float(tf_val["historical_coverage_pct"]) if tf_val.get("historical_coverage_pct") is not None else (
                float(tf_1d["historical_coverage_pct"]) if tf_1d.get("historical_coverage_pct") is not None else None
            )
            fresh_cov_pct = float(tf_val["fresh_coverage_pct"]) if tf_val.get("fresh_coverage_pct") is not None else (
                float(tf_1d["fresh_coverage_pct"]) if tf_1d.get("fresh_coverage_pct") is not None else None
            )
            scan_rate_pct = float(tf_val["structure_scan_rate_pct"]) if tf_val.get("structure_scan_rate_pct") is not None else (
                float(tf_1h["structure_scan_rate_pct"]) if tf_1h.get("structure_scan_rate_pct") is not None else None
            )

            # Load snapshot_id / snapshot_evidence from latest_{m}.json if present
            snap_id = None
            snap_ev = None
            if m in ("tw", "us"):
                lp = SITE_DATA_DIR / f"latest_{m}.json"
                if lp.exists():
                    try:
                        lp_obj = json.loads(lp.read_text(encoding="utf-8"))
                        snap_id = lp_obj.get("snapshot_id")
                        snap_ev = lp_obj.get("snapshot_evidence")
                    except Exception:
                        pass

            eff_integrity_status = row["integrity_status"]
            if m in ("tw", "us"):
                missing_metrics = any(x is None for x in (cov_pct, hist_cov_pct, fresh_cov_pct, scan_rate_pct, hist_cnt, fresh_cnt, scanned_cnt)) or off_cnt <= 0
                if missing_metrics:
                    eff_integrity_status = "FAIL"
                fresh_info = classify_market_freshness(
                    m,
                    latest_1d_utc,
                    primary_timeframe="1d",
                    now_utc=now_dt,
                    coverage_pct=cov_pct if cov_pct is not None else -1.0,
                    fresh_coverage_pct=fresh_cov_pct if fresh_cov_pct is not None else -1.0,
                    min_coverage_pct=85.0,
                    source_error=(not live_ok or eff_integrity_status == "FAIL" or missing_metrics),
                    prev_watermark_utc=prev_1d_wm if prev_m.get("data_generated_at_utc") != row["finished_at"] else None,
                )
                freshness = fresh_info["freshness_status"]
                lag_hours = fresh_info["data_lag_hours"]
            else:
                lag_hours = _compute_data_lag_hours(latest_1d_utc, now_dt=now_dt)
                freshness = _classify_freshness(m, lag_hours, eff_integrity_status or "PASS", live_ok=live_ok, now_dt=now_dt)
                fresh_info = {"freshness_status": freshness, "data_lag_hours": lag_hours}

            counts_obj = {
                "official_universe_count": off_cnt,
                "valid_market_data_count": val_cnt,
                "history_sufficient_count": hist_cnt,
                "latest_bar_fresh_count": fresh_cnt,
                "structure_scanned_count": scanned_cnt,
                "stale_symbols": tf_1d.get("stale_symbols"),
            }
            entry: dict[str, Any] = {
                "as_of_date": row["as_of_date"],
                "data_generated_at_utc": row["finished_at"],
                "market_data_as_of_utc": latest_1d_utc,
                "latest_closed_candle_utc": latest_1d_utc,
                "latest_closed_bar_utc": (
                    {"1d": latest_1d_utc, "1h": latest_1h_utc} if m in ("tw", "us") else {"1d": latest_1d_utc}
                ),
                "last_successful_update_utc": row["finished_at"] if live_ok else prev_m.get("last_successful_update_utc"),
                "last_attempt_utc": row["finished_at"],
                "updated_at_utc": row["finished_at"],
                "data_lag_hours": lag_hours,
                "freshness_status": freshness,
                "freshness_detail": fresh_info,
                "status": row["status"],
                "api_status": "OK" if live_ok else row["status"],
                "counts": counts_obj,
                "coverage_pct": cov_pct,
                "historical_coverage_pct": hist_cov_pct,
                "fresh_coverage_pct": fresh_cov_pct,
                "structure_scan_rate_pct": scan_rate_pct,
                "coverage_3d": integ.get("coverage_3d", {}),
                "data_health": integ.get("data_health", {}),
                "symbols_succeeded": val_cnt,
                "symbols_requested": off_cnt,
                "snapshot_id": snap_id,
                "snapshot_evidence": snap_ev,
                "integrity_status": eff_integrity_status,
                "integrity": integ,
                "timeframe_validation": tf_val,
                "recent_errors": json.loads(row["errors_json"] or "[]")[:10],
            }
            if row["status"] == "FAILED_INTEGRITY_GATE" and m in existing_markets:
                entry = {
                    **existing_markets[m],
                    "data_generated_at_utc": now_iso,
                    "last_attempt_utc": row["finished_at"],
                    "status": row["status"],
                    "api_status": row["status"],
                    "integrity_status": "FAIL",
                    "freshness_status": "SOURCE_ERROR",
                    "preserved_last_valid_data": (SITE_DATA_DIR / f"latest_{m}.json").exists(),
                    "attempt_integrity": integ,
                    "recent_errors": entry["recent_errors"],
                }
            elif integ.get("universe_breakdown"):
                entry["universe_breakdown"] = integ["universe_breakdown"]
            manifest["markets"][m] = entry
        elif m in ("tw", "us") and isinstance(existing_markets.get(m), dict):
            # Re-evaluate preserved market strictly through the unified fail-closed validator (ZERO fallbacks!)
            prev_ent = dict(existing_markets[m])
            p_as_of = (
                prev_ent.get("market_data_as_of_utc")
                or daily_close_utc_iso(m, prev_ent.get("as_of_date"))
                or prev_ent.get("latest_closed_candle_utc")
            )
            reval = validate_manifest_entry_fail_closed(prev_ent, m, now_utc=now_dt, root_manifest=manifest)
            # If preserved entry is only stale (e.g., legacy minimal test entry with old timestamp), still downgrade to STALE
            if not reval["manifest_valid"] and reval["freshness_status"] == "SOURCE_ERROR" and p_as_of:
                p_dt = parse_utc_iso(p_as_of)
                exp_dt = expected_latest_closed_bar_utc(m, "1d", now_utc=now_dt)
                if p_dt is not None and p_dt < exp_dt:
                    reval["freshness_status"] = "STALE"
            prev_ent["market_data_as_of_utc"] = p_as_of
            prev_ent["latest_closed_candle_utc"] = p_as_of
            if reval.get("data_lag_hours") is not None:
                prev_ent["data_lag_hours"] = reval["data_lag_hours"]
            prev_ent["freshness_detail"] = reval
            prev_ent["freshness_status"] = reval["freshness_status"]
            if not reval["manifest_valid"] and not prev_ent.get("stale_reason"):
                prev_ent["stale_reason"] = reval.get("reason")
            manifest["markets"][m] = prev_ent

    if existing_crypto:
        # Re-evaluate crypto strictly through unified fail-closed validator (NO `or 100.0` fallback!)
        cr = dict(existing_crypto)
        cr_as_of = cr.get("market_data_as_of_utc") or cr.get("latest_closed_candle_utc") or cr.get("as_of_4h_utc")
        cr_reval = validate_manifest_entry_fail_closed(cr, "crypto", now_utc=now_dt, root_manifest=manifest)
        if not cr_reval["manifest_valid"] and cr_reval["freshness_status"] == "SOURCE_ERROR" and cr_as_of:
            c_dt = parse_utc_iso(cr_as_of)
            c_exp = expected_latest_closed_bar_utc("crypto", "4h", now_utc=now_dt)
            if c_dt is not None and c_dt < c_exp and cr.get("api_status") in (None, "OK") and cr.get("integrity_status") != "FAIL":
                cr_reval["freshness_status"] = "STALE"
        cr["market_data_as_of_utc"] = cr_as_of
        cr["latest_closed_candle_utc"] = cr_as_of
        if cr_reval.get("data_lag_hours") is not None:
            cr["data_lag_hours"] = cr_reval["data_lag_hours"]
        cr["freshness_detail"] = cr_reval
        if not cr_reval["manifest_valid"]:
            cr["freshness_status"] = cr_reval["freshness_status"]
            if cr.get("status") == "SUCCESS":
                cr["status"] = cr_reval["freshness_status"]
            if not cr.get("stale_reason"):
                cr["stale_reason"] = cr_reval["reason"]
        manifest["markets"]["crypto"] = cr
    _write_json(manifest_path, manifest)

    # Post-write consistency check for freshly updated TW/US markets (must inspect written manifest + disk shards)
    updated_consistency = False
    for m in ("tw", "us"):
        ent = manifest["markets"].get(m)
        if isinstance(ent, dict) and (SITE_DATA_DIR / f"latest_{m}.json").exists():
            row_chk = conn.execute("SELECT status, symbols_succeeded FROM pipeline_runs WHERE market = ? ORDER BY id DESC LIMIT 1", (m,)).fetchone()
            if row_chk:
                consistency = _verify_market_file_consistency(m, expected_count=ent.get("symbols_succeeded"))
                ent["consistency_checks"] = consistency
                if consistency["status"] == "FAIL" and row_chk["status"] == "SUCCESS":
                    ent["freshness_status"] = "SOURCE_ERROR"
                    ent["integrity_status"] = "FAIL"
                updated_consistency = True
    if updated_consistency:
        _write_json(manifest_path, manifest)


def run_equity_intraday_1h_refresh(
    conn: sqlite3.Connection,
    market: str,
    max_1h_seconds: int = DEFAULT_MAX_1H_SECONDS,
) -> dict[str, Any]:
    """Fast intraday 1H closed-bar refresh for TW/US during regular session without rebuilding daily RS.

    Recomputes full per-symbol timeframe_validation (1D + 1H counts, ratios, anomalies, structure scan rate),
    recomputes cryptographic snapshot_evidence, and stages all file updates with automatic rollback on gate failure.
    """
    import shutil
    import tempfile

    m = market.lower()
    assert m in ("tw", "us")
    latest_path = SITE_DATA_DIR / f"latest_{m}.json"
    if not latest_path.exists():
        return {"status": "SKIPPED", "reason": f"missing {latest_path.name}"}

    latest_payload = json.loads(latest_path.read_text(encoding="utf-8"))
    stocks = latest_payload.get("stocks") or []
    all_y_syms = [s["yahoo_symbol"] for s in stocks if s.get("yahoo_symbol")]
    cached_1h = load_1h_cache_meta(conn, all_y_syms)

    # Prioritize symbols that have 1H history (or high turnover) so full-market 1H stays fresh
    ordered_syms = sorted(
        all_y_syms,
        key=lambda ys: (
            0 if ys in cached_1h else 1,
            -next((float(s.get("t20_avg") or 0) for s in stocks if s.get("yahoo_symbol") == ys), 0.0),
        ),
    )
    tier_by_sym = {ys: "INTRADAY_1H" for ys in ordered_syms}
    print(f"[{m.upper()}-1H] Intraday closed-1H refresh for up to {len(ordered_syms)} symbols (budget={max_1h_seconds}s)...", flush=True)
    merged_1h = _sync_1h_dynamic(conn, ordered_syms, tier_by_sym, cached_1h, max_seconds=max_1h_seconds, market=m)

    now_dt = datetime.now(timezone.utc)
    now_iso = to_utc_iso(now_dt)
    chart_dir = SITE_DATA_DIR / "charts" / m
    shard_by_idx: dict[int, dict[str, Any]] = {}
    for i in range(NUM_CHART_SHARDS):
        sp = chart_dir / f"s{i}.json"
        if sp.exists():
            shard_by_idx[i] = json.loads(sp.read_text(encoding="utf-8"))
    top_path = chart_dir / "top.json"
    top_bundle = json.loads(top_path.read_text(encoding="utf-8")) if top_path.exists() else {}

    updated_cnt = 0
    stocks_for_validation: list[dict[str, Any]] = []
    for st in stocks:
        ys = st.get("yahoo_symbol")
        code = st.get("code")
        sh_i = st.get("sh", shard_for_code(code))
        existing_ch = (shard_by_idx.get(sh_i) or {}).get(code) or {}
        b1d = existing_ch.get("d1") or []
        entry = merged_1h.get(ys)
        if entry:
            b1h = entry["bars"]
        else:
            clean, ev = reconcile_equity_hourly(m, existing_ch.get("h1") or [], now_dt)
            tail=ev["contiguous_tail"]
            b1h=clean[-tail:] if tail else []
        # Always remove invalid legacy content from a staged shard, even when
        # fewer than five valid bars survive. No production publication here.
        if sh_i in shard_by_idx and code in shard_by_idx[sh_i]:
            shard_by_idx[sh_i][code]["h1"] = b1h
        if code in top_bundle:
            top_bundle[code]["h1"] = b1h
        st["has_1h"] = len(b1h) >= 5
        if len(b1h) >= 5:
            updated_cnt += 1
            st["has_1h"] = True
            st["h1_updated_at"] = (entry["updated_at"][:16] + "Z") if (entry and entry.get("updated_at")) else st.get("h1_updated_at", "")
            if sh_i in shard_by_idx and code in shard_by_idx[sh_i]:
                shard_by_idx[sh_i][code]["h1"] = b1h
            if code in top_bundle:
                top_bundle[code]["h1"] = b1h
        stocks_for_validation.append({**st, "bars_1d": b1d, "bars_1h": b1h})

    # Recompute FULL per-symbol 1D & 1H timeframe_validation (counts, ratios, anomalies, scan rate)
    prev_tf_val = latest_payload.get("timeframe_validation") or {}
    official_univ_cnt = int(prev_tf_val.get("official_universe_count") or latest_payload.get("official_eligible_count") or len(stocks))
    as_of_date = latest_payload.get("as_of_date")
    tf_validation = _build_equity_timeframe_validation(
        market=m,
        stocks=stocks_for_validation,
        official_universe_count=official_univ_cnt,
        as_of_date=as_of_date,
        now_dt=now_dt,
    )
    latest_h1_utc = tf_validation["latest_closed_bar_utc"]["1h"]
    h1_future = int(tf_validation["by_timeframe"]["1h"].get("future_anomaly_symbols", 0))
    d1_future = int(tf_validation["by_timeframe"]["1d"].get("future_anomaly_symbols", 0))
    if h1_future > 0 or d1_future > 0:
        return {
            "status": "FAILED_GATE",
            "market": m,
            "preserved_last_valid_data": True,
            "reason": f"intraday_1h_future_anomaly:d1={d1_future},h1={h1_future}",
        }

    # Staged backup/rollback of shards + top + latest + manifest
    manifest_path = SITE_DATA_DIR / "manifest.json"
    stage_paths = [latest_path, manifest_path, top_path] + [chart_dir / f"s{i}.json" for i in range(NUM_CHART_SHARDS)]
    with tempfile.TemporaryDirectory(prefix=f"{m}-1h-stage-") as tmp:
        backup = Path(tmp)
        original = {p for p in stage_paths if p.exists()}
        for idx, p in enumerate(stage_paths):
            if p in original:
                shutil.copy2(p, backup / str(idx))
        try:
            shard_bytes_by_idx: dict[int, bytes] = {}
            for i in range(NUM_CHART_SHARDS):
                sh_obj = shard_by_idx.get(i, {})
                sp = chart_dir / f"s{i}.json"
                _write_json(sp, sh_obj)
                shard_bytes_by_idx[i] = sp.read_bytes()
            if top_bundle:
                _write_json(top_path, top_bundle)
            top_bytes = top_path.read_bytes() if top_path.exists() else b""

            snap_ev = compute_snapshot_evidence(
                m,
                str(as_of_date or ""),
                stocks,
                shard_by_idx,
                shard_bytes_by_idx,
                top_bytes,
                expected_shards=NUM_CHART_SHARDS,
            )
            latest_payload["timeframe_validation"] = tf_validation
            latest_payload["latest_closed_bar_utc"] = tf_validation["latest_closed_bar_utc"]
            latest_payload["snapshot_id"] = snap_ev["snapshot_id"]
            latest_payload["snapshot_evidence"] = snap_ev
            _write_json(latest_path, latest_payload)

            if manifest_path.exists():
                mf = json.loads(manifest_path.read_text(encoding="utf-8"))
                m_ent = (mf.get("markets") or {}).get(m)
                if isinstance(m_ent, dict):
                    m_ent["latest_closed_bar_utc"] = tf_validation["latest_closed_bar_utc"]
                    m_ent["timeframe_validation"] = tf_validation
                    m_ent["counts"] = {
                        "official_universe_count": tf_validation["official_universe_count"],
                        "valid_market_data_count": tf_validation["valid_market_data_count"],
                        "history_sufficient_count": tf_validation["history_sufficient_count"],
                        "latest_bar_fresh_count": tf_validation["latest_bar_fresh_count"],
                        "structure_scanned_count": tf_validation["structure_scanned_count"],
                        "stale_symbols": tf_validation["stale_symbols"],
                    }
                    m_ent["coverage_pct"] = tf_validation["coverage_pct"]
                    m_ent["historical_coverage_pct"] = tf_validation["historical_coverage_pct"]
                    m_ent["fresh_coverage_pct"] = tf_validation["fresh_coverage_pct"]
                    m_ent["structure_scan_rate_pct"] = tf_validation["structure_scan_rate_pct"]
                    m_ent["snapshot_id"] = snap_ev["snapshot_id"]
                    m_ent["snapshot_evidence"] = snap_ev
                    m_ent["data_generated_at_utc"] = now_iso
                    m_ent["last_1h_refresh_utc"] = now_iso
                    mf["generated_at_utc"] = now_dt.strftime("%Y-%m-%d %H:%M UTC")
                    mf["data_generated_at_utc"] = now_iso
                    _write_json(manifest_path, mf)

            # Validate staged update through unified validator + snapshot verifier
            mf_chk = validate_manifest_fail_closed(manifest_path, m, now_utc=now_dt)
            if not mf_chk.get("manifest_valid"):
                raise RuntimeError(f"intraday_1h_manifest_gate_failed:{mf_chk.get('reason')}")
            snap_chk = verify_market_snapshot_consistency(SITE_DATA_DIR, m, now_utc=now_dt)
            if snap_chk.get("status") != "PASS":
                raise RuntimeError(f"intraday_1h_snapshot_gate_failed:{','.join(snap_chk.get('issues', [])[:5])}")
        except Exception as exc:
            for idx, p in enumerate(stage_paths):
                if p in original:
                    shutil.copy2(backup / str(idx), p)
                elif p.exists():
                    p.unlink()
            return {
                "status": "FAILED_GATE",
                "market": m,
                "preserved_last_valid_data": True,
                "reason": str(exc),
            }

    print(f"[{m.upper()}-1H] Refreshed {updated_cnt} symbols; latest_1h_closed_utc={latest_h1_utc}", flush=True)
    return {
        "status": "SUCCESS",
        "market": m,
        "updated_1h_symbols": updated_cnt,
        "latest_1h_closed_utc": latest_h1_utc,
        "timeframe_validation": tf_validation,
    }


def main() -> int:
    if "--daily-radar-candidate" in sys.argv[1:]:
        from .daily_radar import main as daily_candidate_main
        return daily_candidate_main([a for a in sys.argv[1:] if a != "--daily-radar-candidate"])
    parser = argparse.ArgumentParser(description="Market Radar V3 Full-Market Autonomous ETL Pipeline")
    parser.add_argument("--market", choices=["tw", "us", "global", "crypto", "all"], default="all")
    parser.add_argument("--official-daily-candidate", action="store_true", help="Isolated TW official 1D intake only; no Yahoo, no production publish")
    parser.add_argument("--candidate-root", type=Path)
    parser.add_argument("--candidate-date")
    parser.add_argument("--candidate-replay", type=Path)
    parser.add_argument("--force-full", action="store_true", help="Force full history re-fetch")
    parser.add_argument("--backfill-days", type=int, default=60, help="Replay/matrix lookback trading days")
    parser.add_argument("--max-1h-seconds", type=int, default=DEFAULT_MAX_1H_SECONDS, help="Per-market 1H time budget in seconds")
    parser.add_argument("--respect-schedule", action="store_true", help="Respect market close & DST guard")
    parser.add_argument("--intraday-1h", action="store_true", help="Fast intraday 1H closed-bar refresh for TW/US")
    parser.add_argument("--run-p1", action="store_true", help="Trigger zero-LLM P1 structure scanner after successful market refresh")
    parser.add_argument("--refresh-external-taxonomy", action="store_true", help="Force refresh TPEx chains & US ETF holdings")
    parser.add_argument(
        "--allow-stale-manifest",
        action="store_true",
        help="On Crypto live fetch failure, preserve valid data and write SOURCE_ERROR manifest without crashing immediately",
    )
    parser.add_argument(
        "--allow-fresh-db-init",
        action="store_true",
        help="Explicitly authorize creating a fresh empty SQLite DB when prior published data exists",
    )
    args = parser.parse_args()
    if args.official_daily_candidate:
        if args.market != "tw" or not args.candidate_root or not args.candidate_date:
            parser.error("official candidate requires --market tw --candidate-root and --candidate-date")
        from .official_nightly import main as candidate_main
        cmd = ["--date", args.candidate_date, "--root", str(args.candidate_root)]
        if args.candidate_replay:
            cmd += ["--replay", str(args.candidate_replay)]
        return candidate_main(cmd)
    allow_fresh = True if args.allow_fresh_db_init else None
    if args.allow_fresh_db_init:
        os.environ["MARKET_RADAR_ALLOW_FRESH_DB_INIT"] = "1"

    def _maybe_run_p1(market_name: str) -> None:
        if not args.run_p1:
            return
        from .structure_scanner import run_structure_scan
        res = run_structure_scan(market_name)
        print(
            f"[P1:{market_name.upper()}] status={res.get('scan_status')} "
            f"scanned={res.get('counts', {}).get('structure_scanned_count')} "
            f"new_events={res.get('counts', {}).get('triggered_events_count')}",
            flush=True,
        )

    if args.market == "crypto":
        res = run_crypto_pipeline(force_full=args.force_full, allow_stale_manifest=args.allow_stale_manifest)
        if isinstance(res, dict) and res.get("status") not in ("STALE", "SOURCE_ERROR"):
            _maybe_run_p1("crypto")
        return 0

    markets = ["tw", "us", "global"] if args.market == "all" else [args.market]
    if args.intraday_1h:
        conn = get_conn(allow_fresh_init=allow_fresh, site_data_dir=SITE_DATA_DIR)
        try:
            wm_chk = verify_sqlite_watermark_monotonic(
                conn,
                SITE_DATA_DIR,
                markets=("tw", "us"),
                allow_fresh_bootstrap=bool(allow_fresh),
            )
            if not wm_chk["ok"]:
                print(f"[SQLITE] Watermark regression detected: {wm_chk['regressions']}", file=sys.stderr, flush=True)
                return 1
            for m in markets:
                if m not in ("tw", "us"):
                    continue
                if args.respect_schedule:
                    ok, reason = _should_run_market_now(m, intraday_1h=True)
                    if not ok:
                        print(f"[{m.upper()}-1H] Skipped by schedule guard: {reason}")
                        continue
                r = run_equity_intraday_1h_refresh(conn, m, max_1h_seconds=args.max_1h_seconds)
                if r.get("status") == "SUCCESS":
                    _maybe_run_p1(m)
        finally:
            conn.close()
        return 0

    tax = load_taxonomy_files(refresh_external=args.refresh_external_taxonomy)
    conn = get_conn(allow_fresh_init=allow_fresh, site_data_dir=SITE_DATA_DIR)
    try:
        wm_chk = verify_sqlite_watermark_monotonic(
            conn,
            SITE_DATA_DIR,
            markets=("tw", "us"),
            allow_fresh_bootstrap=bool(allow_fresh),
        )
        if not wm_chk["ok"]:
            print(f"[SQLITE] Watermark regression detected: {wm_chk['regressions']}", file=sys.stderr, flush=True)
            return 1
        ran_ok: list[str] = []
        for m in markets:
            if args.respect_schedule:
                ok, reason = _should_run_market_now(m)
                if not ok:
                    print(f"[{m.upper()}] Skipped by schedule guard: {reason}")
                    continue
                print(f"[{m.upper()}] Schedule guard passed: {reason}")
            if m == "tw":
                out = run_tw_pipeline(conn, tax, force_full=args.force_full, history_days=args.backfill_days, max_1h_seconds=args.max_1h_seconds)
                if out.get("integrity", {}).get("status") != "FAIL":
                    ran_ok.append("tw")
            elif m == "us":
                out = run_us_pipeline(conn, tax, force_full=args.force_full, history_days=args.backfill_days, max_1h_seconds=args.max_1h_seconds)
                if out.get("integrity", {}).get("status") != "FAIL":
                    ran_ok.append("us")
            elif m == "global":
                run_global_pipeline(conn, force_full=args.force_full)
        export_health_manifest(conn, tax=tax)
        for m in ran_ok:
            _maybe_run_p1(m)
    finally:
        conn.close()
    # Market Radar default all = TW/US/global. Explicit legacy --market crypto remains
    # callable by separate authorised shared consumers; this website never requires it.
    return 0


if __name__ == "__main__":
    sys.exit(main())
