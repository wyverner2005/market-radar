"""Market Radar V1.0 — Resilient Market Data Fetchers.

Features:
- Exponential backoff auto-retry on transient HTTP/network failures
- Incremental range selection (uses 5d/1mo when SQLite cache exists; auto-falls
  back to 1y/2y when empty or when split/dividend adj_close jump is detected)
- Official TWSE & TPEx OpenAPI fetchers (all ~1,800+ TW stocks daily + T86 flows)
- Official U.S. Treasury Yield Curve CSV fetcher (exact 2Y & 10Y yields)
- Official TPEx Index OpenAPI fetcher (台灣櫃買指數)
- Yahoo Finance v8 Chart fetcher (1D adjusted OHLCV + 1H OHLCV for chart wall)
"""

from __future__ import annotations

import csv
import hashlib
import http.client
import io
import json
import math
import re
import ssl
import time
import threading
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

from .config import TW_INDUSTRY_CODE_MAP

UA_POOL = [
    "Mozilla/5.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
]

YAHOO_HOSTS = ["query2.finance.yahoo.com", "query1.finance.yahoo.com"]
# Process-wide circuit: stop upon provider rate-limit/access denial. No other
# host, retry pass, or subsequent daily/hourly batch in the same run.
_YAHOO_ACCESS_STOP = threading.Event()
_YAHOO_DENIED_CODES = (403, 429, 451)


def http_get_bytes(url: str, timeout: int = 12, retries: int = 4, extra_headers: dict[str, str] | None = None) -> bytes:
    """GET bytes with exponential backoff retry (handles HTTP 429 gracefully)."""
    last_err: Exception | None = None
    for attempt in range(retries):
        hdrs = {
            "User-Agent": UA_POOL[attempt % len(UA_POOL)],
            "Accept": "application/json,text/csv,*/*",
        }
        if extra_headers:
            hdrs.update(extra_headers)
        try:
            req = urllib.request.Request(url, headers=hdrs)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError) as exc:
            last_err = exc
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 404:
                raise
            is_429 = isinstance(exc, urllib.error.HTTPError) and exc.code == 429
            delay = (1.6 * (2 ** attempt)) if is_429 else (0.6 * (2 ** attempt))
            time.sleep(delay)
    assert last_err is not None
    raise last_err


def _roc_to_iso(roc_str: str) -> str:
    """Convert ROC date string like '1151222' or '115/12/22' to '2026-12-22'. Returns '' if invalid."""
    digits = "".join(ch for ch in str(roc_str or "") if ch.isdigit())
    if len(digits) == 8 and digits.startswith("20"):
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    if len(digits) == 7:
        y = int(digits[:3]) + 1911
        return f"{y:04d}-{digits[3:5]}-{digits[5:7]}"
    return ""


def _to_float(val: Any) -> float | None:
    if val is None:
        return None
    s = str(val).replace(",", "").replace("+", "").strip()
    if s in ("", "--", "---", "N/A", "X", "除息", "除權"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _parse_yahoo_chart_payload(raw: bytes, interval: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    data = json.loads(raw.decode("utf-8"))
    result_list = data.get("chart", {}).get("result") or []
    if not result_list:
        return [], {}
    res = result_list[0]
    meta = res.get("meta", {})
    timestamps = res.get("timestamp") or []
    quote = (res.get("indicators", {}).get("quote") or [{}])[0]
    adj_list = (res.get("indicators", {}).get("adjclose") or [{}])[0].get("adjclose") or []
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    vols = quote.get("volume") or []

    bars: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    for i, ts in enumerate(timestamps):
        c = closes[i] if i < len(closes) else None
        if c is None or not math.isfinite(float(c)) or c <= 0:
            continue
        o = opens[i] if i < len(opens) and opens[i] is not None and math.isfinite(float(opens[i])) else c
        h = highs[i] if i < len(highs) and highs[i] is not None and math.isfinite(float(highs[i])) else max(o, c)
        l = lows[i] if i < len(lows) and lows[i] is not None and math.isfinite(float(lows[i])) else min(o, c)
        v = vols[i] if i < len(vols) and vols[i] is not None and math.isfinite(float(vols[i])) else 0.0
        ac = adj_list[i] if i < len(adj_list) and adj_list[i] is not None and math.isfinite(float(adj_list[i])) and float(adj_list[i]) > 0 else c
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        if interval == "1d":
            key = dt.strftime("%Y-%m-%d")
            if key in seen_keys:
                bars = [b for b in bars if b["trade_date"] != key]
            seen_keys.add(key)
            bars.append(
                {
                    "trade_date": key,
                    "open": round(float(o), 4),
                    "high": round(float(h), 4),
                    "low": round(float(l), 4),
                    "close": round(float(c), 4),
                    "adj_close": round(float(ac), 4),
                    "volume": float(max(0.0, v)),
                    "turnover": round(float(c) * float(max(0.0, v)), 2),
                }
            )
        else:
            bars.append(
                {
                    "t": int(ts),
                    "o": round(float(o), 3),
                    "h": round(float(h), 3),
                    "l": round(float(l), 3),
                    "c": round(float(c), 3),
                    "v": round(float(max(0.0, v)), 1),
                }
            )
    return bars, meta


def fetch_yahoo_chart(
    symbol: str,
    interval: str = "1d",
    range_str: str = "2y",
    retries: int = 4,
    host_idx: int = 0,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch OHLCV bars from Yahoo Finance v8 Chart endpoint with dual-host failover."""
    if _YAHOO_ACCESS_STOP.is_set():
        raise RuntimeError("YAHOO_ACCESS_STOPPED")
    enc = urllib.parse.quote(symbol, safe="")
    raw: bytes | None = None
    last_err: Exception | None = None
    for attempt in range(retries):
        if _YAHOO_ACCESS_STOP.is_set():
            raise RuntimeError("YAHOO_ACCESS_STOPPED")
        host = YAHOO_HOSTS[(host_idx + attempt) % len(YAHOO_HOSTS)]
        url = (
            f"https://{host}/v8/finance/chart/{enc}"
            f"?interval={interval}&range={range_str}&events=div,split"
        )
        try:
            raw = http_get_bytes(
                url,
                timeout=12,
                retries=1,
                extra_headers={"Referer": "https://finance.yahoo.com/"},
            )
            break
        except Exception as exc:
            last_err = exc
            if isinstance(exc, urllib.error.HTTPError) and exc.code in _YAHOO_DENIED_CODES:
                _YAHOO_ACCESS_STOP.set()
                raise
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 404:
                raise
            time.sleep(0.5)
    if raw is None:
        assert last_err is not None
        raise last_err
    return _parse_yahoo_chart_payload(raw, interval)


def fetch_yahoo_batch(
    symbols: list[str],
    interval: str = "1d",
    range_map: dict[str, str] | None = None,
    default_range: str = "2y",
    max_workers: int = 4,
    pace_sec: float = 0.055,
    max_seconds: float | None = None,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]:
    """Persistent HTTP/1.1 Keep-Alive dual-host Yahoo Finance batch fetcher.

    Features:
    - One persistent TCP+TLS socket per worker thread (zero repeated DNS lookups)
    - Global thread-safe pacing (~18 req/s) staying below Yahoo's burst 429 ceiling
    - Stop all new requests on HTTP 403/429/451 for the remainder of this process
    - Optional max_seconds budget (stops fetching lower-priority tail cleanly)
    - Live progress reporting every 200 symbols
    """
    if not symbols:
        return {}, {}
    if _YAHOO_ACCESS_STOP.is_set():
        return {}, {s: "YAHOO_ACCESS_STOPPED" for s in symbols}

    results: dict[str, list[dict[str, Any]]] = {}
    errors: dict[str, str] = {}
    rmap = range_map or {}
    n_workers = max(1, min(max_workers, len(symbols), 4))
    total = len(symbols)
    t_start = time.monotonic()
    deadline = (t_start + max_seconds) if (max_seconds and max_seconds > 0) else None

    pace_lock = threading.Lock()
    state = {"next_slot": 0.0, "cooldown_until": 0.0, "done": 0, "ok": 0, "err": 0, "t0": t_start, "timed_out": False}

    def _acquire_slot(min_gap: float) -> bool:
        while True:
            if _YAHOO_ACCESS_STOP.is_set():
                return False
            if deadline is not None and time.monotonic() >= deadline:
                with pace_lock:
                    state["timed_out"] = True
                return False
            with pace_lock:
                now = time.monotonic()
                wait_until = max(state["next_slot"], state["cooldown_until"])
                if now >= wait_until:
                    state["next_slot"] = now + min_gap
                    return True
                sleep_for = wait_until - now
            time.sleep(min(sleep_for, 1.0))

    def _mark_done(is_ok: bool) -> None:
        with pace_lock:
            state["done"] += 1
            if is_ok:
                state["ok"] += 1
            else:
                state["err"] += 1
            d = state["done"]
            if total >= 150 and (d % 200 == 0 or d == total):
                dt = max(0.1, time.monotonic() - state["t0"])
                print(
                    f"    ... {d}/{total} ({state['ok']} ok, {state['err']} err, {d/dt:.1f} sym/s)",
                    flush=True,
                )

    def _run_worker(worker_id: int, chunk: list[str], gap: float, track_progress: bool = True) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]:
        loc_res: dict[str, list[dict[str, Any]]] = {}
        loc_err: dict[str, str] = {}
        host_idx = worker_id % len(YAHOO_HOSTS)
        ua = UA_POOL[worker_id % len(UA_POOL)]
        ssl_ctx = ssl.create_default_context()
        conn: http.client.HTTPSConnection | None = None

        def _connect(h_idx: int) -> http.client.HTTPSConnection:
            return http.client.HTTPSConnection(YAHOO_HOSTS[h_idx % len(YAHOO_HOSTS)], timeout=12, context=ssl_ctx)

        conn = _connect(host_idx)
        try:
            for sym in chunk:
                if deadline is not None and time.monotonic() >= deadline:
                    with pace_lock:
                        state["timed_out"] = True
                    break
                rng = rmap.get(sym, default_range)
                enc = urllib.parse.quote(sym, safe="")
                path = f"/v8/finance/chart/{enc}?interval={interval}&range={rng}&includePrePost=false&events=div,split"
                ok = False
                last_msg = "unknown"
                aborted = False
                for attempt in range(4):
                    if not _acquire_slot(gap):
                        aborted = True
                        break
                    if _YAHOO_ACCESS_STOP.is_set():
                        aborted = True
                        break
                    try:
                        conn.request(
                            "GET",
                            path,
                            headers={
                                "User-Agent": ua,
                                "Accept": "application/json",
                                "Connection": "keep-alive",
                            },
                        )
                        resp = conn.getresponse()
                        body = resp.read()
                        if resp.status == 200:
                            bars, _ = _parse_yahoo_chart_payload(body, interval)
                            if bars:
                                loc_res[sym] = bars
                                ok = True
                                break
                            last_msg = "empty_series"
                            break
                        if resp.status in (400, 404):
                            last_msg = f"HTTP_{resp.status}"
                            break
                        if resp.status in _YAHOO_DENIED_CODES:
                            last_msg = f"HTTP_{resp.status}"
                            _YAHOO_ACCESS_STOP.set()
                            break
                        last_msg = f"HTTP_{resp.status}"
                        time.sleep(0.5 * (attempt + 1))
                    except Exception as exc:
                        last_msg = f"{type(exc).__name__}: {exc}"
                        host_idx = (host_idx + 1) % len(YAHOO_HOSTS)
                        try:
                            conn.close()
                        except Exception:
                            pass
                        time.sleep(0.4 * (attempt + 1))
                        conn = _connect(host_idx)
                if aborted:
                    break
                if not ok:
                    loc_err[sym] = last_msg
                if track_progress:
                    _mark_done(ok)
        finally:
            try:
                if conn:
                    conn.close()
            except Exception:
                pass
        return loc_res, loc_err

    chunks = [symbols[i::n_workers] for i in range(n_workers)]
    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        futs = [pool.submit(_run_worker, i, chunks[i], pace_sec, True) for i in range(n_workers) if chunks[i]]
        for fut in as_completed(futs):
            lr, le = fut.result()
            results.update(lr)
            errors.update(le)

    if state["timed_out"]:
        dt = time.monotonic() - t_start
        print(f"    ... Reached time budget ({dt:.1f}s); captured {len(results)}/{total} symbols cleanly.", flush=True)

    # Polite single-pass retry for transient non-404 errors (skip if time budget exceeded)
    retry_syms = [s for s, msg in errors.items() if msg not in ("HTTP_404", "HTTP_400", "empty_series")]
    if retry_syms and not _YAHOO_ACCESS_STOP.is_set() and (deadline is None or time.monotonic() + 10.0 < deadline):
        print(f"    ... Retrying {len(retry_syms)} transient failures gently...", flush=True)
        time.sleep(3.0)
        r_res, r_err = _run_worker(0, retry_syms, max(pace_sec, 0.14), False)
        for s, bars in r_res.items():
            results[s] = bars
            errors.pop(s, None)
        for s, msg in r_err.items():
            errors[s] = msg

    if _YAHOO_ACCESS_STOP.is_set():
        errors.update({sym:"YAHOO_ACCESS_STOPPED" for sym in symbols if sym not in results and sym not in errors})
    return results, errors


def _parse_tw_listing_date(raw: Any) -> str:
    s = str(raw or "").strip().replace("/", "").replace("-", "")
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    if len(s) == 7 and s.isdigit():
        return f"{int(s[:3]) + 1911:04d}-{s[3:5]}-{s[5:7]}"
    return ""


def _is_tw_common_stock(code: str) -> bool:
    """Strictly 4-digit TWSE/TPEx common stock (excludes ETF 00xxx, ETN, warrants, TDR 91xxx, preferred xxxxA)."""
    return len(code) == 4 and code.isdigit() and not code.startswith("00") and not code.startswith("91")


def _http_get_with_evidence(
    url: str,
    *,
    timeout: int = 12,
    retries: int = 4,
    extra_headers: dict[str, str] | None = None,
) -> tuple[bytes | None, dict[str, Any]]:
    """Fetch bytes via http_get_bytes and capture audit evidence (HTTP status, UTC timestamp, SHA256)."""
    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        raw = http_get_bytes(url, timeout=timeout, retries=retries, extra_headers=extra_headers)
        return raw, {
            "url": url,
            "http_status": 200,
            "fetched_at_utc": fetched_at,
            "bytes": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest(),
            "error": None,
        }
    except urllib.error.HTTPError as exc:
        return None, {
            "url": url,
            "http_status": int(exc.code),
            "fetched_at_utc": fetched_at,
            "bytes": 0,
            "sha256": None,
            "error": str(exc),
        }
    except Exception as exc:
        return None, {
            "url": url,
            "http_status": None,
            "fetched_at_utc": fetched_at,
            "bytes": 0,
            "sha256": None,
            "error": str(exc),
        }


def _parse_twse_stock_day_all(
    raw_bytes: bytes,
    *,
    sector_map: dict[str, str],
    shares_map: dict[str, float],
    listing_map: dict[str, str],
) -> dict[str, Any]:
    """Parse TWSE OpenAPI STOCK_DAY_ALL JSON bytes with full row/common/unquoted accounting."""
    twse_day = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(twse_day, list):
        raise ValueError("twse_stock_day_all: non-list payload")
    rows_out: list[dict[str, Any]] = []
    seen_common: set[str] = set()
    valid_codes: set[str] = set()
    no_quote_or_suspended: list[str] = []
    dates_seen: set[str] = set()
    for row in twse_day:
        if not isinstance(row, dict):
            continue
        code = str(row.get("Code", "")).strip()
        if not _is_tw_common_stock(code):
            continue
        if code in seen_common:
            continue
        seen_common.add(code)
        d_iso = _roc_to_iso(row.get("Date", ""))
        if d_iso:
            dates_seen.add(d_iso)
        close = _to_float(row.get("ClosingPrice"))
        if not close or close <= 0 or not d_iso:
            no_quote_or_suspended.append(code)
            continue
        valid_codes.add(code)
        chg = _to_float(row.get("Change")) or 0.0
        prev = close - chg
        chg_pct = round(100.0 * chg / prev, 2) if prev > 0 else 0.0
        vol = _to_float(row.get("TradeVolume")) or 0.0
        val = _to_float(row.get("TradeValue")) or (close * vol)
        mcap = round(shares_map[code] * close, 0) if code in shares_map else 0.0
        rows_out.append(
            {
                "trade_date": d_iso,
                "code": code,
                "name": str(row.get("Name", "")).strip(),
                "board": "TWSE",
                "sector": sector_map.get(code, "其他"),
                "close": close,
                "change": chg,
                "change_pct": chg_pct,
                "volume": vol,
                "trade_value": val,
                "market_cap": mcap,
                "listing_date": listing_map.get(code, ""),
            }
        )
    return {
        "rows": rows_out,
        "dates_seen": sorted(dates_seen),
        "trade_date": sorted(dates_seen)[-1] if len(dates_seen) == 1 else (sorted(dates_seen)[-1] if dates_seen else None),
        "raw_rows": len(twse_day),
        "common_code_rows": len(seen_common),
        "common_codes": seen_common,
        "valid_codes": valid_codes,
        "valid_parsed_rows": len(rows_out),
        "no_quote_or_suspended_codes": sorted(no_quote_or_suspended),
    }


def _parse_twse_rwd_mi_index(
    raw_bytes: bytes,
    *,
    sector_map: dict[str, str],
    shares_map: dict[str, float],
    listing_map: dict[str, str],
) -> dict[str, Any]:
    """Parse TWSE RWD MI_INDEX (ALLBUT0999) JSON bytes with full row/common/unquoted accounting."""
    mi_raw = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(mi_raw, dict) or mi_raw.get("stat") != "OK":
        raise ValueError(f"twse_rwd_mi_index: invalid stat={mi_raw.get('stat') if isinstance(mi_raw, dict) else type(mi_raw).__name__}")
    mi_date = _roc_to_iso(str(mi_raw.get("date", "")))
    if not mi_date:
        raise ValueError("twse_rwd_mi_index: missing/invalid date")
    stock_table = None
    for tbl in mi_raw.get("tables") or []:
        t_rows = tbl.get("data") or []
        t_fields = tbl.get("fields") or []
        if len(t_rows) >= 500 and any("證券代號" in str(f) for f in t_fields):
            stock_table = tbl
            break
    if stock_table is None:
        raise ValueError("twse_rwd_mi_index: missing stock quote table")

    raw_data = stock_table.get("data") or []
    rows_out: list[dict[str, Any]] = []
    seen_common: set[str] = set()
    valid_codes: set[str] = set()
    no_quote_or_suspended: list[str] = []
    for r in raw_data:
        if not isinstance(r, list) or len(r) < 11:
            continue
        code = str(r[0]).strip()
        if not _is_tw_common_stock(code) or code in seen_common:
            continue
        seen_common.add(code)
        close = _to_float(r[8])
        if not close or close <= 0:
            no_quote_or_suspended.append(code)
            continue
        valid_codes.add(code)
        sign_raw = str(r[9] or "")
        diff_val = _to_float(r[10]) or 0.0
        chg = -abs(diff_val) if "-" in sign_raw else abs(diff_val) if "+" in sign_raw else 0.0
        prev = close - chg
        chg_pct = round(100.0 * chg / prev, 2) if prev > 0 else 0.0
        vol = _to_float(r[2]) or 0.0
        val = _to_float(r[4]) or (close * vol)
        mcap = round(shares_map[code] * close, 0) if code in shares_map else 0.0
        rows_out.append(
            {
                "trade_date": mi_date,
                "code": code,
                "name": str(r[1]).strip(),
                "board": "TWSE",
                "sector": sector_map.get(code, "其他"),
                "close": close,
                "change": chg,
                "change_pct": chg_pct,
                "volume": vol,
                "trade_value": val,
                "market_cap": mcap,
                "listing_date": listing_map.get(code, ""),
            }
        )
    return {
        "rows": rows_out,
        "dates_seen": [mi_date],
        "trade_date": mi_date,
        "raw_rows": len(raw_data),
        "common_code_rows": len(seen_common),
        "common_codes": seen_common,
        "valid_codes": valid_codes,
        "valid_parsed_rows": len(rows_out),
        "no_quote_or_suspended_codes": sorted(no_quote_or_suspended),
    }


def _parse_tpex_quotes_payload(
    raw_bytes: bytes,
    *,
    sector_map: dict[str, str],
    shares_map: dict[str, float],
    listing_map: dict[str, str],
    exclude_codes: set[str] | None = None,
) -> dict[str, Any]:
    """Parse TPEx mainboard_daily_close_quotes or mainboard_quotes JSON bytes with full accounting."""
    tpex_day = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(tpex_day, list):
        raise ValueError("tpex_quotes: non-list payload")
    excluded = exclude_codes or set()
    rows_out: list[dict[str, Any]] = []
    seen_common: set[str] = set()
    valid_codes: set[str] = set()
    no_quote_or_suspended: list[str] = []
    dates_seen: set[str] = set()
    for row in tpex_day:
        if not isinstance(row, dict):
            continue
        code = str(row.get("SecuritiesCompanyCode", "")).strip()
        if not _is_tw_common_stock(code) or code in excluded or code in seen_common:
            continue
        seen_common.add(code)
        d_iso = _roc_to_iso(row.get("Date", ""))
        if d_iso:
            dates_seen.add(d_iso)
        close = _to_float(row.get("Close"))
        if not close or close <= 0 or not d_iso:
            no_quote_or_suspended.append(code)
            continue
        valid_codes.add(code)
        chg = _to_float(row.get("Change")) or 0.0
        prev = close - chg
        chg_pct = round(100.0 * chg / prev, 2) if prev > 0 else 0.0
        vol = _to_float(row.get("TradingShares")) or 0.0
        val = _to_float(row.get("TransactionAmount")) or (close * vol)
        mcap = round(shares_map[code] * close, 0) if code in shares_map else 0.0
        rows_out.append(
            {
                "trade_date": d_iso,
                "code": code,
                "name": str(row.get("CompanyName", "")).strip(),
                "board": "TPEX",
                "sector": sector_map.get(code, "其他"),
                "close": close,
                "change": chg,
                "change_pct": chg_pct,
                "volume": vol,
                "trade_value": val,
                "market_cap": mcap,
                "listing_date": listing_map.get(code, ""),
            }
        )
    return {
        "rows": rows_out,
        "dates_seen": sorted(dates_seen),
        "trade_date": sorted(dates_seen)[-1] if len(dates_seen) == 1 else (sorted(dates_seen)[-1] if dates_seen else None),
        "raw_rows": len(tpex_day),
        "common_code_rows": len(seen_common),
        "common_codes": seen_common,
        "valid_codes": valid_codes,
        "valid_parsed_rows": len(rows_out),
        "no_quote_or_suspended_codes": sorted(no_quote_or_suspended),
    }


def _build_board_completeness(
    board: str,
    *,
    company_common_codes: set[str],
    parsed_quote_result: dict[str, Any] | None,
    listing_map: dict[str, str],
    expected_tw_date: str,
    company_master_trusted: bool = True,
    company_master_meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Classify board official universe vs valid quotes without shrinking denominator to valid count.

    P0-C guarantee: When `company_master_trusted` is False (official company master unavailable AND no
    verified traceable cache exists), NEVER treat currently fetched quote codes as the complete official
    universe — mark `official_universe_count=None` and `universe_status='UNTRUSTED_OFFICIAL_UNIVERSE_MISSING'`.
    """
    quote_common = set(parsed_quote_result["common_codes"]) if parsed_quote_result else set()
    valid_codes = set(parsed_quote_result["valid_codes"]) if parsed_quote_result else set()
    no_quote_in_feed = sorted(parsed_quote_result["no_quote_or_suspended_codes"]) if parsed_quote_result else []

    if company_master_trusted:
        official_union = company_common_codes | quote_common
        absent_from_feed = sorted(company_common_codes - quote_common)
        newly_listed_absent = [c for c in absent_from_feed if (listing_map.get(c) or "") >= expected_tw_date]
        missing_or_delisted_absent = [c for c in absent_from_feed if c not in newly_listed_absent]
        unlisted_in_company_list = sorted(quote_common - company_common_codes)
        denom: int | None = len(official_union)
        valid_n = len(valid_codes)
        cov_pct: float | None = round(100.0 * valid_n / denom, 2) if denom > 0 else 0.0
        company_codes_sha256 = hashlib.sha256("\n".join(sorted(company_common_codes)).encode("utf-8")).hexdigest()
        universe_status = "COMPLETE_VERIFIED"
    else:
        absent_from_feed = []
        newly_listed_absent = []
        missing_or_delisted_absent = []
        unlisted_in_company_list = []
        denom = None
        valid_n = len(valid_codes)
        cov_pct = None
        company_codes_sha256 = None
        universe_status = "UNTRUSTED_OFFICIAL_UNIVERSE_MISSING"

    meta = dict(company_master_meta or {})
    return {
        "board": board,
        "official_master_trusted": bool(company_master_trusted),
        "official_master_source": meta.get("source") or ("live_official" if company_master_trusted else "unavailable"),
        "official_master_meta": meta,
        "universe_status": universe_status,
        "official_company_common_count": len(company_common_codes),
        "official_company_codes_sha256": company_codes_sha256,
        "quote_raw_rows": int(parsed_quote_result["raw_rows"]) if parsed_quote_result else 0,
        "quote_common_code_rows": len(quote_common),
        "quote_only_universe_count": len(quote_common),
        "official_universe_count": denom,
        "valid_parsed_rows": valid_n,
        "board_coverage_pct": cov_pct,
        "dates_seen": list(parsed_quote_result["dates_seen"]) if parsed_quote_result else [],
        "classification": {
            "no_quote_or_suspended_in_feed_count": len(no_quote_in_feed),
            "absent_from_quote_feed_count": len(absent_from_feed),
            "newly_listed_without_quote_count": len(newly_listed_absent),
            "missing_or_delisted_from_feed_count": len(missing_or_delisted_absent),
            "in_quote_but_not_company_list_count": len(unlisted_in_company_list),
        },
        "missing_codes": {
            "no_quote_or_suspended_in_feed": no_quote_in_feed[:100],
            "newly_listed_without_quote": newly_listed_absent[:100],
            "missing_or_delisted_from_feed": missing_or_delisted_absent[:100],
            "in_quote_but_not_company_list": unlisted_in_company_list[:100],
        },
    }


def replay_tw_official_probes(probe_dir: Path | str, *, expected_tw_date: str = "2026-12-30") -> dict[str, Any]:
    """Deterministic offline replay of recorded real official TWSE/TPEx/Yahoo probe payloads.

    Produces a strictly labeled `RECORDED_REAL_DATA_REPLAY` audit report with zero network calls.
    Never claims full live acceptance when Yahoo daily history / ^TWII / SQLite / shards are missing.
    """
    pdir = Path(probe_dir)
    probe_meta: dict[str, Any] = {}
    meta_path = pdir / "DOT_PROBE_REPORT.json"
    if meta_path.exists():
        probe_meta = json.loads(meta_path.read_text(encoding="utf-8"))

    def _file_info(name: str) -> tuple[bytes | None, dict[str, Any]]:
        fp = pdir / name
        if not fp.exists():
            return None, {"file": name, "exists": False, "bytes": 0, "sha256": None}
        raw = fp.read_bytes()
        return raw, {
            "file": name,
            "exists": True,
            "bytes": len(raw),
            "sha256": hashlib.sha256(raw).hexdigest(),
        }

    results: dict[str, Any] = {}
    empty_maps: dict[str, Any] = {"sector_map": {}, "shares_map": {}, "listing_map": {}}

    # 1. TWSE OpenAPI STOCK_DAY_ALL (expected to be stale 2026-12-29)
    raw, info = _file_info("twse_stock_day_all.json")
    if raw is not None:
        try:
            parsed = _parse_twse_stock_day_all(raw, **empty_maps)
            results["twse_openapi_stock_day_all"] = {
                **info,
                "parse_ok": True,
                "trade_date": parsed["trade_date"],
                "dates_seen": parsed["dates_seen"],
                "matches_expected_date": parsed["dates_seen"] == [expected_tw_date],
                "raw_rows": parsed["raw_rows"],
                "common_code_rows": parsed["common_code_rows"],
                "valid_parsed_rows": parsed["valid_parsed_rows"],
                "no_quote_or_suspended_count": len(parsed["no_quote_or_suspended_codes"]),
                "status": "FRESH" if parsed["dates_seen"] == [expected_tw_date] else "STALE_REJECTED",
            }
        except Exception as exc:
            results["twse_openapi_stock_day_all"] = {**info, "parse_ok": False, "status": "PARSE_ERROR_REJECTED", "error": str(exc)}

    # 2. TWSE RWD MI_INDEX fallback (expected 2026-12-30, 1406 raw / 1075 parsed)
    raw, info = _file_info("twse_rwd_20261230.json")
    twse_rwd_parsed = None
    if raw is not None:
        try:
            twse_rwd_parsed = _parse_twse_rwd_mi_index(raw, **empty_maps)
            results["twse_rwd_mi_index"] = {
                **info,
                "parse_ok": True,
                "trade_date": twse_rwd_parsed["trade_date"],
                "dates_seen": twse_rwd_parsed["dates_seen"],
                "matches_expected_date": twse_rwd_parsed["dates_seen"] == [expected_tw_date],
                "raw_rows": twse_rwd_parsed["raw_rows"],
                "common_code_rows": twse_rwd_parsed["common_code_rows"],
                "valid_parsed_rows": twse_rwd_parsed["valid_parsed_rows"],
                "no_quote_or_suspended_count": len(twse_rwd_parsed["no_quote_or_suspended_codes"]),
                "board_coverage_vs_quote_common_pct": round(
                    100.0 * twse_rwd_parsed["valid_parsed_rows"] / max(1, twse_rwd_parsed["common_code_rows"]), 2
                ),
                "status": "FRESH_ACCEPTED" if twse_rwd_parsed["dates_seen"] == [expected_tw_date] else "STALE_REJECTED",
            }
        except Exception as exc:
            results["twse_rwd_mi_index"] = {**info, "parse_ok": False, "status": "PARSE_ERROR_REJECTED", "error": str(exc)}

    # 3. TPEx Primary daily_close_quotes (expected truncated/invalid JSON -> rejected)
    raw, info = _file_info("tpex_daily_close_quotes.json")
    if raw is not None:
        try:
            parsed = _parse_tpex_quotes_payload(raw, **empty_maps)
            results["tpex_daily_close_quotes_primary"] = {
                **info,
                "parse_ok": True,
                "trade_date": parsed["trade_date"],
                "raw_rows": parsed["raw_rows"],
                "valid_parsed_rows": parsed["valid_parsed_rows"],
                "status": "FRESH_ACCEPTED" if parsed["dates_seen"] == [expected_tw_date] else "STALE_REJECTED",
            }
        except Exception as exc:
            results["tpex_daily_close_quotes_primary"] = {
                **info,
                "parse_ok": False,
                "status": "INCOMPLETE_JSON_REJECTED",
                "error": str(exc),
            }

    # 4. TPEx Fallback mainboard_quotes (expected 2026-12-30, 1028 raw / 864 parsed)
    raw, info = _file_info("tpex_mainboard_quotes.json")
    tpex_fb_parsed = None
    if raw is not None:
        try:
            excl = twse_rwd_parsed["valid_codes"] if twse_rwd_parsed else set()
            tpex_fb_parsed = _parse_tpex_quotes_payload(raw, exclude_codes=excl, **empty_maps)
            results["tpex_mainboard_quotes_fallback"] = {
                **info,
                "parse_ok": True,
                "trade_date": tpex_fb_parsed["trade_date"],
                "dates_seen": tpex_fb_parsed["dates_seen"],
                "matches_expected_date": tpex_fb_parsed["dates_seen"] == [expected_tw_date],
                "raw_rows": tpex_fb_parsed["raw_rows"],
                "common_code_rows": tpex_fb_parsed["common_code_rows"],
                "valid_parsed_rows": tpex_fb_parsed["valid_parsed_rows"],
                "no_quote_or_suspended_count": len(tpex_fb_parsed["no_quote_or_suspended_codes"]),
                "board_coverage_vs_quote_common_pct": round(
                    100.0 * tpex_fb_parsed["valid_parsed_rows"] / max(1, tpex_fb_parsed["common_code_rows"]), 2
                ),
                "status": "FRESH_ACCEPTED" if tpex_fb_parsed["dates_seen"] == [expected_tw_date] else "STALE_REJECTED",
            }
        except Exception as exc:
            results["tpex_mainboard_quotes_fallback"] = {**info, "parse_ok": False, "status": "PARSE_ERROR_REJECTED", "error": str(exc)}

    # 5. Yahoo Finance recorded probes (429 rate-limited, no bars)
    for y_file in ("yahoo_2330_tw.json", "yahoo_6488_two.json"):
        raw, info = _file_info(y_file)
        if raw is not None:
            txt = raw.decode("utf-8", errors="replace").strip()
            try:
                bars, _ = _parse_yahoo_chart_payload(raw, "1d")
                results[y_file.replace(".json", "")] = {
                    **info,
                    "parse_ok": True,
                    "bars_count": len(bars),
                    "status": "OK" if bars else "EMPTY_REJECTED",
                }
            except Exception as exc:
                results[y_file.replace(".json", "")] = {
                    **info,
                    "parse_ok": False,
                    "bars_count": 0,
                    "raw_excerpt": txt[:80],
                    "status": "RATE_LIMITED_OR_INVALID_REJECTED",
                    "error": str(exc),
                }

    twse_valid_n = twse_rwd_parsed["valid_parsed_rows"] if twse_rwd_parsed else 0
    tpex_valid_n = tpex_fb_parsed["valid_parsed_rows"] if tpex_fb_parsed else 0
    twse_common_n = twse_rwd_parsed["common_code_rows"] if twse_rwd_parsed else 0
    tpex_common_n = tpex_fb_parsed["common_code_rows"] if tpex_fb_parsed else 0
    dual_board_exact = bool(
        twse_rwd_parsed
        and tpex_fb_parsed
        and twse_rwd_parsed["dates_seen"] == [expected_tw_date]
        and tpex_fb_parsed["dates_seen"] == [expected_tw_date]
    )

    return {
        "evidence_mode": "RECORDED_REAL_DATA_REPLAY",
        "is_full_live_pipeline_acceptance": False,
        "expected_tw_date": expected_tw_date,
        "probe_dir": str(pdir),
        "probe_report_started_utc": probe_meta.get("started_utc"),
        "probe_report_finished_utc": probe_meta.get("fallback_finished_utc") or probe_meta.get("finished_utc"),
        "dual_board_summary": {
            "twse_raw_rows": twse_rwd_parsed["raw_rows"] if twse_rwd_parsed else 0,
            "twse_common_code_rows": twse_common_n,
            "twse_valid_parsed_rows": twse_valid_n,
            "tpex_raw_rows": tpex_fb_parsed["raw_rows"] if tpex_fb_parsed else 0,
            "tpex_common_code_rows": tpex_common_n,
            "tpex_valid_parsed_rows": tpex_valid_n,
            "combined_common_code_rows": twse_common_n + tpex_common_n,
            "combined_valid_parsed_rows": twse_valid_n + tpex_valid_n,
            "combined_coverage_vs_quote_common_pct": round(
                100.0 * (twse_valid_n + tpex_valid_n) / max(1, twse_common_n + tpex_common_n), 2
            ),
            "dual_board_exact_expected_date": dual_board_exact,
        },
        "sources": results,
        "missing_for_live_acceptance": [
            "Official TWSE/TPEx company master tables (t187ap03_L / mopsfin_t187ap03_O) not in recorded probe bundle",
            "Yahoo Finance 1D/1H daily history & ^TWII benchmark blocked by HTTP 429 in recorded probe",
            "SQLite -> latest_tw.json -> 32 chart shards -> manifest.json live end-to-end run not completed for 2026-12-30",
        ],
        "live_acceptance_verdict": "NO_GO_INCOMPLETE_LIVE_SOURCES",
    }


def fetch_tw_official_universe(
    conn: Any | None = None,
    *,
    trusted_universe_cache: dict[str, dict[str, Any]] | None = None,
    cache_max_age_days: int = 14,
) -> dict[str, Any]:
    """Fetch official TWSE + TPEx company sector/shares maps, daily quotes, and TWSE T86 flows.

    P0-C guarantees:
      - Preserves full official universe denominators per board (NEVER shrinks denominator to valid quote count).
      - Separately tracks TWSE and TPEx company master trustworthiness and missing-symbol classifications.
      - If live official company master fails/empty/corrupt, falls back ONLY to a verified, date/version/SHA-256
        traceable official universe cache; if no trusted cache exists, marks the board untrusted and refuses
        to treat currently fetched quote symbols as the complete official universe.
    """
    from .db import (
        TW_OFFICIAL_UNIVERSE_MIN_COUNT,
        load_tw_official_universe_cache,
        save_tw_official_universe_cache,
    )
    from .market_calendar import TZ_TAIPEI, expected_latest_closed_bar_utc

    expected_tw_date = expected_latest_closed_bar_utc("tw", "1d").astimezone(TZ_TAIPEI).date().isoformat()
    errors: list[str] = []
    source_evidence: dict[str, Any] = {}
    sector_map: dict[str, str] = {}
    shares_map: dict[str, float] = {}
    listing_map: dict[str, str] = {}
    twse_company_codes: set[str] = set()
    tpex_company_codes: set[str] = set()

    def _resolve_trusted_cache(board: str) -> dict[str, Any] | None:
        b = board.upper()
        min_req = TW_OFFICIAL_UNIVERSE_MIN_COUNT.get(b, 500)
        if trusted_universe_cache and isinstance(trusted_universe_cache.get(b), dict):
            c = trusted_universe_cache[b]
            codes_raw = c.get("codes")
            as_of_d = str(c.get("as_of_date") or "")[:10]
            sha = str(c.get("payload_sha256") or "")
            ver = str(c.get("version_tag") or "")
            if isinstance(codes_raw, (list, set, tuple)) and len(codes_raw) >= min_req and len(sha) == 64 and as_of_d and ver:
                try:
                    from datetime import date as _date
                    age = (_date.fromisoformat(expected_tw_date) - _date.fromisoformat(as_of_d)).days
                    if 0 <= age <= cache_max_age_days:
                        return {
                            "board": b,
                            "as_of_date": as_of_d,
                            "source_url": str(c.get("source_url") or ""),
                            "payload_sha256": sha,
                            "version_tag": ver,
                            "company_count": len(set(str(x) for x in codes_raw)),
                            "codes": set(str(x) for x in codes_raw),
                            "cached_at_utc": str(c.get("cached_at_utc") or ""),
                        }
                except Exception:
                    pass
        return load_tw_official_universe_cache(conn, b, expected_date=expected_tw_date, max_age_days=cache_max_age_days)

    # 1. Official TWSE & TPEx company sector, issued shares / paid-in capital & listing date
    twse_co_url = "https://openapi.twse.com.tw/v1/opendata/t187ap03_L"
    raw_twse_co, ev_twse_co = _http_get_with_evidence(twse_co_url)
    source_evidence["twse_companies"] = ev_twse_co
    twse_master_trusted = False
    twse_master_meta: dict[str, Any] = {"source": "unavailable", "source_url": twse_co_url}
    if raw_twse_co is not None:
        try:
            twse_co = json.loads(raw_twse_co.decode("utf-8"))
            if not isinstance(twse_co, list):
                raise ValueError("twse_companies payload is not a JSON list")
            for row in twse_co:
                if not isinstance(row, dict):
                    continue
                code = str(row.get("公司代號", "")).strip()
                ind_code = str(row.get("產業別", "")).strip().zfill(2)
                if code:
                    if _is_tw_common_stock(code):
                        twse_company_codes.add(code)
                    sector_map[code] = TW_INDUSTRY_CODE_MAP.get(ind_code, "其他")
                    iss = _to_float(row.get("已發行普通股數或TDR原股發行股數"))
                    cap = _to_float(row.get("實收資本額"))
                    if iss and iss > 0:
                        shares_map[code] = iss
                    elif cap and cap > 0:
                        shares_map[code] = cap / 10.0
                    ld = _parse_tw_listing_date(row.get("上市日期"))
                    if ld:
                        listing_map[code] = ld
            if len(twse_company_codes) >= TW_OFFICIAL_UNIVERSE_MIN_COUNT["TWSE"]:
                twse_master_trusted = True
                twse_master_meta = {
                    "source": "live_official",
                    "as_of_date": expected_tw_date,
                    "source_url": twse_co_url,
                    "payload_sha256": ev_twse_co.get("sha256"),
                    "version_tag": f"twse_live_{expected_tw_date}",
                    "company_count": len(twse_company_codes),
                    "fetched_at_utc": ev_twse_co.get("fetched_at_utc"),
                }
                if conn is not None and ev_twse_co.get("sha256"):
                    save_tw_official_universe_cache(
                        conn,
                        "TWSE",
                        as_of_date=expected_tw_date,
                        source_url=twse_co_url,
                        payload_sha256=str(ev_twse_co["sha256"]),
                        codes=twse_company_codes,
                        version_tag=f"twse_live_{expected_tw_date}",
                    )
            else:
                errors.append(
                    f"twse_companies: insufficient common stocks ({len(twse_company_codes)}<{TW_OFFICIAL_UNIVERSE_MIN_COUNT['TWSE']})"
                )
        except Exception as exc:
            errors.append(f"twse_companies: {exc}")
            twse_company_codes.clear()
    elif ev_twse_co.get("error"):
        errors.append(f"twse_companies: {ev_twse_co['error']}")

    if not twse_master_trusted:
        cached_twse_master = _resolve_trusted_cache("TWSE")
        if cached_twse_master is not None:
            twse_company_codes = set(cached_twse_master["codes"])
            twse_master_trusted = True
            twse_master_meta = {
                "source": "verified_cache",
                "as_of_date": cached_twse_master["as_of_date"],
                "source_url": cached_twse_master["source_url"],
                "payload_sha256": cached_twse_master["payload_sha256"],
                "version_tag": cached_twse_master["version_tag"],
                "company_count": len(twse_company_codes),
                "cached_at_utc": cached_twse_master["cached_at_utc"],
            }
        else:
            twse_company_codes.clear()
            twse_master_meta = {
                "source": "unavailable",
                "source_url": twse_co_url,
                "error": ev_twse_co.get("error") or "twse_company_master_empty_or_invalid",
            }

    tpex_co_url = "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O"
    raw_tpex_co, ev_tpex_co = _http_get_with_evidence(tpex_co_url)
    source_evidence["tpex_companies"] = ev_tpex_co
    tpex_master_trusted = False
    tpex_master_meta: dict[str, Any] = {"source": "unavailable", "source_url": tpex_co_url}
    if raw_tpex_co is not None:
        try:
            tpex_co = json.loads(raw_tpex_co.decode("utf-8"))
            if not isinstance(tpex_co, list):
                raise ValueError("tpex_companies payload is not a JSON list")
            for row in tpex_co:
                if not isinstance(row, dict):
                    continue
                code = str(row.get("SecuritiesCompanyCode", "")).strip()
                ind_code = str(row.get("SecuritiesIndustryCode", "")).strip().zfill(2)
                if code:
                    if _is_tw_common_stock(code):
                        tpex_company_codes.add(code)
                    if code not in sector_map:
                        sector_map[code] = TW_INDUSTRY_CODE_MAP.get(ind_code, "其他")
                    if code not in shares_map:
                        iss = _to_float(row.get("IssueShares"))
                        cap = _to_float(row.get("Paidin.Capital.NTDollars"))
                        if iss and iss > 0:
                            shares_map[code] = iss
                        elif cap and cap > 0:
                            shares_map[code] = cap / 10.0
                    if code not in listing_map:
                        ld = _parse_tw_listing_date(row.get("DateOfListing"))
                        if ld:
                            listing_map[code] = ld
            if len(tpex_company_codes) >= TW_OFFICIAL_UNIVERSE_MIN_COUNT["TPEX"]:
                tpex_master_trusted = True
                tpex_master_meta = {
                    "source": "live_official",
                    "as_of_date": expected_tw_date,
                    "source_url": tpex_co_url,
                    "payload_sha256": ev_tpex_co.get("sha256"),
                    "version_tag": f"tpex_live_{expected_tw_date}",
                    "company_count": len(tpex_company_codes),
                    "fetched_at_utc": ev_tpex_co.get("fetched_at_utc"),
                }
                if conn is not None and ev_tpex_co.get("sha256"):
                    save_tw_official_universe_cache(
                        conn,
                        "TPEX",
                        as_of_date=expected_tw_date,
                        source_url=tpex_co_url,
                        payload_sha256=str(ev_tpex_co["sha256"]),
                        codes=tpex_company_codes,
                        version_tag=f"tpex_live_{expected_tw_date}",
                    )
            else:
                errors.append(
                    f"tpex_companies: insufficient common stocks ({len(tpex_company_codes)}<{TW_OFFICIAL_UNIVERSE_MIN_COUNT['TPEX']})"
                )
        except Exception as exc:
            errors.append(f"tpex_companies: {exc}")
            tpex_company_codes.clear()
    elif ev_tpex_co.get("error"):
        errors.append(f"tpex_companies: {ev_tpex_co['error']}")

    if not tpex_master_trusted:
        cached_tpex_master = _resolve_trusted_cache("TPEX")
        if cached_tpex_master is not None:
            tpex_company_codes = set(cached_tpex_master["codes"])
            tpex_master_trusted = True
            tpex_master_meta = {
                "source": "verified_cache",
                "as_of_date": cached_tpex_master["as_of_date"],
                "source_url": cached_tpex_master["source_url"],
                "payload_sha256": cached_tpex_master["payload_sha256"],
                "version_tag": cached_tpex_master["version_tag"],
                "company_count": len(tpex_company_codes),
                "cached_at_utc": cached_tpex_master["cached_at_utc"],
            }
        else:
            tpex_company_codes.clear()
            tpex_master_meta = {
                "source": "unavailable",
                "source_url": tpex_co_url,
                "error": ev_tpex_co.get("error") or "tpex_company_master_empty_or_invalid",
            }

    # 2. Official TWSE daily close (OpenAPI STOCK_DAY_ALL + official RWD MI_INDEX freshness upgrade)
    daily_rows: list[dict[str, Any]] = []
    seen_codes: set[str] = set()
    twse_parsed: dict[str, Any] | None = None
    twse_rows_parsed: list[dict[str, Any]] = []
    twse_date: str | None = None
    twse_source = "none"

    raw_twse_day, ev_twse_day = _http_get_with_evidence("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL")
    source_evidence["twse_openapi_stock_day_all"] = ev_twse_day
    if raw_twse_day is not None:
        try:
            cand = _parse_twse_stock_day_all(
                raw_twse_day, sector_map=sector_map, shares_map=shares_map, listing_map=listing_map
            )
            if cand["rows"]:
                twse_parsed = cand
                twse_rows_parsed = cand["rows"]
                twse_date = cand["trade_date"]
                twse_source = "openapi_stock_day_all"
        except Exception as exc:
            errors.append(f"twse_stock_day_all: {exc}")
    elif ev_twse_day.get("error"):
        errors.append(f"twse_stock_day_all: {ev_twse_day['error']}")

    # Official TWSE RWD MI_INDEX fallback/upgrade whenever OpenAPI lags expected session close or returns < 800 stocks
    if len(twse_rows_parsed) < 800 or (twse_date and twse_date < expected_tw_date):
        raw_mi, ev_mi = _http_get_with_evidence(
            "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?type=ALLBUT0999&response=json",
            timeout=25,
            retries=3,
        )
        source_evidence["twse_rwd_mi_index"] = ev_mi
        if raw_mi is not None:
            try:
                mi_cand = _parse_twse_rwd_mi_index(
                    raw_mi, sector_map=sector_map, shares_map=shares_map, listing_map=listing_map
                )
                mi_date = mi_cand["trade_date"]
                if len(mi_cand["rows"]) >= 800 and (not twse_date or (mi_date and mi_date > twse_date) or len(twse_rows_parsed) < 800):
                    twse_parsed = mi_cand
                    twse_rows_parsed = mi_cand["rows"]
                    twse_date = mi_date
                    twse_source = "rwd_mi_index"
            except Exception as exc:
                errors.append(f"twse_rwd_mi_index: {exc}")
        elif ev_mi.get("error"):
            errors.append(f"twse_rwd_mi_index: {ev_mi['error']}")

    for r in twse_rows_parsed:
        seen_codes.add(r["code"])
        daily_rows.append(r)
    twse_count = len(twse_rows_parsed)

    # 3. Official TPEx Daily Close Quotes (primary 5.2MB + lightweight official fallback 354KB)
    tpex_date: str | None = None
    tpex_source = "none"
    tpex_endpoints = [
        ("daily_close_quotes", "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes", 30, 3),
        ("mainboard_quotes_fallback", "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_quotes", 20, 3),
    ]
    tpex_parsed: dict[str, Any] | None = None
    tpex_rows_parsed: list[dict[str, Any]] = []
    for ep_name, ep_url, ep_timeout, ep_retries in tpex_endpoints:
        raw_tpex, ev_tpex = _http_get_with_evidence(ep_url, timeout=ep_timeout, retries=ep_retries)
        source_evidence[f"tpex_{ep_name}"] = ev_tpex
        if raw_tpex is None:
            if ev_tpex.get("error"):
                errors.append(f"tpex_{ep_name}: {ev_tpex['error']}")
            continue
        try:
            cand = _parse_tpex_quotes_payload(
                raw_tpex,
                sector_map=sector_map,
                shares_map=shares_map,
                listing_map=listing_map,
                exclude_codes=seen_codes,
            )
            cand_rows = cand["rows"]
            cand_date = cand["trade_date"]
            if len(cand_rows) >= 500:
                if not tpex_rows_parsed or (cand_date and tpex_date and cand_date > tpex_date):
                    tpex_parsed = cand
                    tpex_rows_parsed = cand_rows
                    tpex_date = cand_date
                    tpex_source = ep_name
                if tpex_date and tpex_date >= expected_tw_date:
                    break
            else:
                errors.append(f"tpex_{ep_name}: abnormally low count ({len(cand_rows)})")
        except Exception as exc:
            errors.append(f"tpex_{ep_name}: {exc}")

    for r in tpex_rows_parsed:
        seen_codes.add(r["code"])
        daily_rows.append(r)
    tpex_count = len(tpex_rows_parsed)

    # 4. Official TWSE T86 Institutional Net Buy/Sell (三大法人買賣超日報)
    inst_rows: list[dict[str, Any]] = []
    t86_date: str | None = None
    raw_t86, ev_t86 = _http_get_with_evidence(
        "https://www.twse.com.tw/rwd/zh/fund/T86?selectType=ALLBUT0999&response=json"
    )
    source_evidence["twse_t86"] = ev_t86
    if raw_t86 is not None:
        try:
            t86 = json.loads(raw_t86.decode("utf-8"))
            if t86.get("stat") == "OK":
                raw_d = str(t86.get("date", ""))
                t86_date = _roc_to_iso(raw_d) or None
                if t86_date:
                    for r in t86.get("data") or []:
                        code = str(r[0]).strip()
                        if not _is_tw_common_stock(code):
                            continue
                        foreign_net = _to_float(r[4]) if len(r) > 4 else 0.0
                        trust_net = _to_float(r[10]) if len(r) > 10 else 0.0
                        dealer_net = _to_float(r[11]) if len(r) > 11 else 0.0
                        total_net = _to_float(r[-1]) if len(r) > 11 else 0.0
                        inst_rows.append(
                            {
                                "trade_date": t86_date,
                                "code": code,
                                "foreign_net": foreign_net or 0.0,
                                "trust_net": trust_net or 0.0,
                                "dealer_net": dealer_net or 0.0,
                                "total_net": total_net or 0.0,
                            }
                        )
        except Exception as exc:
            errors.append(f"twse_t86: {exc}")
    elif ev_t86.get("error"):
        errors.append(f"twse_t86: {ev_t86['error']}")

    # 5. Official TPEx Index History (櫃買指數)
    tpex_idx_bars: list[dict[str, Any]] = []
    raw_idx, ev_idx = _http_get_with_evidence("https://www.tpex.org.tw/openapi/v1/tpex_index")
    source_evidence["tpex_index"] = ev_idx
    if raw_idx is not None:
        try:
            idx_raw = json.loads(raw_idx.decode("utf-8"))
            for row in idx_raw:
                d_iso = _roc_to_iso(row.get("Date", ""))
                c = _to_float(row.get("Close"))
                if not d_iso or not c:
                    continue
                tpex_idx_bars.append(
                    {
                        "trade_date": d_iso,
                        "open": _to_float(row.get("Open")) or c,
                        "high": _to_float(row.get("High")) or c,
                        "low": _to_float(row.get("Low")) or c,
                        "close": c,
                        "adj_close": c,
                        "volume": 0.0,
                        "turnover": 0.0,
                    }
                )
        except Exception as exc:
            errors.append(f"tpex_index: {exc}")
    elif ev_idx.get("error"):
        errors.append(f"tpex_index: {ev_idx['error']}")

    # Board-level completeness accounting (NEVER shrink official universe denominator to valid quote count;
    # NEVER promote quote-only codes to a trusted complete official universe when company master is unavailable!)
    twse_comp = _build_board_completeness(
        "TWSE",
        company_common_codes=twse_company_codes,
        parsed_quote_result=twse_parsed,
        listing_map=listing_map,
        expected_tw_date=expected_tw_date,
        company_master_trusted=twse_master_trusted,
        company_master_meta=twse_master_meta,
    )
    tpex_comp = _build_board_completeness(
        "TPEX",
        company_common_codes=tpex_company_codes - twse_company_codes,
        parsed_quote_result=tpex_parsed,
        listing_map=listing_map,
        expected_tw_date=expected_tw_date,
        company_master_trusted=tpex_master_trusted,
        company_master_meta=tpex_master_meta,
    )
    official_universe_trusted = bool(twse_comp["official_master_trusted"] and tpex_comp["official_master_trusted"])
    completeness_gate_reasons: list[str] = []
    if not twse_comp["official_master_trusted"]:
        completeness_gate_reasons.append("twse_official_master_untrusted")
    if not tpex_comp["official_master_trusted"]:
        completeness_gate_reasons.append("tpex_official_master_untrusted")
    if twse_comp["valid_parsed_rows"] <= 0:
        completeness_gate_reasons.append("twse_quotes_empty")
    if tpex_comp["valid_parsed_rows"] <= 0:
        completeness_gate_reasons.append("tpex_quotes_empty")
    if twse_comp["dates_seen"] != [expected_tw_date]:
        completeness_gate_reasons.append(f"twse_dates_mismatch:{twse_comp['dates_seen']}!={[expected_tw_date]}")
    if tpex_comp["dates_seen"] != [expected_tw_date]:
        completeness_gate_reasons.append(f"tpex_dates_mismatch:{tpex_comp['dates_seen']}!={[expected_tw_date]}")
    if twse_comp["official_master_trusted"] and (twse_comp["board_coverage_pct"] or 0.0) < 85.0:
        completeness_gate_reasons.append(f"twse_board_coverage_below_85pct:{twse_comp['board_coverage_pct']}")
    if tpex_comp["official_master_trusted"] and (tpex_comp["board_coverage_pct"] or 0.0) < 85.0:
        completeness_gate_reasons.append(f"tpex_board_coverage_below_85pct:{tpex_comp['board_coverage_pct']}")

    total_official_universe: int | None = (
        int(twse_comp["official_universe_count"]) + int(tpex_comp["official_universe_count"])
        if official_universe_trusted
        and twse_comp["official_universe_count"] is not None
        and tpex_comp["official_universe_count"] is not None
        else None
    )
    total_raw_rows = twse_comp["quote_raw_rows"] + tpex_comp["quote_raw_rows"]
    completeness_gate_passed = len(completeness_gate_reasons) == 0
    board_completeness = {
        "expected_tw_date": expected_tw_date,
        "official_universe_trusted": official_universe_trusted,
        "twse_official_master_trusted": twse_comp["official_master_trusted"],
        "tpex_official_master_trusted": tpex_comp["official_master_trusted"],
        "completeness_gate_passed": completeness_gate_passed,
        "completeness_gate_reasons": completeness_gate_reasons,
        "twse": twse_comp,
        "tpex": tpex_comp,
        "total_official_universe_count": total_official_universe,
        "total_valid_parsed_rows": len(daily_rows),
        "total_board_coverage_pct": (
            round(100.0 * len(daily_rows) / max(1, total_official_universe), 2)
            if total_official_universe is not None
            else None
        ),
        "source_evidence": source_evidence,
    }

    return {
        "sector_map": sector_map,
        "shares_map": shares_map,
        "listing_map": listing_map,
        "daily_rows": daily_rows,
        "official_eligible_count": max(total_official_universe, len(daily_rows)) if total_official_universe is not None else 0,
        "official_raw_count": max(total_raw_rows, total_official_universe or 0, len(daily_rows)),
        "board_completeness": board_completeness,
        "source_evidence": source_evidence,
        "twse_count": twse_count,
        "tpex_count": tpex_count,
        "twse_source": twse_source,
        "tpex_source": tpex_source,
        "expected_tw_date": expected_tw_date,
        "inst_rows": inst_rows,
        "tpex_idx_bars": tpex_idx_bars,
        "twse_date": twse_date,
        "tpex_date": tpex_date,
        "t86_date": t86_date,
        "errors": errors,
    }


def fetch_us_treasury_yields(year: int | None = None) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    """Fetch official U.S. Treasury Daily Yield Curve CSV (2Y & 10Y)."""
    y = year or datetime.now(timezone.utc).year
    errors: list[str] = []
    out: dict[str, list[dict[str, Any]]] = {"TREASURY:US2Y": [], "TREASURY:US10Y": []}
    for yr in (y - 1, y):
        url = (
            f"https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
            f"daily-treasury-rates.csv/{yr}/all?type=daily_treasury_yield_curve"
            f"&field_tdr_date_value={yr}&page&_format=csv"
        )
        try:
            raw = http_get_bytes(url, timeout=12, retries=2).decode("utf-8-sig")
            reader = csv.DictReader(io.StringIO(raw))
            for row in reader:
                ds = (row.get("Date") or "").strip()
                if not ds:
                    continue
                try:
                    dt = datetime.strptime(ds, "%m/%d/%Y").strftime("%Y-%m-%d")
                except ValueError:
                    continue
                y2 = _to_float(row.get("2 Yr"))
                y10 = _to_float(row.get("10 Yr"))
                if y2 is not None:
                    out["TREASURY:US2Y"].append(
                        {"trade_date": dt, "open": y2, "high": y2, "low": y2, "close": y2, "adj_close": y2, "volume": 0.0, "turnover": 0.0}
                    )
                if y10 is not None:
                    out["TREASURY:US10Y"].append(
                        {"trade_date": dt, "open": y10, "high": y10, "low": y10, "close": y10, "adj_close": y10, "volume": 0.0, "turnover": 0.0}
                    )
        except Exception as exc:
            errors.append(f"treasury_{yr}: {exc}")

    for k in out:
        out[k].sort(key=lambda b: b["trade_date"])
    return out, errors


# =============================================================================
# Full-Market US S&P Composite 1500 (S&P 500 + MidCap 400 + SmallCap 600)
# with Official GICS 11 Sectors & Official GICS Sub-Industries
# =============================================================================
GICS_SECTOR_NORMALIZE: dict[str, str] = {
    "Information Technology": "Technology",
    "Technology": "Technology",
    "Communication Services": "Communication Services",
    "Consumer Discretionary": "Consumer Discretionary",
    "Financials": "Financials",
    "Health Care": "Health Care",
    "Industrials": "Industrials",
    "Energy": "Energy",
    "Materials": "Materials",
    "Consumer Staples": "Consumer Staples",
    "Utilities": "Utilities",
    "Real Estate": "Real Estate",
}


class _WikiTableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.in_table = False
        self.table_depth = 0
        self.tables: list[list[list[str]]] = []
        self.cur_table: list[list[str]] = []
        self.cur_row: list[str] = []
        self.in_cell = False
        self.cur_cell: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "table":
            cls = dict(attrs).get("class") or ""
            if "wikitable" in cls and not self.in_table:
                self.in_table = True
                self.table_depth = 1
                self.cur_table = []
            elif self.in_table:
                self.table_depth += 1
        elif self.in_table and self.table_depth == 1:
            if tag == "tr":
                self.cur_row = []
            elif tag in ("td", "th"):
                self.in_cell = True
                self.cur_cell = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "table" and self.in_table:
            self.table_depth -= 1
            if self.table_depth == 0:
                self.in_table = False
                self.tables.append(self.cur_table)
        elif self.in_table and self.table_depth == 1:
            if tag in ("td", "th") and self.in_cell:
                self.in_cell = False
                self.cur_row.append(re.sub(r"\s+", " ", "".join(self.cur_cell)).strip())
            elif tag == "tr" and self.cur_row:
                self.cur_table.append(self.cur_row)

    def handle_data(self, data: str) -> None:
        if self.in_cell:
            self.cur_cell.append(data)


def fetch_us_sp1500_universe() -> tuple[list[dict[str, Any]], list[str]]:
    """Fetch official S&P Composite 1500 (S&P 500 + 400 + 600) with GICS Sector & Sub-Industry."""
    sources = [
        ("SP500", "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"),
        ("SP400", "https://en.wikipedia.org/wiki/List_of_S%26P_400_companies"),
        ("SP600", "https://en.wikipedia.org/wiki/List_of_S%26P_600_companies"),
    ]
    seen: dict[str, dict[str, Any]] = {}
    errors: list[str] = []

    for tier, url in sources:
        try:
            html = http_get_bytes(url, timeout=15, retries=3).decode("utf-8", errors="ignore")
            parser = _WikiTableParser()
            parser.feed(html)
            if not parser.tables:
                errors.append(f"{tier}: no wikitable found")
                continue
            rows = parser.tables[0]
            if len(rows) < 10:
                errors.append(f"{tier}: table too small ({len(rows)})")
                continue
            hdr = [h.lower() for h in rows[0]]
            idx_sym = next((i for i, h in enumerate(hdr) if "symbol" in h or "ticker" in h), 0)
            idx_name = next((i for i, h in enumerate(hdr) if "security" in h or "company" in h), 1)
            idx_sec = next((i for i, h in enumerate(hdr) if "sector" in h), 2)
            idx_sub = next((i for i, h in enumerate(hdr) if "sub-industry" in h or "sub industry" in h), 3)

            for r in rows[1:]:
                if len(r) <= max(idx_sym, idx_name, idx_sec):
                    continue
                raw_sym = r[idx_sym].strip().upper()
                raw_sym = re.sub(r"\[.*?\]", "", raw_sym).strip()
                if not raw_sym or len(raw_sym) > 8:
                    continue
                # Yahoo uses hyphen for share classes (BRK.B -> BRK-B)
                yahoo_sym = raw_sym.replace(".", "-")
                code = raw_sym
                name = re.sub(r"\[.*?\]", "", r[idx_name]).strip()
                raw_sec = re.sub(r"\[.*?\]", "", r[idx_sec]).strip()
                sector = GICS_SECTOR_NORMALIZE.get(raw_sec, raw_sec)
                if sector not in GICS_SECTOR_NORMALIZE.values():
                    continue
                sub_ind = re.sub(r"\[.*?\]", "", r[idx_sub]).strip() if len(r) > idx_sub else ""
                if code not in seen:
                    seen[code] = {
                        "code": code,
                        "yahoo_symbol": yahoo_sym,
                        "name": name,
                        "sector": sector,
                        "sub_industry": sub_ind,
                        "themes": [],
                        "tier": tier,
                    }
        except Exception as exc:
            errors.append(f"{tier}: {exc}")

    # Fallback CSV for S&P 500 if Wikipedia failed completely
    if len(seen) < 400:
        try:
            raw = http_get_bytes(
                "https://raw.githubusercontent.com/datasets/s-and-p-500-companies/main/data/constituents.csv",
                timeout=12,
                retries=2,
            ).decode("utf-8-sig")
            for row in csv.DictReader(io.StringIO(raw)):
                code = (row.get("Symbol") or "").strip().upper()
                if not code or code in seen:
                    continue
                sector = GICS_SECTOR_NORMALIZE.get((row.get("GICS Sector") or "").strip(), "")
                if not sector:
                    continue
                seen[code] = {
                    "code": code,
                    "yahoo_symbol": code.replace(".", "-"),
                    "name": (row.get("Security") or code).strip(),
                    "sector": sector,
                    "sub_industry": (row.get("GICS Sub-Industry") or "").strip(),
                    "themes": [],
                    "tier": "SP500",
                }
        except Exception as exc:
            errors.append(f"gh_sp500_fallback: {exc}")

    return list(seen.values()), errors


NASDAQ_TO_GICS_SECTOR: dict[str, str] = {
    "Technology": "Technology",
    "Telecommunications": "Communication Services",
    "Consumer Discretionary": "Consumer Discretionary",
    "Consumer Staples": "Consumer Staples",
    "Finance": "Financials",
    "Health Care": "Health Care",
    "Industrials": "Industrials",
    "Energy": "Energy",
    "Basic Materials": "Materials",
    "Utilities": "Utilities",
    "Real Estate": "Real Estate",
}

_US_EXCLUDE_NAME_RE = re.compile(
    r"\b("
    r"warrants?|rights?|units?|preferred|pref\.?|fractional\s+interest|"
    r"notes?\s+due|debentures?|subordinated|senior\s+notes?|"
    r"acquisition\s+corp|spac\b|blank\s+check|etf\b|etn\b|closed-end|"
    r"municipal|bond\s+fund|income\s+fund|income\s+trust|royalty\s+trust|"
    r"nextshares|tracking\s+stock|contingent\s+value"
    r")\b|"
    r"\d+(?:\.\d+)?%\s*(?:series|preferred|senior|notes|cumulative|fixed|floating|junior)|"
    r"1/\d+(?:th|rd|nd|st)?\s+interest",
    re.IGNORECASE,
)

_US_TRUST_FUND_RE = re.compile(r"\b(trust|fund)\b", re.IGNORECASE)
_US_REIT_KEEP_RE = re.compile(r"\b(reit|real\s+estate|properties|property|mortgage|housing|industrial\s+trust)\b", re.IGNORECASE)


def _infer_gics_from_industry(industry: str) -> str:
    low = (industry or "").lower()
    if any(k in low for k in ("semiconductor", "software", "computer", "edp", "electronic data", "it service", "cloud", "cyber")):
        return "Technology"
    if any(k in low for k in ("bank", "financ", "insur", "invest", "broker", "credit", "capital market", "asset manage")):
        return "Financials"
    if any(k in low for k in ("pharma", "biotech", "medical", "health", "hospital", "diagnostic", "therapeut", "drug")):
        return "Health Care"
    if any(k in low for k in ("oil", "gas", "petroleum", "energy", "coal", "refin")):
        return "Energy"
    if any(k in low for k in ("mining", "metal", "gold", "silver", "copper", "steel", "chemical", "aluminum", "lithium", "material", "paper", "forest")):
        return "Materials"
    if any(k in low for k in ("electric util", "water supply", "natural gas dist", "power generation", "utilit")):
        return "Utilities"
    if any(k in low for k in ("real estate", "reit")):
        return "Real Estate"
    if any(k in low for k in ("telecom", "broadcast", "media", "entertainment", "publish", "advertising", "cable", "interactive")):
        return "Communication Services"
    if any(k in low for k in ("food", "beverage", "tobacco", "household", "personal care", "grocery", "supermarket", "farming")):
        return "Consumer Staples"
    if any(k in low for k in ("retail", "restaurant", "hotel", "apparel", "auto", "motor", "casino", "leisure", "homebuild", "clothing", "consumer")):
        return "Consumer Discretionary"
    return "Industrials"


def _is_us_common_symbol(sym: str, exchange: str) -> bool:
    if not sym:
        return False
    if exchange == "NASDAQ":
        if not re.match(r"^[A-Z]{1,5}$", sym):
            return False
        if len(sym) == 5 and sym[-1] in ("W", "R", "U", "P", "O", "Q", "Z"):
            return False
        return True
    # NYSE / NYSE American
    if any(ch in sym for ch in "$/+~^=-"):
        return False
    return bool(re.match(r"^[A-Z]{1,5}(?:\.[AB])?$", sym))


def _clean_us_company_name(raw_name: str) -> str:
    name = re.sub(r"\s+-\s+(Common Stock|Ordinary Shares|Class [A-Z].*|American Depositary.*|Depositary Shares.*)$", "", raw_name, flags=re.IGNORECASE).strip()
    name = re.sub(r"\s+(Common Stock|Ordinary Shares|Class [A-Z] Common Stock)$", "", name, flags=re.IGNORECASE).strip()
    return name or raw_name.strip()


def fetch_us_full_universe() -> tuple[list[dict[str, Any]], dict[str, Any], list[str]]:
    """Fetch full-market US operating common stocks (NYSE, NASDAQ, NYSE American).

    Three complementary free sources:
    1. Official Nasdaq Trader Symbol Directory (nasdaqlisted.txt + otherlisted.txt)
    2. rreichel3/US-Stock-Symbols daily mirror (marketCap, sector, industry, ipoyear, Blank Checks filter)
    3. S&P Composite 1500 official GICS Sector + Sub-Industry overlay
    """
    errors: list[str] = []
    directory: dict[str, dict[str, Any]] = {}
    exchange_counts = {"NASDAQ": 0, "NYSE": 0, "AMEX": 0}
    excluded_spac = 0

    # 1a. Nasdaq listed
    try:
        raw_nq = http_get_bytes("https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt", timeout=15, retries=3).decode("utf-8", errors="ignore")
        for line in raw_nq.splitlines()[1:]:
            if not line or line.startswith("File Creation Time"):
                continue
            parts = line.split("|")
            if len(parts) < 8:
                continue
            sym = parts[0].strip().upper()
            sec_name = parts[1].strip()
            test_issue = parts[3].strip().upper()
            etf_flag = parts[6].strip().upper()
            nextshares = parts[7].strip().upper()
            if test_issue == "Y" or etf_flag == "Y" or nextshares == "Y":
                continue
            if not _is_us_common_symbol(sym, "NASDAQ"):
                continue
            if _US_EXCLUDE_NAME_RE.search(sec_name):
                continue
            if _US_TRUST_FUND_RE.search(sec_name) and not _US_REIT_KEEP_RE.search(sec_name):
                continue
            directory[sym] = {
                "code": sym,
                "yahoo_symbol": sym.replace(".", "-"),
                "name": _clean_us_company_name(sec_name),
                "raw_name": sec_name,
                "exchange": "NASDAQ",
                "sector": "",
                "sub_industry": "",
                "market_cap": 0.0,
                "listing_date": "",
                "themes": [],
                "tier": "US_ALL",
            }
    except Exception as exc:
        errors.append(f"nasdaqlisted: {exc}")

    # 1b. NYSE (N) & NYSE American (A)
    try:
        raw_oth = http_get_bytes("https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt", timeout=15, retries=3).decode("utf-8", errors="ignore")
        ex_map = {"N": "NYSE", "A": "AMEX"}
        for line in raw_oth.splitlines()[1:]:
            if not line or line.startswith("File Creation Time"):
                continue
            parts = line.split("|")
            if len(parts) < 7:
                continue
            sym = parts[0].strip().upper()
            sec_name = parts[1].strip()
            ex_code = parts[2].strip().upper()
            etf_flag = parts[4].strip().upper()
            test_issue = parts[6].strip().upper()
            if ex_code not in ex_map:
                continue
            if test_issue == "Y" or etf_flag == "Y":
                continue
            ex_name = ex_map[ex_code]
            if not _is_us_common_symbol(sym, ex_name):
                continue
            if _US_EXCLUDE_NAME_RE.search(sec_name):
                continue
            if _US_TRUST_FUND_RE.search(sec_name) and not _US_REIT_KEEP_RE.search(sec_name):
                continue
            if sym not in directory:
                directory[sym] = {
                    "code": sym,
                    "yahoo_symbol": sym.replace(".", "-"),
                    "name": _clean_us_company_name(sec_name),
                    "raw_name": sec_name,
                    "exchange": ex_name,
                    "sector": "",
                    "sub_industry": "",
                    "market_cap": 0.0,
                    "listing_date": "",
                    "themes": [],
                    "tier": "US_ALL",
                }
    except Exception as exc:
        errors.append(f"otherlisted: {exc}")

    # 2. Enrich with rreichel3/US-Stock-Symbols daily mirror (marketCap, sector, industry, SPAC exclusion)
    mirror_meta: dict[str, dict[str, Any]] = {}
    for ex_slug in ("nasdaq", "nyse", "amex"):
        url = f"https://raw.githubusercontent.com/rreichel3/US-Stock-Symbols/main/{ex_slug}/{ex_slug}_full_tickers.json"
        try:
            arr = json.loads(http_get_bytes(url, timeout=15, retries=2).decode("utf-8", errors="ignore"))
            for row in arr:
                sym = str(row.get("symbol") or "").strip().upper().replace("/", ".")
                if sym and sym not in mirror_meta:
                    mirror_meta[sym] = row
        except Exception as exc:
            errors.append(f"us_symbols_{ex_slug}: {exc}")

    # Filter SPACs & populate metadata
    cleaned_dir: dict[str, dict[str, Any]] = {}
    for sym, item in directory.items():
        mm = mirror_meta.get(sym) or mirror_meta.get(sym.replace(".", "/"))
        if mm:
            ind = str(mm.get("industry") or "").strip()
            sec_raw = str(mm.get("sector") or "").strip()
            if ind.lower() == "blank checks":
                excluded_spac += 1
                continue
            # Also skip non-REIT trusts/funds if mirror says Finance / Investment Managers & name has trust/fund
            mcap = _to_float(mm.get("marketCap")) or 0.0
            item["market_cap"] = mcap
            if ind:
                item["sub_industry"] = ind
            gics = NASDAQ_TO_GICS_SECTOR.get(sec_raw, "")
            if not gics:
                gics = _infer_gics_from_industry(ind) if ind else ""
            item["sector"] = gics
            ipo_yr = str(mm.get("ipoyear") or "").strip()
            if ipo_yr.isdigit() and len(ipo_yr) == 4:
                item["listing_date"] = f"{ipo_yr}-01-01"
            if mm.get("name"):
                nm = _clean_us_company_name(str(mm["name"]))
                if nm:
                    item["name"] = nm
        cleaned_dir[sym] = item

    # 3. Highest-priority S&P Composite 1500 official GICS Sector & Sub-Industry overlay
    sp1500, sp_errs = fetch_us_sp1500_universe()
    errors.extend(sp_errs)
    for sp in sp1500:
        code = sp["code"]
        if code in cleaned_dir:
            cleaned_dir[code]["sector"] = sp["sector"]
            if sp.get("sub_industry"):
                cleaned_dir[code]["sub_industry"] = sp["sub_industry"]
            cleaned_dir[code]["tier"] = sp.get("tier", "SP1500")
            if sp.get("name"):
                cleaned_dir[code]["name"] = sp["name"]
        else:
            cleaned_dir[code] = {
                "code": code,
                "yahoo_symbol": sp["yahoo_symbol"],
                "name": sp["name"],
                "exchange": "NYSE",
                "sector": sp["sector"],
                "sub_industry": sp.get("sub_industry", ""),
                "market_cap": 0.0,
                "listing_date": "",
                "themes": [],
                "tier": sp.get("tier", "SP1500"),
            }

    # Finalize GICS 11 assignment & exchange counts
    result: list[dict[str, Any]] = []
    for sym, item in cleaned_dir.items():
        if not item.get("sector"):
            item["sector"] = _infer_gics_from_industry(item.get("sub_industry") or item.get("raw_name") or "")
        item.pop("raw_name", None)
        ex = item.get("exchange", "")
        if ex in exchange_counts:
            exchange_counts[ex] += 1
        result.append(item)

    stats = {
        "official_eligible_count": len(result),
        "exchange_counts": exchange_counts,
        "sp1500_count": len(sp1500),
        "excluded_spac": excluded_spac,
    }
    return result, stats, errors


def fetch_yfinance_daily_chunked(
    symbols: list[str],
    period: str = "2y",
    chunk_size: int = 100,
    threads: int = 4,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]:
    """High-throughput daily OHLCV downloader via persistent HTTP/1.1 Keep-Alive Yahoo v8."""
    return fetch_yahoo_batch(
        symbols,
        interval="1d",
        default_range=period,
        max_workers=min(threads, 4),
        pace_sec=0.025,
    )
