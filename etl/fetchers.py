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
import http.client
import io
import json
import math
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from html.parser import HTMLParser
from typing import Any

from .config import TW_INDUSTRY_CODE_MAP

UA_POOL = [
    "Mozilla/5.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
]

YAHOO_HOSTS = ["query2.finance.yahoo.com", "query1.finance.yahoo.com"]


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
    """Convert ROC date string like '1151222' or '115/12/22' to '2026-12-22'."""
    digits = "".join(ch for ch in str(roc_str) if ch.isdigit())
    if len(digits) == 8 and digits.startswith("20"):
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    if len(digits) == 7:
        y = int(digits[:3]) + 1911
        return f"{y:04d}-{digits[3:5]}-{digits[5:7]}"
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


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
    enc = urllib.parse.quote(symbol, safe="")
    raw: bytes | None = None
    last_err: Exception | None = None
    for attempt in range(retries):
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
            if isinstance(exc, urllib.error.HTTPError) and exc.code == 404:
                raise
            is_429 = isinstance(exc, urllib.error.HTTPError) and exc.code == 429
            time.sleep((1.5 * (2 ** attempt)) if is_429 else 0.5)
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
    - Shared 429 cooldown so all workers pause gracefully instead of spiraling
    - Optional max_seconds budget (stops fetching lower-priority tail cleanly)
    - Live progress reporting every 200 symbols
    """
    if not symbols:
        return {}, {}

    import threading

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

    def _trigger_cooldown(sec: float) -> None:
        with pace_lock:
            target = time.monotonic() + sec
            if target > state["cooldown_until"]:
                state["cooldown_until"] = target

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
                        if resp.status == 429:
                            last_msg = "HTTP_429"
                            host_idx = (host_idx + 1) % len(YAHOO_HOSTS)
                            try:
                                conn.close()
                            except Exception:
                                pass
                            _trigger_cooldown(4.0 * (attempt + 1))
                            conn = _connect(host_idx)
                            continue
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
    if retry_syms and (deadline is None or time.monotonic() + 10.0 < deadline):
        print(f"    ... Retrying {len(retry_syms)} transient failures gently...", flush=True)
        time.sleep(3.0)
        r_res, r_err = _run_worker(0, retry_syms, max(pace_sec, 0.14), False)
        for s, bars in r_res.items():
            results[s] = bars
            errors.pop(s, None)
        for s, msg in r_err.items():
            errors[s] = msg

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


def fetch_tw_official_universe() -> dict[str, Any]:
    """Fetch official TWSE + TPEx company sector/shares maps, daily quotes, and TWSE T86 flows."""
    errors: list[str] = []
    sector_map: dict[str, str] = {}
    shares_map: dict[str, float] = {}
    listing_map: dict[str, str] = {}

    # 1. Official TWSE & TPEx company sector, issued shares / paid-in capital & listing date
    try:
        twse_co = json.loads(
            http_get_bytes("https://openapi.twse.com.tw/v1/opendata/t187ap03_L").decode("utf-8")
        )
        for row in twse_co:
            code = str(row.get("公司代號", "")).strip()
            ind_code = str(row.get("產業別", "")).strip().zfill(2)
            if code:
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
    except Exception as exc:
        errors.append(f"twse_companies: {exc}")

    try:
        tpex_co = json.loads(
            http_get_bytes("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O").decode("utf-8")
        )
        for row in tpex_co:
            code = str(row.get("SecuritiesCompanyCode", "")).strip()
            ind_code = str(row.get("SecuritiesIndustryCode", "")).strip().zfill(2)
            if code:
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
    except Exception as exc:
        errors.append(f"tpex_companies: {exc}")

    # 2. Official TWSE STOCK_DAY_ALL (exact close, change, volume, actual NTD TradeValue)
    daily_rows: list[dict[str, Any]] = []
    seen_codes: set[str] = set()
    twse_date: str | None = None
    try:
        twse_day = json.loads(
            http_get_bytes("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL").decode("utf-8")
        )
        for row in twse_day:
            code = str(row.get("Code", "")).strip()
            if not _is_tw_common_stock(code) or code in seen_codes:
                continue
            close = _to_float(row.get("ClosingPrice"))
            if not close or close <= 0:
                continue
            seen_codes.add(code)
            chg = _to_float(row.get("Change")) or 0.0
            prev = close - chg
            chg_pct = round(100.0 * chg / prev, 2) if prev > 0 else 0.0
            vol = _to_float(row.get("TradeVolume")) or 0.0
            val = _to_float(row.get("TradeValue")) or (close * vol)
            d_iso = _roc_to_iso(row.get("Date", ""))
            twse_date = twse_date or d_iso
            mcap = round(shares_map[code] * close, 0) if code in shares_map else 0.0
            daily_rows.append(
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
    except Exception as exc:
        errors.append(f"twse_stock_day_all: {exc}")

    twse_count = sum(1 for r in daily_rows if r.get("board") == "TWSE")

    # 3. Official TPEx Daily Close Quotes (primary 5.2MB + lightweight official fallback 354KB)
    tpex_date: str | None = None
    tpex_source = "none"
    tpex_endpoints = [
        ("daily_close_quotes", "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes", 30, 3),
        ("mainboard_quotes_fallback", "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_quotes", 20, 3),
    ]
    tpex_rows_parsed: list[dict[str, Any]] = []
    for ep_name, ep_url, ep_timeout, ep_retries in tpex_endpoints:
        try:
            tpex_day = json.loads(
                http_get_bytes(ep_url, timeout=ep_timeout, retries=ep_retries).decode("utf-8")
            )
            if not isinstance(tpex_day, list):
                errors.append(f"tpex_{ep_name}: non-list payload")
                continue
            cand_rows: list[dict[str, Any]] = []
            cand_seen: set[str] = set()
            cand_date: str | None = None
            for row in tpex_day:
                if not isinstance(row, dict):
                    continue
                code = str(row.get("SecuritiesCompanyCode", "")).strip()
                if not _is_tw_common_stock(code) or code in seen_codes or code in cand_seen:
                    continue
                close = _to_float(row.get("Close"))
                if not close or close <= 0:
                    continue
                cand_seen.add(code)
                chg = _to_float(row.get("Change")) or 0.0
                prev = close - chg
                chg_pct = round(100.0 * chg / prev, 2) if prev > 0 else 0.0
                vol = _to_float(row.get("TradingShares")) or 0.0
                val = _to_float(row.get("TransactionAmount")) or (close * vol)
                d_iso = _roc_to_iso(row.get("Date", ""))
                cand_date = cand_date or d_iso
                mcap = round(shares_map[code] * close, 0) if code in shares_map else 0.0
                cand_rows.append(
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
            if len(cand_rows) >= 500:
                tpex_rows_parsed = cand_rows
                tpex_date = cand_date
                tpex_source = ep_name
                break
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
    try:
        t86 = json.loads(
            http_get_bytes(
                "https://www.twse.com.tw/rwd/zh/fund/T86?selectType=ALLBUT0999&response=json"
            ).decode("utf-8")
        )
        if t86.get("stat") == "OK":
            raw_d = str(t86.get("date", ""))
            t86_date = _roc_to_iso(raw_d)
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

    # 5. Official TPEx Index History (櫃買指數)
    tpex_idx_bars: list[dict[str, Any]] = []
    try:
        idx_raw = json.loads(
            http_get_bytes("https://www.tpex.org.tw/openapi/v1/tpex_index").decode("utf-8")
        )
        for row in idx_raw:
            d_iso = _roc_to_iso(row.get("Date", ""))
            c = _to_float(row.get("Close"))
            if not c:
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

    return {
        "sector_map": sector_map,
        "shares_map": shares_map,
        "listing_map": listing_map,
        "daily_rows": daily_rows,
        "official_eligible_count": len(daily_rows),
        "twse_count": twse_count,
        "tpex_count": tpex_count,
        "tpex_source": tpex_source,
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
