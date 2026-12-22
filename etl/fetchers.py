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
import io
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any

from .config import TW_INDUSTRY_CODE_MAP

UA_POOL = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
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
        if c is None or c <= 0:
            continue
        o = opens[i] if i < len(opens) and opens[i] is not None else c
        h = highs[i] if i < len(highs) and highs[i] is not None else max(o, c)
        l = lows[i] if i < len(lows) and lows[i] is not None else min(o, c)
        v = vols[i] if i < len(vols) and vols[i] is not None else 0.0
        ac = adj_list[i] if i < len(adj_list) and adj_list[i] is not None else c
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
                    "volume": float(v),
                    "turnover": round(float(c) * float(v), 2),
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
                    "v": round(float(v), 1),
                }
            )
    return bars, meta


def fetch_yahoo_batch(
    symbols: list[str],
    interval: str = "1d",
    range_map: dict[str, str] | None = None,
    default_range: str = "2y",
    max_workers: int = 4,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]:
    """Fetch multiple Yahoo symbols with polite rate pacing to avoid HTTP 429."""
    results: dict[str, list[dict[str, Any]]] = {}
    errors: dict[str, str] = {}
    rmap = range_map or {}

    def _task(idx_sym: tuple[int, str]) -> tuple[str, list[dict[str, Any]]]:
        i, sym = idx_sym
        time.sleep(0.15)
        bars, _ = fetch_yahoo_chart(
            sym,
            interval=interval,
            range_str=rmap.get(sym, default_range),
            host_idx=i,
        )
        return sym, bars

    with ThreadPoolExecutor(max_workers=min(max_workers, 4)) as pool:
        futs = {pool.submit(_task, (i, s)): s for i, s in enumerate(symbols)}
        for fut in as_completed(futs):
            sym = futs[fut]
            try:
                _, bars = fut.result()
                if bars:
                    results[sym] = bars
                else:
                    errors[sym] = "empty_series"
            except Exception as exc:
                errors[sym] = f"{type(exc).__name__}: {exc}"
    return results, errors


def fetch_tw_official_universe() -> dict[str, Any]:
    """Fetch official TWSE + TPEx company sector maps, daily quotes, and TWSE T86 flows."""
    errors: list[str] = []
    sector_map: dict[str, str] = {}

    # 1. Official TWSE & TPEx company sector classifications
    try:
        twse_co = json.loads(
            http_get_bytes("https://openapi.twse.com.tw/v1/opendata/t187ap03_L").decode("utf-8")
        )
        for row in twse_co:
            code = str(row.get("公司代號", "")).strip()
            ind_code = str(row.get("產業別", "")).strip().zfill(2)
            if code:
                sector_map[code] = TW_INDUSTRY_CODE_MAP.get(ind_code, "其他")
    except Exception as exc:
        errors.append(f"twse_companies: {exc}")

    try:
        tpex_co = json.loads(
            http_get_bytes("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O").decode("utf-8")
        )
        for row in tpex_co:
            code = str(row.get("SecuritiesCompanyCode", "")).strip()
            ind_code = str(row.get("SecuritiesIndustryCode", "")).strip().zfill(2)
            if code and code not in sector_map:
                sector_map[code] = TW_INDUSTRY_CODE_MAP.get(ind_code, "其他")
    except Exception as exc:
        errors.append(f"tpex_companies: {exc}")

    # 2. Official TWSE STOCK_DAY_ALL (exact close, change, volume, actual NTD TradeValue)
    daily_rows: list[dict[str, Any]] = []
    twse_date: str | None = None
    try:
        twse_day = json.loads(
            http_get_bytes("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL").decode("utf-8")
        )
        for row in twse_day:
            code = str(row.get("Code", "")).strip()
            # Filter to standard 4-digit common stocks (exclude ETFs starting with 00, warrants, TDRs)
            if not (len(code) == 4 and code.isdigit() and not code.startswith("00")):
                continue
            close = _to_float(row.get("ClosingPrice"))
            if not close or close <= 0:
                continue
            chg = _to_float(row.get("Change")) or 0.0
            prev = close - chg
            chg_pct = round(100.0 * chg / prev, 2) if prev > 0 else 0.0
            vol = _to_float(row.get("TradeVolume")) or 0.0
            val = _to_float(row.get("TradeValue")) or (close * vol)
            d_iso = _roc_to_iso(row.get("Date", ""))
            twse_date = twse_date or d_iso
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
                }
            )
    except Exception as exc:
        errors.append(f"twse_stock_day_all: {exc}")

    # 3. Official TPEx Daily Close Quotes
    tpex_date: str | None = None
    try:
        tpex_day = json.loads(
            http_get_bytes("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes").decode("utf-8")
        )
        for row in tpex_day:
            code = str(row.get("SecuritiesCompanyCode", "")).strip()
            if not (len(code) == 4 and code.isdigit() and not code.startswith("00")):
                continue
            close = _to_float(row.get("Close"))
            if not close or close <= 0:
                continue
            chg = _to_float(row.get("Change")) or 0.0
            prev = close - chg
            chg_pct = round(100.0 * chg / prev, 2) if prev > 0 else 0.0
            vol = _to_float(row.get("TradingShares")) or 0.0
            val = _to_float(row.get("TransactionAmount")) or (close * vol)
            d_iso = _roc_to_iso(row.get("Date", ""))
            tpex_date = tpex_date or d_iso
            daily_rows.append(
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
                }
            )
    except Exception as exc:
        errors.append(f"tpex_daily: {exc}")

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
                if not (len(code) == 4 and code.isdigit() and not code.startswith("00")):
                    continue
                # Columns in TWSE T86: [0]=code, [1]=name, [4]=foreign_net, [10]=trust_net, [11]=dealer_net, [18]=total_net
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
        "daily_rows": daily_rows,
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
