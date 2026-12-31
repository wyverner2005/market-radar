"""Market Radar V3 — Binance USDT-M Perpetual Futures Public API Fetcher.

Strict Universe Rules:
- ONLY Binance USDT-M Perpetual Futures (`contractType == "PERPETUAL"`, `quoteAsset == "USDT"`, `status == "TRADING"`).
- Never mixes Spot, USDC-M, COIN-M, or delivery futures.
- Closed-candle-only filtering (`close_time_ms < now_utc_ms`).
- Supports configurable `BINANCE_FAPI_BASE_URL` (and comma-separated fallbacks) to handle
  HTTP 451 geoblocking on GitHub Actions US runners transparently.
- Records structured, sanitized per-request HTTP diagnostics (status, Content-Type, byte length,
  classified error type) and distinguishes HTTP 451, 429, 418, 5xx, network failures,
  non-JSON/empty responses (such as HTTP 202 WAF challenges), and schema validation errors.
"""

from __future__ import annotations

import json
import os
import random
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any

DEFAULT_FAPI_BASES = [
    "https://fapi.binance.com",
    "https://fapi1.binance.com",
    "https://fapi2.binance.com",
    "https://fapi3.binance.com",
]

USER_AGENT = "MarketRadarV3/1.1 (Autonomous Quantitative Pipeline)"

ERROR_HTTP_451 = "HTTP_451_GEO_BLOCK"
ERROR_HTTP_429 = "HTTP_429_RATE_LIMIT"
ERROR_HTTP_418 = "HTTP_418_IP_BAN"
ERROR_HTTP_5XX = "HTTP_5XX_UPSTREAM"
ERROR_HTTP_4XX = "HTTP_4XX_CLIENT"
ERROR_NON_JSON_OR_EMPTY = "NON_JSON_OR_EMPTY_BODY"
ERROR_NETWORK_OR_TIMEOUT = "NETWORK_OR_TIMEOUT"
ERROR_SCHEMA_VALIDATION = "SCHEMA_VALIDATION_ERROR"

_SECRET_PATTERN = re.compile(
    r"(?i)(api[_-]?key|secret|token|authorization|cookie|sessionid|password)\s*[:=]\s*[^\s,;\"']+"
)


def _mask_endpoint(base_url: str) -> str:
    """Return scheme://host only so any secret path tokens in custom proxy URLs are never logged."""
    try:
        parsed = urllib.parse.urlparse(base_url)
        if parsed.scheme and parsed.netloc:
            # Mask userinfo if ever present
            host = parsed.netloc.split("@")[-1]
            return f"{parsed.scheme}://{host}"
    except Exception:
        pass
    return "<masked-endpoint>"


def _sanitize_snippet(text: str, limit: int = 180) -> str:
    cleaned = _SECRET_PATTERN.sub(r"\1=<REDACTED>", text or "")
    cleaned = " ".join(cleaned.split())
    return cleaned[:limit]


class BinanceFapiError(RuntimeError):
    """Structured Binance FAPI error with sanitized diagnostics for manifest/alerting."""

    def __init__(
        self,
        message: str,
        *,
        error_type: str,
        endpoint: str,
        http_status: int | None = None,
        attempts: int = 0,
        geo_blocked: bool = False,
        diagnostics: list[dict[str, Any]] | None = None,
    ):
        super().__init__(message)
        self.error_type = error_type
        self.endpoint = endpoint
        self.http_status = http_status
        self.attempts = attempts
        self.geo_blocked = geo_blocked
        self.diagnostics = diagnostics or []


class BinanceFapiClient:
    """Thread-safe Binance Futures public REST client with structured HTTP diagnostics & backoff."""

    def __init__(self, base_urls: list[str] | None = None, timeout: int = 15, max_diag_records: int = 100):
        env_base = os.environ.get("BINANCE_FAPI_BASE_URL", "").strip()
        if base_urls:
            self.base_urls = [u.rstrip("/") for u in base_urls if u.strip()]
        elif env_base:
            extra = [u.strip().rstrip("/") for u in env_base.split(",") if u.strip()]
            self.base_urls = extra + [u for u in DEFAULT_FAPI_BASES if u not in extra]
        else:
            self.base_urls = list(DEFAULT_FAPI_BASES)
        self.timeout = timeout
        self._active_idx = 0
        self._lock = threading.Lock()
        self._blocked_451_urls: set[str] = set()
        self._non_json_urls: set[str] = set()
        self._last_weight_used = 0
        self._max_diag_records = max_diag_records
        self._diagnostics: list[dict[str, Any]] = []
        self._error_counts: Counter[str] = Counter()
        self._total_requests = 0
        self._total_successes = 0

    def active_base_url(self) -> str:
        with self._lock:
            return self.base_urls[self._active_idx]

    def active_base_host(self) -> str:
        return _mask_endpoint(self.active_base_url())

    def _record_diag(self, entry: dict[str, Any], is_success: bool = False) -> None:
        with self._lock:
            self._total_requests += 1
            if is_success:
                self._total_successes += 1
            elif entry.get("error_type"):
                self._error_counts[entry["error_type"]] += 1
            self._diagnostics.append(entry)
            if len(self._diagnostics) > self._max_diag_records:
                self._diagnostics = self._diagnostics[-self._max_diag_records:]

    def get_diagnostics_summary(self) -> dict[str, Any]:
        with self._lock:
            return {
                "configured_hosts": [_mask_endpoint(u) for u in self.base_urls],
                "active_host": _mask_endpoint(self.base_urls[self._active_idx]),
                "blocked_451_hosts": sorted(_mask_endpoint(u) for u in self._blocked_451_urls),
                "non_json_hosts": sorted(_mask_endpoint(u) for u in self._non_json_urls),
                "total_requests": self._total_requests,
                "total_successes": self._total_successes,
                "error_counts": dict(self._error_counts),
                "last_weight_used": self._last_weight_used,
                "recent_attempts": list(self._diagnostics[-12:]),
            }

    def _select_candidate(self, attempted: set[str]) -> str:
        """Prefer last known working endpoint, try every healthy endpoint before repeating."""
        with self._lock:
            ordered = self.base_urls[self._active_idx:] + self.base_urls[:self._active_idx]
            healthy = [u for u in ordered if u not in self._blocked_451_urls and u not in self._non_json_urls]
            candidates = healthy or [u for u in ordered if u not in self._blocked_451_urls] or ordered
            return next((u for u in candidates if u not in attempted), candidates[0])

    def _mark_active(self, base: str) -> None:
        with self._lock:
            if base in self.base_urls:
                self._active_idx = self.base_urls.index(base)

    def _backoff_sleep(self, attempt: int, base_delay: float = 0.8, max_delay: float = 30.0) -> None:
        delay = min(max_delay, base_delay * (2 ** attempt) + random.uniform(0.0, 0.35))
        time.sleep(delay)

    def get_json(self, path: str, params: dict[str, Any] | None = None, max_retries: int = 4) -> Any:
        qs = urllib.parse.urlencode(params or {})
        suffix = f"{path}?{qs}" if qs else path
        effective_retries = max(max_retries, len(self.base_urls))
        attempt_records: list[dict[str, Any]] = []
        last_err_type = ERROR_NETWORK_OR_TIMEOUT
        last_status: int | None = None
        last_detail = "unknown error"

        attempted: set[str] = set()
        for attempt in range(effective_retries):
            base = self._select_candidate(attempted)
            attempted.add(base)
            masked_host = _mask_endpoint(base)
            url = f"{base}{suffix}"
            req = urllib.request.Request(
                url,
                headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
            )
            t0 = time.monotonic()
            ts_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    status = int(getattr(resp, "status", 200))
                    content_type = (resp.headers.get("Content-Type") or "").strip()
                    body_bytes = resp.read()
                    body_len = len(body_bytes)
                    elapsed_ms = int((time.monotonic() - t0) * 1000)

                    w = resp.headers.get("X-MBX-USED-WEIGHT-1M")
                    if w and w.isdigit():
                        used = int(w)
                        self._last_weight_used = used
                        if used > 1900:
                            time.sleep(2.0)
                        elif used > 1500:
                            time.sleep(0.5)

                    # Guard against HTTP 202 / empty body / HTML WAF challenges (e.g. fapi1-3 returning 202 text/html 0 bytes)
                    text = body_bytes.decode("utf-8", errors="replace")
                    if status != 200 or body_len == 0 or ("json" not in content_type.lower() and not text.lstrip().startswith(("{", "["))):
                        err_type = ERROR_NON_JSON_OR_EMPTY
                        last_err_type = err_type
                        last_status = status
                        last_detail = (
                            f"HTTP {status}, Content-Type='{content_type or 'missing'}', "
                            f"bytes={body_len}, host={masked_host}"
                        )
                        rec = {
                            "timestamp_utc": ts_utc,
                            "host": masked_host,
                            "path": path,
                            "http_status": status,
                            "content_type": content_type,
                            "body_bytes": body_len,
                            "error_type": err_type,
                            "elapsed_ms": elapsed_ms,

                        }
                        attempt_records.append(rec)
                        self._record_diag(rec, is_success=False)
                        with self._lock:
                            self._non_json_urls.add(base)
                        if attempt + 1 < effective_retries:
                            self._backoff_sleep(attempt, base_delay=0.5)
                        continue

                    try:
                        parsed = json.loads(text)
                    except json.JSONDecodeError as jexc:
                        err_type = ERROR_NON_JSON_OR_EMPTY
                        last_err_type = err_type
                        last_status = status
                        last_detail = f"JSONDecodeError on {masked_host} (HTTP {status}, bytes={body_len}): {jexc}"
                        rec = {
                            "timestamp_utc": ts_utc,
                            "host": masked_host,
                            "path": path,
                            "http_status": status,
                            "content_type": content_type,
                            "body_bytes": body_len,
                            "error_type": err_type,
                            "elapsed_ms": elapsed_ms,

                        }
                        attempt_records.append(rec)
                        self._record_diag(rec, is_success=False)
                        with self._lock:
                            self._non_json_urls.add(base)
                        if attempt + 1 < effective_retries:
                            self._backoff_sleep(attempt, base_delay=0.5)
                        continue

                    self._mark_active(base)
                    self._record_diag(
                        {
                            "timestamp_utc": ts_utc,
                            "host": masked_host,
                            "path": path,
                            "http_status": status,
                            "content_type": content_type,
                            "body_bytes": body_len,
                            "error_type": None,
                            "elapsed_ms": elapsed_ms,
                        },
                        is_success=True,
                    )
                    return parsed

            except urllib.error.HTTPError as exc:
                elapsed_ms = int((time.monotonic() - t0) * 1000)
                code = int(exc.code)
                content_type = (exc.headers.get("Content-Type") or "").strip() if exc.headers else ""
                try:
                    err_bytes = exc.read() if hasattr(exc, "read") else b""
                except Exception:
                    err_bytes = b""
                err_text = err_bytes.decode("utf-8", errors="replace")

                if code == 451:
                    err_type = ERROR_HTTP_451
                    with self._lock:
                        self._blocked_451_urls.add(base)
                elif code == 429:
                    err_type = ERROR_HTTP_429
                elif code == 418:
                    err_type = ERROR_HTTP_418
                elif 500 <= code < 600:
                    err_type = ERROR_HTTP_5XX
                else:
                    err_type = ERROR_HTTP_4XX

                last_err_type = err_type
                last_status = code
                last_detail = (
                    f"{err_type} (HTTP {code}, Content-Type='{content_type or 'missing'}', "
                    f"bytes={len(err_bytes)}, host={masked_host})"
                )
                rec = {
                    "timestamp_utc": ts_utc,
                    "host": masked_host,
                    "path": path,
                    "http_status": code,
                    "content_type": content_type,
                    "body_bytes": len(err_bytes),
                    "error_type": err_type,
                    "elapsed_ms": elapsed_ms,

                }
                attempt_records.append(rec)
                self._record_diag(rec, is_success=False)

                if code == 451:
                    continue
                if code in (418, 429):
                    retry_after = exc.headers.get("Retry-After") if exc.headers else None
                    wait_s = float(retry_after) if (retry_after and retry_after.isdigit()) else min(30.0, 2.5 * (2 ** attempt))
                    time.sleep(min(wait_s, 30.0))
                    continue
                if 500 <= code < 600:
                    if attempt + 1 < effective_retries:
                        self._backoff_sleep(attempt, base_delay=1.0)
                    continue

                raise BinanceFapiError(
                    f"Binance FAPI non-retryable error ({path}): {last_detail}",
                    error_type=err_type,
                    endpoint=path,
                    http_status=code,
                    attempts=len(attempt_records),
                    geo_blocked=bool(self._blocked_451_urls),
                    diagnostics=attempt_records,
                ) from exc

            except Exception as exc:
                elapsed_ms = int((time.monotonic() - t0) * 1000)
                err_type = ERROR_NETWORK_OR_TIMEOUT
                last_err_type = err_type
                last_status = None
                last_detail = f"{type(exc).__name__} on {masked_host}"
                rec = {
                    "timestamp_utc": ts_utc,
                    "host": masked_host,
                    "path": path,
                    "http_status": None,
                    "content_type": "",
                    "body_bytes": 0,
                    "error_type": err_type,
                    "elapsed_ms": elapsed_ms,

                }
                attempt_records.append(rec)
                self._record_diag(rec, is_success=False)
                if attempt + 1 < effective_retries:
                    self._backoff_sleep(attempt, base_delay=0.8)

        # If any attempt hit HTTP 451 (e.g., primary fapi.binance.com geo-blocked while fallbacks returned 202 empty),
        # surface HTTP_451_GEO_BLOCK as the primary root cause so callers never misdiagnose geo-restriction.
        geo_blocked = any(r.get("error_type") == ERROR_HTTP_451 for r in attempt_records)
        primary_error_type = ERROR_HTTP_451 if geo_blocked else last_err_type
        summary_parts = [
            f"{r['host']}->{r['error_type']}(status={r['http_status']},bytes={r['body_bytes']})"
            for r in attempt_records
        ]
        raise BinanceFapiError(
            f"Binance FAPI request failed after {len(attempt_records)} attempts ({path}) "
            f"[{primary_error_type}]: {'; '.join(summary_parts)}",
            error_type=primary_error_type,
            endpoint=path,
            http_status=451 if geo_blocked else last_status,
            attempts=len(attempt_records),
            geo_blocked=geo_blocked,
            diagnostics=attempt_records,
        )


def fetch_usdt_perpetual_universe(client: BinanceFapiClient) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch active Binance USDT-M Perpetual contracts ONLY."""
    info = client.get_json("/fapi/v1/exchangeInfo")
    if not isinstance(info, dict) or not isinstance(info.get("symbols"), list):
        raise BinanceFapiError(
            "Binance FAPI /fapi/v1/exchangeInfo returned unexpected schema (missing 'symbols' list).",
            error_type=ERROR_SCHEMA_VALIDATION,
            endpoint="/fapi/v1/exchangeInfo",
            http_status=200,
        )

    all_syms = info.get("symbols", [])
    perps: list[dict[str, Any]] = []
    excluded_counts = {"non_perpetual": 0, "non_usdt": 0, "not_trading": 0}

    for s in all_syms:
        if not isinstance(s, dict):
            continue
        if s.get("contractType") != "PERPETUAL":
            excluded_counts["non_perpetual"] += 1
            continue
        if s.get("quoteAsset") != "USDT":
            excluded_counts["non_usdt"] += 1
            continue
        if s.get("status") != "TRADING":
            excluded_counts["not_trading"] += 1
            continue
        sym = s.get("symbol")
        if not sym:
            continue
        perps.append(
            {
                "symbol": sym,
                "baseAsset": s.get("baseAsset", sym.replace("USDT", "")),
                "quoteAsset": "USDT",
                "contractType": "PERPETUAL",
                "status": "TRADING",
                "onboardDate": s.get("onboardDate"),
                "pricePrecision": s.get("pricePrecision", 4),
                "quantityPrecision": s.get("quantityPrecision", 2),
            }
        )

    if len({s["symbol"] for s in perps}) != len(perps):
        raise BinanceFapiError("Duplicate official contract symbol",error_type=ERROR_SCHEMA_VALIDATION,endpoint="/fapi/v1/exchangeInfo",http_status=200)
    if len(perps) < 100:
        raise BinanceFapiError(
            f"Binance FAPI /fapi/v1/exchangeInfo returned abnormally low USDT perpetual count ({len(perps)} < 100).",
            error_type=ERROR_SCHEMA_VALIDATION,
            endpoint="/fapi/v1/exchangeInfo",
            http_status=200,
        )

    perps.sort(key=lambda x: x["symbol"])
    meta = {
        "exchange_total_listed": len(all_syms),
        "usdt_perpetual_trading": len(perps),
        "excluded": excluded_counts,
        "server_time_ms": info.get("serverTime"),
        "base_url_used": client.active_base_host(),
    }
    return perps, meta


def fetch_24h_tickers_and_funding(client: BinanceFapiClient, valid_symbols: set[str]) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Fetch 24H ticker stats + mark price / funding rate in 2 bulk calls."""
    tickers_raw = client.get_json("/fapi/v1/ticker/24hr")
    if not isinstance(tickers_raw, list):
        raise BinanceFapiError(
            "Binance FAPI /fapi/v1/ticker/24hr returned non-list payload.",
            error_type=ERROR_SCHEMA_VALIDATION,
            endpoint="/fapi/v1/ticker/24hr",
            http_status=200,
        )
    tickers: dict[str, dict[str, Any]] = {}
    for row in tickers_raw:
        if not isinstance(row, dict):
            continue
        sym = row.get("symbol")
        if sym in valid_symbols:
            tickers[sym] = {
                "last_price": float(row.get("lastPrice") or 0.0),
                "price_chg_24h_pct": float(row.get("priceChangePercent") or 0.0),
                "volume_24h": float(row.get("volume") or 0.0),
                "quote_vol_24h": float(row.get("quoteVolume") or 0.0),
                "high_24h": float(row.get("highPrice") or 0.0),
                "low_24h": float(row.get("lowPrice") or 0.0),
                "trade_count_24h": int(row.get("count") or 0),
            }

    prem_raw = client.get_json("/fapi/v1/premiumIndex")
    if not isinstance(prem_raw, list):
        raise BinanceFapiError(
            "Binance FAPI /fapi/v1/premiumIndex returned non-list payload.",
            error_type=ERROR_SCHEMA_VALIDATION,
            endpoint="/fapi/v1/premiumIndex",
            http_status=200,
        )
    funding: dict[str, dict[str, Any]] = {}
    for row in prem_raw:
        if not isinstance(row, dict):
            continue
        sym = row.get("symbol")
        if sym in valid_symbols:
            funding[sym] = {
                "mark_price": float(row.get("markPrice") or 0.0),
                "index_price": float(row.get("indexPrice") or 0.0),
                "funding_rate": float(row.get("lastFundingRate") or 0.0),
                "next_funding_ms": int(row.get("nextFundingTime") or 0),
            }
    return tickers, funding


def _parse_closed_klines(raw_rows: list[list[Any]], now_utc_ms: int) -> list[dict[str, Any]]:
    """Convert Binance kline array to dicts, STRICTLY keeping only closed candles."""
    if not isinstance(raw_rows, list):
        raise BinanceFapiError(
            "Binance FAPI /fapi/v1/klines returned non-list payload.",
            error_type=ERROR_SCHEMA_VALIDATION,
            endpoint="/fapi/v1/klines",
            http_status=200,
        )
    bars: list[dict[str, Any]] = []
    for k in raw_rows:
        if not isinstance(k, (list, tuple)) or len(k) < 8:
            continue
        open_ms = int(k[0])
        close_ms = int(k[6])
        # Strict closed-candle rule: candle close timestamp must be in the past
        if close_ms >= now_utc_ms:
            continue
        o, h, l, c = float(k[1]), float(k[2]), float(k[3]), float(k[4])
        if c <= 0 or h <= 0 or l <= 0:
            continue
        bars.append(
            {
                "open_time_ms": open_ms,
                "close_time_ms": close_ms,
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": float(k[5]),
                "quote_volume": float(k[7]),
            }
        )
    return bars


INTERVAL_MS: dict[str, int] = {
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}


def fetch_klines_incremental_batch(
    client: BinanceFapiClient,
    symbols: list[str],
    interval: str,
    latest_open_ms_map: dict[str, int],
    full_limit: int = 200,
    inc_limit: int = 24,
    max_workers: int = 10,
) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    """Fetch closed klines incrementally across all USDT perpetuals with automatic outage catch-up."""
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000) - 2000  # 2s safety buffer
    step_ms = INTERVAL_MS.get(interval, 14_400_000)
    results: dict[str, list[dict[str, Any]]] = {}
    errors: list[str] = []

    def _fetch_one(sym: str) -> tuple[str, list[dict[str, Any]] | None, str | None]:
        params: dict[str, Any] = {"symbol": sym, "interval": interval}
        last_ot = latest_open_ms_map.get(sym, 0)
        if last_ot > 0:
            missing_bars = max(0, int((now_ms - last_ot) // step_ms)) + 2
            if missing_bars <= full_limit:
                params["startTime"] = last_ot
                params["limit"] = min(max(inc_limit, missing_bars), 500)
            else:
                # Cache lag exceeds rolling window (e.g. post-outage recovery): fetch latest full_limit bars directly
                params["limit"] = full_limit
        else:
            params["limit"] = full_limit
        try:
            raw = client.get_json("/fapi/v1/klines", params=params)
            return sym, _parse_closed_klines(raw, now_ms), None
        except Exception as exc:
            return sym, None, f"{sym}({interval}): {exc}"

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = [pool.submit(_fetch_one, s) for s in symbols]
        for fut in as_completed(futs):
            sym, bars, err = fut.result()
            if err:
                errors.append(err)
            elif bars:
                results[sym] = bars

    return results, errors


def fetch_open_interest_batch(
    client: BinanceFapiClient,
    symbols: list[str],
    mark_prices: dict[str, float],
    max_workers: int = 10,
) -> tuple[dict[str, dict[str, float]], list[str]]:
    """Fetch current Open Interest for symbols (weight=1/call)."""
    out: dict[str, dict[str, float]] = {}
    errors: list[str] = []

    def _one(sym: str) -> tuple[str, dict[str, float] | None, str | None]:
        try:
            data = client.get_json("/fapi/v1/openInterest", params={"symbol": sym})
            if not isinstance(data, dict):
                return sym, None, f"{sym}(OI): non-dict response"
            oi_qty = float(data.get("openInterest") or 0.0)
            px = mark_prices.get(sym, 0.0)
            return sym, {"oi_qty": oi_qty, "oi_usdt": round(oi_qty * px, 2)}, None
        except Exception as exc:
            return sym, None, f"{sym}(OI): {exc}"

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = [pool.submit(_one, s) for s in symbols]
        for fut in as_completed(futs):
            sym, val, err = fut.result()
            if err:
                errors.append(err)
            elif val:
                out[sym] = val
    return out, errors


def fetch_oi_hist_4h_batch(
    client: BinanceFapiClient,
    symbols: list[str],
    max_workers: int = 8,
) -> dict[str, dict[str, float | None]]:
    """Bootstrap 4H and 24H OI percentage changes from Binance openInterestHist for top symbols."""
    out: dict[str, dict[str, float | None]] = {}

    def _one(sym: str) -> tuple[str, dict[str, float | None] | None]:
        try:
            rows = client.get_json(
                "/futures/data/openInterestHist",
                params={"symbol": sym, "period": "4h", "limit": 8},
                max_retries=2,
            )
            if not isinstance(rows, list) or len(rows) < 2:
                return sym, None
            vals = [float(r.get("sumOpenInterestValue") or 0.0) for r in rows if isinstance(r, dict)]
            if len(vals) < 2:
                return sym, None
            cur = vals[-1]
            if cur <= 0:
                return sym, None
            prev_4h = vals[-2] if len(vals) >= 2 and vals[-2] > 0 else None
            prev_24h = vals[-7] if len(vals) >= 7 and vals[-7] > 0 else (vals[0] if vals[0] > 0 else None)
            chg_4h = round((cur / prev_4h - 1.0) * 100.0, 2) if prev_4h else None
            chg_24h = round((cur / prev_24h - 1.0) * 100.0, 2) if prev_24h else None
            return sym, {"oi_chg_4h_pct": chg_4h, "oi_chg_24h_pct": chg_24h}
        except Exception:
            return sym, None

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = [pool.submit(_one, s) for s in symbols]
        for fut in as_completed(futs):
            sym, val = fut.result()
            if val:
                out[sym] = val
    return out
