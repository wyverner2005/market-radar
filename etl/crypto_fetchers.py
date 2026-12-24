"""Market Radar V3 — Binance USDT-M Perpetual Futures Public API Fetcher.

Strict Universe Rules:
- ONLY Binance USDT-M Perpetual Futures (`contractType == "PERPETUAL"`, `quoteAsset == "USDT"`, `status == "TRADING"`).
- Never mixes Spot, USDC-M, COIN-M, or delivery futures.
- Closed-candle-only filtering (`close_time_ms < now_utc_ms`).
- Supports configurable `BINANCE_FAPI_BASE_URL` (and comma-separated fallbacks) to handle
  HTTP 451 geoblocking on GitHub Actions US runners transparently.
"""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any

DEFAULT_FAPI_BASES = [
    "https://fapi.binance.com",
    "https://fapi1.binance.com",
    "https://fapi2.binance.com",
    "https://fapi3.binance.com",
]

USER_AGENT = "MarketRadarV3/1.0 (Autonomous Quantitative Pipeline)"


class BinanceFapiClient:
    """Thread-safe Binance Futures public REST client with rate-limit backoff & 451 fallback."""

    def __init__(self, base_urls: list[str] | None = None, timeout: int = 15):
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
        self._last_weight_used = 0

    def active_base_url(self) -> str:
        with self._lock:
            return self.base_urls[self._active_idx]

    def get_json(self, path: str, params: dict[str, Any] | None = None, max_retries: int = 4) -> Any:
        qs = urllib.parse.urlencode(params or {})
        suffix = f"{path}?{qs}" if qs else path
        last_err: Exception | None = None

        for attempt in range(max_retries):
            with self._lock:
                candidates = [u for u in self.base_urls if u not in self._blocked_451_urls]
                if not candidates:
                    candidates = list(self.base_urls)
                base = candidates[min(attempt, len(candidates) - 1)]

            url = f"{base}{suffix}"
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    w = resp.headers.get("X-MBX-USED-WEIGHT-1M")
                    if w and w.isdigit():
                        used = int(w)
                        self._last_weight_used = used
                        if used > 1900:
                            time.sleep(2.0)
                        elif used > 1500:
                            time.sleep(0.5)
                    raw = resp.read().decode("utf-8")
                    return json.loads(raw)
            except urllib.error.HTTPError as exc:
                last_err = exc
                code = exc.code
                if code == 451:
                    with self._lock:
                        self._blocked_451_urls.add(base)
                    continue
                if code in (418, 429):
                    retry_after = exc.headers.get("Retry-After")
                    wait_s = float(retry_after) if (retry_after and retry_after.isdigit()) else (2.5 * (attempt + 1))
                    time.sleep(min(wait_s, 30.0))
                    continue
                if 500 <= code < 600:
                    time.sleep(1.0 * (attempt + 1))
                    continue
                raise
            except Exception as exc:
                last_err = exc
                time.sleep(0.8 * (attempt + 1))

        raise RuntimeError(f"Binance FAPI request failed after {max_retries} attempts ({suffix}): {last_err}")


def fetch_usdt_perpetual_universe(client: BinanceFapiClient) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch active Binance USDT-M Perpetual contracts ONLY."""
    info = client.get_json("/fapi/v1/exchangeInfo")
    all_syms = info.get("symbols", [])
    perps: list[dict[str, Any]] = []
    excluded_counts = {"non_perpetual": 0, "non_usdt": 0, "not_trading": 0}

    for s in all_syms:
        if s.get("contractType") != "PERPETUAL":
            excluded_counts["non_perpetual"] += 1
            continue
        if s.get("quoteAsset") != "USDT":
            excluded_counts["non_usdt"] += 1
            continue
        if s.get("status") != "TRADING":
            excluded_counts["not_trading"] += 1
            continue
        perps.append(
            {
                "symbol": s["symbol"],
                "baseAsset": s.get("baseAsset", s["symbol"].replace("USDT", "")),
                "quoteAsset": "USDT",
                "contractType": "PERPETUAL",
                "status": "TRADING",
                "onboardDate": s.get("onboardDate"),
                "pricePrecision": s.get("pricePrecision", 4),
                "quantityPrecision": s.get("quantityPrecision", 2),
            }
        )

    perps.sort(key=lambda x: x["symbol"])
    meta = {
        "exchange_total_listed": len(all_syms),
        "usdt_perpetual_trading": len(perps),
        "excluded": excluded_counts,
        "server_time_ms": info.get("serverTime"),
        "base_url_used": client.active_base_url(),
    }
    return perps, meta


def fetch_24h_tickers_and_funding(client: BinanceFapiClient, valid_symbols: set[str]) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Fetch 24H ticker stats + mark price / funding rate in 2 bulk calls."""
    tickers_raw = client.get_json("/fapi/v1/ticker/24hr")
    tickers: dict[str, dict[str, Any]] = {}
    for row in tickers_raw:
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
    funding: dict[str, dict[str, Any]] = {}
    for row in prem_raw:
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
    bars: list[dict[str, Any]] = []
    for k in raw_rows:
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


def fetch_klines_incremental_batch(
    client: BinanceFapiClient,
    symbols: list[str],
    interval: str,
    latest_open_ms_map: dict[str, int],
    full_limit: int = 200,
    inc_limit: int = 24,
    max_workers: int = 10,
) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    """Fetch closed klines incrementally across all USDT perpetuals with concurrency control."""
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000) - 2000  # 2s safety buffer
    results: dict[str, list[dict[str, Any]]] = {}
    errors: list[str] = []

    def _fetch_one(sym: str) -> tuple[str, list[dict[str, Any]] | None, str | None]:
        params: dict[str, Any] = {"symbol": sym, "interval": interval}
        if sym in latest_open_ms_map and latest_open_ms_map[sym] > 0:
            params["startTime"] = latest_open_ms_map[sym]
            params["limit"] = inc_limit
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
            if not rows or len(rows) < 2:
                return sym, None
            vals = [float(r.get("sumOpenInterestValue") or 0.0) for r in rows]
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
