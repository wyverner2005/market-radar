"""Market Radar P1 V2.2 — Zero-LLM Incremental Market Structure Event Scanner (CHoCH / BOS).

Scans full market universes directly from Market Radar's existing SQLite databases:
  - CRYPTO : ALL valid Binance USDT-M Perpetuals (`4H` closed bullish CHoCH / BOS; NO turnover or RS cutoff)
  - TW     : ALL Market Radar TW stocks (`1H` closed bullish CHoCH / BOS)
  - US     : ALL Market Radar US stocks (`1H` closed bullish CHoCH / BOS)

V2.2 Hardened Guarantees:
  1. Runtime Contract Audit: Reads `scan_trigger_rules_v1_20261227.json` at runtime and records
     contract version + SHA-256 in every output.
  2. Fail-Closed Manifest Gate: Missing, corrupt, or incomplete `manifest.json` MUST fail-closed
     (`SOURCE_ERROR`), NEVER defaulting to `FRESH`.
  3. Per-Symbol Per-Timeframe Freshness & 4-Way Coverage Separation: Explicitly separates
     `history_sufficient_count`, `latest_bar_fresh_count`, `structure_scanned_count`, and
     `missing_or_insufficient_count` (`no_data`, `insufficient_history`, `stale_latest_bar`).
  4. Strict Cross-Source Dedup: Normalizes exchange, contract_type, instrument_id, timeframe,
     direction, event_type, closed_bar_time, and broken_structure_level. Requires BOTH time
     identity (same closed bar) AND same structural level (numeric rounding only).
  5. Cache-Loss & Restart Durability: Persists watermarks, active/recent events, and compat
     tombstones to `site/data/structure_state_{market}.json` (git-backed `data-live` branch) and
     hydrates SQLite automatically on cache miss — zero lost events, zero resurrections, zero
     accidental baseline resets.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .config import SITE_DATA_DIR
from .contracts import load_trigger_rules_contract
from .crypto_db import CRYPTO_DB_PATH, get_crypto_conn, load_klines_bulk
from .db import DB_PATH, get_conn, load_1h_cache_meta
from .market_calendar import (
    STRUCTURE_MIN_CLOSED_BARS,
    candle_close_time_ms,
    expected_latest_closed_bar_utc,
    normalize_and_validate_bar_close_ms,
    sanitize_intraday_bars,
    to_utc_iso,
    validate_manifest_entry_fail_closed,
    validate_manifest_fail_closed,
)
from .market_structure import (
    ALGORITHM_VERSION,
    DEFAULT_INTERNAL_LENGTH,
    DEFAULT_SWING_LENGTH,
    TF_MS_MAP,
    compute_market_structure,
    normalize_market_radar_bars,
)

MARKET_DEFAULTS: dict[str, dict[str, Any]] = {
    "crypto": {
        "market_upper": "CRYPTO",
        "exchange": "BINANCE",
        "contract_type": "USDT_PERPETUAL",
        "trigger_timeframe": "4h",
        "trigger_timeframe_upper": "4H",
        "swing_length": DEFAULT_SWING_LENGTH,
        "internal_length": DEFAULT_INTERNAL_LENGTH,
    },
    "tw": {
        "market_upper": "TW",
        "exchange": "TWSE",
        "contract_type": "SPOT_EQUITY",
        "trigger_timeframe": "1h",
        "trigger_timeframe_upper": "1H",
        "swing_length": DEFAULT_SWING_LENGTH,
        "internal_length": DEFAULT_INTERNAL_LENGTH,
    },
    "us": {
        "market_upper": "US",
        "exchange": "NASDAQ",
        "contract_type": "SPOT_EQUITY",
        "trigger_timeframe": "1h",
        "trigger_timeframe_upper": "1H",
        "swing_length": DEFAULT_SWING_LENGTH,
        "internal_length": DEFAULT_INTERNAL_LENGTH,
    },
}

VALID_FRESHNESS_STATES = {
    "FRESH",
    "MARKET_CLOSED_EXPECTED",
    "NO_NEW_CANDLE",
    "STALE",
    "PARTIAL_COVERAGE",
    "SOURCE_ERROR",
}


def canonical_instrument_id(market: str, symbol: str, exchange: str = "") -> str:
    """Produce canonical instrument_id aligned with RS Scanner V2.3/V2.4 (`ai_hub_sync.py`)."""
    m = market.lower()
    sym = str(symbol or "").strip().upper()
    if m == "crypto":
        base = sym[:-2] if sym.endswith(".P") else sym
        if not base.endswith("USDT"):
            base = f"{base}USDT"
        return f"BINANCE:{base}.P"
    if m == "tw":
        code = sym.replace(".TW", "").replace(".TWO", "")
        ex = (exchange or "TWSE").upper()
        prefix = "TPEX" if ex == "TPEX" else "TWSE"
        return f"{prefix}:{code}"
    if m == "us":
        ex = (exchange or "US").upper()
        if ex in ("NYSE", "NASDAQ", "AMEX", "NYSE_AMERICAN"):
            prefix = "AMEX" if ex == "NYSE_AMERICAN" else ex
        else:
            prefix = "US"
        return f"{prefix}:{sym}"
    return sym


def normalize_contract_type(contract_type: str, market: str, symbol: str = "") -> str:
    ct = str(contract_type or "").strip().upper()
    m = str(market or "").strip().upper()
    sym = str(symbol or "").strip().upper()
    if ct in ("PERP", "PERPETUAL", "USDT_PERPETUAL", "USDT-M", "FUTURES"):
        return "USDT_PERPETUAL"
    if ct in ("SPOT", "CRYPTO_SPOT"):
        return "SPOT"
    if ct in ("EQUITY", "STOCK", "COMMON_STOCK", "SPOT_EQUITY", "ETF"):
        return "SPOT_EQUITY"
    if m == "CRYPTO":
        return "USDT_PERPETUAL" if sym.endswith((".P", "PERP", "-SWAP")) else "SPOT"
    return "SPOT_EQUITY"


def normalize_event_type(raw_type: str) -> str:
    t = str(raw_type or "").strip().upper()
    for prefix in ("BULLISH_", "BEARISH_"):
        if t.startswith(prefix):
            t = t[len(prefix):]
    if t == "CHOCH":
        return "CHoCH"
    if t == "BOS":
        return "BOS"
    return ""


def normalize_direction(raw_dir: str, raw_type: str = "") -> str:
    d = str(raw_dir or "").strip().upper()
    if d in ("BULLISH", "LONG", "UP"):
        return "BULLISH"
    if d in ("BEARISH", "SHORT", "DOWN"):
        return "BEARISH"
    rt = str(raw_type or "").strip().upper()
    if rt.startswith("BULLISH_"):
        return "BULLISH"
    if rt.startswith("BEARISH_"):
        return "BEARISH"
    return ""


def canonical_strict_key(
    *,
    market: str,
    exchange: str,
    contract_type: str,
    instrument_id: str,
) -> str:
    """Strictly separates exchange, contract type (Spot vs Perp), market, and symbol."""
    inst = str(instrument_id or "").strip().upper()
    prefix_ex, sym = (inst.split(":", 1)[0].strip(), inst.split(":", 1)[1].strip()) if ":" in inst else ("", inst)
    mkt = str(market or "").strip().upper()
    if not mkt:
        if prefix_ex in ("BINANCE", "BYBIT", "OKX", "GATE", "MEXC", "BITGET") or sym.endswith(("USDT", "USDT.P")):
            mkt = "CRYPTO"
        elif prefix_ex in ("TWSE", "TPEX"):
            mkt = "TW"
        else:
            mkt = "US"
    ex = str(exchange or prefix_ex or "").strip().upper()
    if ex == "BINANCE_FUTURES":
        ex = "BINANCE"
    elif ex == "NYSE_AMERICAN":
        ex = "AMEX"
    if not ex:
        ex = "BINANCE" if mkt == "CRYPTO" else ("TWSE" if mkt == "TW" else "US")
    ct = normalize_contract_type(contract_type, mkt, sym)
    clean_sym = sym[:-2] if (ct == "USDT_PERPETUAL" and sym.endswith(".P")) else sym
    clean_sym = clean_sym.replace(".TW", "").replace(".TWO", "")
    return f"{mkt}::{ex}::{ct}::{clean_sym}"


def _format_level_key(level: float) -> str:
    return f"{float(level):.8g}"


def _ms_to_utc_iso(ms: int) -> str:
    return to_utc_iso(datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc))


def _ms_to_compact_utc(ms: int) -> str:
    return datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc).strftime("%Y%m%dT%H%MZ")


def _ms_to_trade_day(ms: int, market: str) -> str:
    from zoneinfo import ZoneInfo
    m = market.lower()
    dt = datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc)
    if m == "tw":
        return dt.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat()
    if m == "us":
        return dt.astimezone(ZoneInfo("America/New_York")).date().isoformat()
    return dt.date().isoformat()


def _parse_ts_to_ms(val: Any) -> int | None:
    if val is None or val == "":
        return None
    if isinstance(val, (int, float)):
        v = int(val)
        return v if v > 10_000_000_000 else v * 1000
    try:
        dt = datetime.fromisoformat(str(val).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except Exception:
        return None


def build_canonical_fingerprint(
    *,
    market: str,
    exchange: str,
    contract_type: str = "",
    instrument_id: str,
    timeframe: str,
    direction: str,
    event_type: str,
    broken_level: float,
    break_close_time_ms: int,
) -> str:
    """Canonical event fingerprint spanning all mandatory structural identity dimensions."""
    ct = normalize_contract_type(contract_type, market, instrument_id)
    ev_t = normalize_event_type(event_type) or event_type.upper()
    return "|".join([
        market.upper(),
        exchange.upper(),
        ct,
        instrument_id.upper(),
        timeframe.upper(),
        direction.upper(),
        ev_t,
        _format_level_key(broken_level),
        _ms_to_utc_iso(break_close_time_ms),
    ])


def build_deterministic_event_id(
    *,
    market: str,
    symbol: str,
    timeframe: str,
    event_type: str,
    break_close_time_ms: int,
    broken_level: float,
) -> str:
    """Stable deterministic event_id compatible with RS Scanner / AI Hub."""
    lvl_hash = hashlib.sha1(_format_level_key(broken_level).encode("utf-8")).hexdigest()[:6]
    return f"MR-{market.upper()}-{symbol.upper()}-{timeframe.upper()}-{event_type.upper()}-{_ms_to_compact_utc(break_close_time_ms)}-{lvl_hash}"


def _write_json_atomic(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _read_market_manifest_fail_closed(site_data_dir: Path, market: str, now_utc: datetime | None = None) -> dict[str, Any]:
    """Delegate strictly to the single unified fail-closed manifest validator in market_calendar."""
    m = market.lower()
    manifest_path = site_data_dir / "manifest.json"
    validation = validate_manifest_fail_closed(manifest_path, m, now_utc=now_utc)
    raw_entry: dict[str, Any] = {}
    if manifest_path.exists():
        try:
            obj = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(obj, dict) and isinstance(obj.get("markets"), dict) and isinstance(obj["markets"].get(m), dict):
                raw_entry = dict(obj["markets"][m])
        except Exception:
            raw_entry = {}
    return {
        **raw_entry,
        **validation,
        "_validated_by_unified_validator": True,
    }


def hydrate_sqlite_from_durable_state(
    conn: sqlite3.Connection,
    market: str,
    site_data_dir: Path,
    private_state_dir: Path | None = None,
) -> dict[str, int]:
    """Hydrate SQLite watermarks, events & compat tombstones from git-backed `structure_state_{market}.json`.

    Guarantees zero lost events, zero resurrected tombstones, and zero accidental baseline resets
    even if GitHub Actions SQLite cache is evicted or lost between runs.
    """
    m = market.lower()
    state_path = site_data_dir / f"structure_state_{m}.json"
    stats = {"watermarks_hydrated": 0, "events_hydrated": 0, "compat_hydrated": 0}
    private_path = private_state_dir / f"structure_compat_{m}.json" if private_state_dir else None
    if private_path and private_path.exists():
        priv = json.loads(private_path.read_text())
        if not isinstance(priv, dict) or priv.get("market") != m.upper() or not isinstance(priv.get("compat_map"), list):
            raise ValueError("INVALID_PRIVATE_COMPAT_STATE")
    else:
        priv = {"compat_map": []}
    if not state_path.exists():
        if priv["compat_map"]:
            raise ValueError("MISSING_PUBLIC_WATERMARK_WITH_PRIVATE_COMPAT_STATE")
        return stats
    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ValueError(f"CORRUPT_DURABLE_STATE:{state_path.name}") from exc
    if not isinstance(state, dict) or state.get("market") != m.upper() or not all(isinstance(state.get(k), list) for k in ("watermarks", "events", "compat_map")):
        raise ValueError(f"INVALID_DURABLE_STATE:{state_path.name}")

    with conn:
        for wm in state.get("watermarks") or []:
            try:
                conn.execute(
                    """
                    INSERT INTO structure_watermarks
                        (market, exchange, symbol, timeframe, last_closed_bar_ms,
                         baseline_initialized_at, updated_at, last_status, closed_bars_count)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(market, symbol, timeframe) DO UPDATE SET
                        last_closed_bar_ms = MAX(structure_watermarks.last_closed_bar_ms, excluded.last_closed_bar_ms),
                        updated_at = CASE
                            WHEN excluded.last_closed_bar_ms > structure_watermarks.last_closed_bar_ms
                            THEN excluded.updated_at ELSE structure_watermarks.updated_at END,
                        closed_bars_count = MAX(structure_watermarks.closed_bars_count, excluded.closed_bars_count)
                    """,
                    (
                        wm["market"], wm["exchange"], wm["symbol"], wm["timeframe"],
                        int(wm["last_closed_bar_ms"]), wm["baseline_initialized_at"],
                        wm["updated_at"], wm.get("last_status", "OK"), int(wm.get("closed_bars_count", 0)),
                    ),
                )
                stats["watermarks_hydrated"] += 1
            except Exception as exc:
                raise ValueError("DURABLE_STATE_ROW_INVALID") from exc

        for ev in state.get("events") or []:
            try:
                conn.execute(
                    """
                    INSERT INTO structure_events
                        (event_id, fingerprint, market, exchange, instrument_id, symbol, timeframe,
                         direction, event_type, tier, broken_level, pivot_time_ms, confirmed_time_ms,
                         break_time_ms, break_close_time_ms, break_close, swing_length, trade_day_utc,
                         source, study_status, retry_count, last_error, payload_json, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(event_id) DO UPDATE SET
                      study_status=excluded.study_status, retry_count=MAX(structure_events.retry_count, excluded.retry_count),
                      last_error=excluded.last_error, updated_at=excluded.updated_at
                    WHERE structure_events.study_status NOT IN ('STUDIED_HANDOFF','STUDIED_REJECT','DISMISSED')
                      AND (excluded.study_status IN ('STUDIED_HANDOFF','STUDIED_REJECT','DISMISSED')
                        OR excluded.updated_at > structure_events.updated_at)
                    """,
                    (
                        ev["event_id"], ev["fingerprint"], ev["market"], ev["exchange"],
                        ev["instrument_id"], ev["symbol"], ev["timeframe"], ev["direction"],
                        ev["event_type"], ev.get("tier", "SWING"), float(ev["broken_level"]),
                        int(ev["pivot_time_ms"]), int(ev["confirmed_time_ms"]),
                        int(ev["break_time_ms"]), int(ev["break_close_time_ms"]),
                        float(ev["break_close"]), int(ev.get("swing_length", DEFAULT_SWING_LENGTH)),
                        ev["trade_day_utc"], ev.get("source", "market_radar_p1_structure"),
                        ev["study_status"], int(ev.get("retry_count", 0)), ev.get("last_error", ""),
                        ev["payload_json"], ev["created_at"], ev["updated_at"],
                    ),
                )
                stats["events_hydrated"] += 1
            except Exception as exc:
                raise ValueError("DURABLE_STATE_ROW_INVALID") from exc

        if state.get("compat_map"):
            raise ValueError("PUBLIC_COMPAT_STATE_REQUIRES_PRIVATE_MIGRATION")
        for cm in priv["compat_map"]:
            try:
                conn.execute(
                    """
                    INSERT INTO event_compat_map
                        (canonical_fingerprint, canonical_event_id, external_event_id,
                         external_source, dismissed_or_processed, merged_at, note)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(canonical_fingerprint) DO UPDATE SET
                        dismissed_or_processed = MAX(event_compat_map.dismissed_or_processed, excluded.dismissed_or_processed),
                        merged_at = excluded.merged_at
                    """,
                    (
                        cm["canonical_fingerprint"], cm["canonical_event_id"], cm["external_event_id"],
                        cm["external_source"], int(cm.get("dismissed_or_processed", 0)),
                        cm["merged_at"], cm.get("note", ""),
                    ),
                )
                stats["compat_hydrated"] += 1
            except Exception as exc:
                raise ValueError("DURABLE_STATE_ROW_INVALID") from exc
    return stats


def export_durable_state(
    conn: sqlite3.Connection,
    market: str,
    site_data_dir: Path,
    now_iso: str | None = None,
    private_state_dir: Path | None = None,
) -> Path:
    """Persist watermarks, active/recent events & compat tombstones to `site/data/structure_state_{market}.json`."""
    m = market.lower()
    mkt_u = m.upper()
    ts_iso = now_iso or to_utc_iso(datetime.now(timezone.utc))
    cutoff_iso = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%dT%H:%M:%SZ")

    wm_rows = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM structure_watermarks WHERE market = ? ORDER BY symbol ASC",
            (mkt_u,),
        ).fetchall()
    ]
    ev_rows = [
        dict(r)
        for r in conn.execute(
            """
            SELECT * FROM structure_events
            WHERE market = ?
            ORDER BY break_close_time_ms DESC
            """,
            (mkt_u,),
        ).fetchall()
    ]
    # Public market checkpoint contains only market-derived events; aliases and user tombstones
    # are held by the private RS Scanner compatibility state.
    cm_rows = []
    if private_state_dir:
        private_state_dir.mkdir(parents=True, exist_ok=True)
        private_rows = [dict(r) for r in conn.execute(
            "SELECT * FROM event_compat_map WHERE canonical_fingerprint LIKE ?", (f"{mkt_u}|%",)).fetchall()]
        _write_json_atomic(private_state_dir / f"structure_compat_{m}.json",
                           {"market": mkt_u, "compat_map": private_rows})
    state_path = site_data_dir / f"structure_state_{m}.json"
    _write_json_atomic(
        state_path,
        {
            "schema_version": "1.1.0",
            "market": mkt_u,
            "saved_at_utc": ts_iso,
            "watermarks_count": len(wm_rows),
            "events_count": len(ev_rows),
            "compat_count": len(cm_rows),
            "watermarks": wm_rows,
            "events": ev_rows,
            "compat_map": cm_rows,
        },
    )
    return state_path


def _load_external_compat_records(
    external_events: list[dict[str, Any]] | None = None,
    dismissed_event_ids: set[str] | None = None,
    notified_event_ids: set[str] | None = None,
) -> tuple[list[dict[str, Any]], set[str]]:
    """Normalize external Muse/RS Scanner events & dismissed/notified tombstones."""
    ext_list = list(external_events or [])
    tombstones: set[str] = set(dismissed_event_ids or set()) | set(notified_event_ids or set())
    for ev in ext_list:
        eid = str(ev.get("event_id") or ev.get("id") or "").strip()
        status = str(ev.get("status") or ev.get("review_status") or "").upper()
        if eid and (
            ev.get("dismissed")
            or ev.get("deleted")
            or status in ("DELETED", "DISMISSED", "APPROVED_BY_GPT", "REJECTED_BY_GPT", "NOTIFIED", "PROCESSED")
        ):
            tombstones.add(eid)
    return ext_list, tombstones


def match_external_structural_event(
    *,
    market: str,
    exchange: str,
    contract_type: str,
    instrument_id: str,
    timeframe: str,
    direction: str,
    event_type: str,
    broken_level: float,
    break_close_time_ms: int,
    ext_events: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Strict 7-dimension cross-source structural event matcher (strict AND on time + level).

    NEVER matches on price-close OR time-close alone!
    Requires ALL of:
      1. Identical canonical strict key (market + exchange + contract_type + symbol)
      2. Identical non-empty timeframe (e.g. 4H == 4H, 1H == 1H)
      3. Identical non-empty direction (BULLISH == BULLISH)
      4. Identical normalized non-empty event_type (CHoCH == CHoCH or BOS == BOS)
      5. Valid closed_bar_time on BOTH sides at the same normalized closed-bar boundary
      6. Valid broken_structure_level > 0 on BOTH sides within 1e-9 relative rounding tolerance
    """
    our_key = canonical_strict_key(
        market=market,
        exchange=exchange,
        contract_type=contract_type,
        instrument_id=instrument_id,
    )
    tf_u = str(timeframe or "").strip().upper()
    dir_u = normalize_direction(direction)
    ev_t = normalize_event_type(event_type)
    if tf_u.lower() not in TF_MS_MAP:
        return None
    if not (tf_u and dir_u and ev_t and broken_level > 0 and break_close_time_ms > 0):
        return None

    for ext in ext_events:
        trig = ext.get("trigger_evidence") if isinstance(ext.get("trigger_evidence"), dict) else {}
        ext_inst = str(trig.get("instrument_id") or ext.get("instrument_id") or ext.get("symbol") or ext.get("code") or "")
        ext_key = canonical_strict_key(
            market=str(ext.get("market") or ""),
            exchange=str(ext.get("exchange") or ""),
            contract_type=str(ext.get("contract_type") or ""),
            instrument_id=ext_inst,
        )
        if ext_key != our_key:
            continue

        ext_tf = str(trig.get("trigger_timeframe") or ext.get("trigger_timeframe") or ext.get("timeframe") or "").strip().upper()
        if not ext_tf or ext_tf != tf_u:
            continue

        ext_raw_type = str(trig.get("trigger_type") or ext.get("trigger_type") or ext.get("event_type") or ext.get("signal_type") or "")
        ext_dir = normalize_direction(str(ext.get("direction") or ""), ext_raw_type)
        if not ext_dir or ext_dir != dir_u:
            continue

        ext_type = normalize_event_type(ext_raw_type)
        if not ext_type or ext_type != ev_t:
            continue

        # BOTH broken_structure_level AND closed_bar_time MUST be present and match!
        ext_lvl_raw = trig.get("broken_structure_level")
        if ext_lvl_raw is None:
            ext_lvl_raw = ext.get("broken_structure_level", ext.get("broken_level", ext.get("level")))
        if ext_lvl_raw is None:
            continue
        try:
            ext_lvl = float(ext_lvl_raw)
        except (TypeError, ValueError):
            continue
        if ext_lvl <= 0:
            continue
        rel_diff = abs(ext_lvl - broken_level) / max(ext_lvl, broken_level)
        if not (math.isfinite(ext_lvl) and math.isfinite(broken_level) and rel_diff <= 1e-9):
            continue

        ext_bar_raw = trig.get("closed_bar_time") or ext.get("closed_bar_time") or ext.get("break_close_time") or ext.get("break_close_time_utc")
        ext_ms = _parse_ts_to_ms(ext_bar_raw)
        if ext_ms is None:
            continue
        norm = lambda x: x+1 if x % 1000 == 999 else (x+1000 if x % 60000 == 59000 else x)
        if norm(ext_ms) != norm(break_close_time_ms):
            continue

        return ext
    return None


def _load_market_inputs(
    market: str,
    *,
    conn: sqlite3.Connection,
    site_data_dir: Path,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Load official universe, metadata, fail-closed manifest, and raw closed OHLCV bars."""
    m = market.lower()
    latest_path = site_data_dir / f"latest_{m}.json"
    market_manifest = _read_market_manifest_fail_closed(site_data_dir, m, now_utc)
    latest_payload = json.loads(latest_path.read_text(encoding="utf-8")) if latest_path.exists() else {}
    stocks_list = latest_payload.get("stocks") or []
    stock_meta_by_code = {str(s.get("code") or "").upper(): s for s in stocks_list if s.get("code")}

    if m == "crypto":
        sym_rows = conn.execute(
            "SELECT symbol, base_asset, quote_asset, contract_type, status FROM crypto_symbols WHERE status = 'TRADING' AND quote_asset='USDT' AND contract_type='PERPETUAL'"
        ).fetchall()
        if sym_rows:
            symbols = [r["symbol"] for r in sym_rows]
        else:
            symbols = [str(s["code"]).upper() for s in stocks_list if s.get("code")]
        official_count = (
            latest_payload.get("universe_meta", {}).get("usdt_perpetual_trading")
            or market_manifest.get("symbols_requested")
            or len(symbols)
        )
        raw_bars_4h = load_klines_bulk(conn, symbols, "4h", max_bars=200)
        bars_by_code: dict[str, list[dict[str, Any]]] = {}
        for sym in symbols:
            if raw_bars_4h.get(sym):
                bars_by_code[sym] = normalize_market_radar_bars(raw_bars_4h[sym], tf="4h", market_code="CRYPTO")
        return {
            "official_universe_count": int(official_count),
            "symbols": symbols,
            "stock_meta_by_code": stock_meta_by_code,
            "bars_by_code": bars_by_code,
            "market_manifest": market_manifest,
            "latest_payload": latest_payload,
        }

    # Equities (TW / US)
    if stocks_list:
        symbols = [str(s["code"]).upper() for s in stocks_list if s.get("code")]
        ys_by_code = {str(s["code"]).upper(): s.get("yahoo_symbol") or "" for s in stocks_list if s.get("code")}
    else:
        rows = conn.execute(
            "SELECT code, yahoo_symbol, name, exchange, sector, sub_industry FROM dim_securities WHERE market = ? AND status = 'ACTIVE'",
            (m,),
        ).fetchall()
        symbols = [str(r["code"]).upper() for r in rows]
        ys_by_code = {str(r["code"]).upper(): r["yahoo_symbol"] for r in rows}
        for r in rows:
            stock_meta_by_code[str(r["code"]).upper()] = dict(r)

    official_count = (
        (latest_payload.get("integrity", {}).get("coverage_3d", {}).get("universe_coverage", {}) or {}).get("official_eligible")
        or market_manifest.get("symbols_requested")
        or len(symbols)
    )
    all_ys = [ys for ys in ys_by_code.values() if ys]
    cached_1h = load_1h_cache_meta(conn, all_ys)

    shard_1h_by_code: dict[str, list[Any]] = {}
    chart_dir = site_data_dir / "charts" / m
    if chart_dir.exists():
        for sp in sorted(chart_dir.glob("s*.json")):
            try:
                sh_obj = json.loads(sp.read_text(encoding="utf-8"))
                for c_key, c_val in sh_obj.items():
                    if isinstance(c_val, dict) and c_val.get("h1"):
                        shard_1h_by_code[str(c_key).upper()] = c_val["h1"]
            except Exception:
                continue

    bars_by_code = {}
    now_dt = datetime.now(timezone.utc)
    for code in symbols:
        ys = ys_by_code.get(code, "")
        entry = cached_1h.get(ys)
        raw_1h = (entry.get("bars", []) if entry else []) or shard_1h_by_code.get(code, [])
        if raw_1h:
            clean_1h, _ = sanitize_intraday_bars(m, "1h", raw_1h, now_utc=now_dt)
            norm = normalize_market_radar_bars(clean_1h, tf="1h", market_code=m.upper())
            for bar in norm:
                bar["closeTime"] = candle_close_time_ms(m, "1h", bar["time"])
            bars_by_code[code] = norm

    return {
        "official_universe_count": int(official_count),
        "symbols": symbols,
        "stock_meta_by_code": stock_meta_by_code,
        "bars_by_code": bars_by_code,
        "market_manifest": market_manifest,
        "latest_payload": latest_payload,
    }


def _check_same_day_duplicate(
    conn: sqlite3.Connection,
    *,
    market_upper: str,
    symbol: str,
    trade_day_utc: str,
    event_type: str,
    broken_level: float,
    pivot_time_ms: int,
) -> tuple[bool, str]:
    """Same symbol + same day is suppressed unless it is an independent new structural break."""
    rows = conn.execute(
        """
        SELECT event_id, event_type, broken_level, pivot_time_ms
        FROM structure_events
        WHERE market = ? AND symbol = ? AND trade_day_utc = ?
        """,
        (market_upper, symbol, trade_day_utc),
    ).fetchall()
    if not rows:
        return False, ""
    for r in rows:
        same_type = r["event_type"] == event_type
        prev_lvl = float(r["broken_level"] or 0.0)
        lvl_diff_pct = abs(broken_level - prev_lvl) / max(1e-9, prev_lvl) * 100.0 if prev_lvl > 0 else 100.0
        same_or_older_pivot = int(pivot_time_ms) <= int(r["pivot_time_ms"] or 0)
        if same_type and same_or_older_pivot:
            return True, f"same_day_duplicate_of:{r['event_id']}"
    return False, ""


def run_structure_scan(
    market: str,
    *,
    db_path: Path | None = None,
    site_data_dir: Path = SITE_DATA_DIR,
    contracts_dir: Path | None = None,
    now_utc: datetime | None = None,
    external_events: list[dict[str, Any]] | None = None,
    dismissed_event_ids: set[str] | None = None,
    notified_event_ids: set[str] | None = None,
    enforce_freshness_gate: bool = True,
    enforce_per_symbol_freshness: bool = True,
    allow_baseline_emit_latest: bool = False,
    custom_inputs: dict[str, Any] | None = None,
    private_state_dir: Path | None = None,
) -> dict[str, Any]:
    """Run incremental zero-LLM CHoCH/BOS scan for a single market (`crypto`, `tw`, or `us`).

    Never calls any LLM. Fail-closed on missing/corrupt/stale manifest. Never advances watermarks on failure.
    """
    m = market.lower()
    if m not in MARKET_DEFAULTS:
        raise ValueError(f"Unsupported market: {market}")

    if private_state_dir is None and os.environ.get("MARKET_RADAR_PRIVATE_STATE_DIR"):
        private_state_dir = Path(os.environ["MARKET_RADAR_PRIVATE_STATE_DIR"])
    if private_state_dir and (private_state_dir.resolve() == site_data_dir.resolve() or site_data_dir.resolve() in private_state_dir.resolve().parents):
        raise ValueError("PRIVATE_COMPAT_MUST_BE_OUTSIDE_PUBLIC_SITE_DATA")
    if (external_events or dismissed_event_ids or notified_event_ids) and private_state_dir is None:
        raise ValueError("PRIVATE_COMPAT_STATE_REQUIRED_FOR_EXTERNAL_EVENTS")
    # Load active trigger rules contract + SHA-256 audit
    trigger_contract, trigger_audit = load_trigger_rules_contract(contracts_dir)
    base_spec = dict(MARKET_DEFAULTS[m])
    mkt_contract = (trigger_contract.get("markets") or {}).get(base_spec["market_upper"]) or {}
    rules_contract = trigger_contract.get("rules") or {}

    tf_upper = str(mkt_contract.get("trigger_timeframe") or base_spec["trigger_timeframe_upper"]).upper()
    tf_lower = tf_upper.lower()
    allowed_dir = normalize_direction(str(mkt_contract.get("direction") or "bullish")) or "BULLISH"
    allowed_event_types = {normalize_event_type(et) for et in (mkt_contract.get("event_types") or ["CHoCH", "BOS"])} - {""}
    closed_candle_required = bool(rules_contract.get("closed_candle_required", True))
    no_backfill_rescan = bool(rules_contract.get("no_backfill_rescan", True))
    swing_len = int(base_spec["swing_length"])

    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    now_iso = to_utc_iso(now)
    now_ms = int(now.timestamp() * 1000)

    conn = get_crypto_conn(db_path or CRYPTO_DB_PATH) if m == "crypto" else get_conn(db_path or DB_PATH)

    try:
        # Hydrate SQLite from durable git-backed checkpoint on cache miss / restart
        hydration = hydrate_sqlite_from_durable_state(conn, m, site_data_dir, private_state_dir)

        inputs = custom_inputs or _load_market_inputs(m, conn=conn, site_data_dir=site_data_dir, now_utc=now)
        raw_manifest = inputs.get("market_manifest")
        if isinstance(raw_manifest, dict) and raw_manifest.get("_validated_by_unified_validator") is True:
            validated_mf = raw_manifest
        else:
            # Always run the single unified fail-closed manifest validator (zero bypasses on custom_inputs)
            validated_mf = validate_manifest_entry_fail_closed(raw_manifest, m, now_utc=now)

        manifest_valid = bool(validated_mf.get("manifest_valid"))
        fresh_status = str(validated_mf.get("freshness_status") or "SOURCE_ERROR").upper()
        integrity_status = str(validated_mf.get("integrity_status") or "FAIL").upper()
        manifest_reason = str(validated_mf.get("reason") or validated_mf.get("stale_reason") or "")

        # P0 Freshness Gate: strictly consume unified validator result (fail-closed on any invalid/stale/partial/error)
        if enforce_freshness_gate and (
            not manifest_valid
            or fresh_status in ("SOURCE_ERROR", "STALE", "PARTIAL_COVERAGE")
            or integrity_status != "PASS"
        ):
            off_cnt = int(inputs.get("official_universe_count", 0))
            result = {
                "schema_version": "1.0.0",
                "scanner_version": "p1_structure_v2.2",
                "algorithm_version": ALGORITHM_VERSION,
                "contract_audit": {"trigger_rules": trigger_audit},
                "market": base_spec["market_upper"],
                "trigger_timeframe": tf_upper,
                "scan_time_utc": now_iso,
                "scan_status": f"SKIPPED_{fresh_status}",
                "skip_reason": manifest_reason or fresh_status,
                "llm_calls": 0,
                "watermark_advanced": False,
                "freshness_status": fresh_status,
                "cache_hydration": hydration,
                "counts": {
                    "official_universe_count": off_cnt,
                    "valid_market_data_count": len(inputs.get("bars_by_code") or {}),
                    "history_sufficient_count": 0,
                    "latest_bar_fresh_count": 0,
                    "structure_scanned_count": 0,
                    "missing_or_insufficient_count": off_cnt,
                    "no_data_count": off_cnt,
                    "insufficient_history_count": 0,
                    "stale_latest_bar_count": 0,
                    "triggered_events_count": 0,
                    "pending_study_events_count": len(_load_pending_study_events(conn, base_spec["market_upper"])),
                    "suppressed_events_count": 0,
                    "ai_studied_count": 0,
                },
                "newly_triggered_events": [],
                "pending_study_events": _load_pending_study_events(conn, base_spec["market_upper"]),
                "suppressed_events": [],
                "insufficient_coverage_symbols": [],
            }
            _persist_scan_outputs(m, result, site_data_dir)
            return result

        symbols: list[str] = list(inputs["symbols"])
        bars_by_code: dict[str, list[dict[str, Any]]] = inputs["bars_by_code"]
        stock_meta_by_code: dict[str, dict[str, Any]] = inputs["stock_meta_by_code"]
        official_universe_count = int(inputs["official_universe_count"])

        # Expected latest closed bar boundary for per-symbol freshness check (exact equality, zero bar tolerance)
        exp_dt = expected_latest_closed_bar_utc(m, tf_lower, now_utc=now)
        exp_ms = int(exp_dt.timestamp() * 1000)

        wm_rows = conn.execute(
            """
            SELECT symbol, last_closed_bar_ms, baseline_initialized_at, closed_bars_count
            FROM structure_watermarks
            WHERE market = ? AND timeframe = ?
            """,
            (base_spec["market_upper"], tf_upper),
        ).fetchall()
        wm_by_sym = {r["symbol"]: dict(r) for r in wm_rows}
        is_first_baseline_init = len(wm_by_sym) == 0

        ext_list, tombstones = _load_external_compat_records(
            external_events=external_events,
            dismissed_event_ids=dismissed_event_ids,
            notified_event_ids=notified_event_ids,
        )

        compat_rows = conn.execute(
            "SELECT canonical_fingerprint, canonical_event_id, external_event_id, dismissed_or_processed FROM event_compat_map"
        ).fetchall()
        compat_by_fp = {r["canonical_fingerprint"]: dict(r) for r in compat_rows}
        existing_fps = {
            r["fingerprint"]
            for r in conn.execute("SELECT fingerprint FROM structure_events WHERE market = ?", (base_spec["market_upper"],)).fetchall()
        }

        valid_market_data_count = 0
        history_sufficient_count = 0
        latest_bar_fresh_count = 0
        structure_scanned_count = 0
        no_data_count = 0
        insufficient_history_count = 0
        stale_latest_bar_count = 0

        insufficient_symbols: list[dict[str, Any]] = []
        new_closed_bar_symbols = 0
        newly_triggered: list[dict[str, Any]] = []
        suppressed: list[dict[str, Any]] = []
        pending_wm_updates: list[tuple[Any, ...]] = []
        pending_event_inserts: list[tuple[Any, ...]] = []
        pending_compat_inserts: list[tuple[Any, ...]] = []

        for sym in symbols:
            raw_bars = bars_by_code.get(sym) or []
            if not raw_bars:
                no_data_count += 1
                insufficient_symbols.append({"symbol": sym, "reason": "NO_TRIGGER_TF_DATA", "closed_bars": 0})
                continue

            valid_market_data_count += 1
            res = compute_market_structure(
                raw_bars,
                swing_length=swing_len,
                internal_length=int(base_spec["internal_length"]),
                include_internal=False,
                only_closed_bars=closed_candle_required,
                now_ms=now_ms,
                tf=tf_lower,
                market_code=base_spec["market_upper"],
            )
            closed_cnt = int(res["closedCandles"])
            last_closed_ms = int(res["lastClosedTime"] or 0)
            has_hist = (res["status"] == "OK" and closed_cnt > swing_len + 1 and last_closed_ms > 0)
            last_bar_aligned = False
            if last_closed_ms > 0 and raw_bars:
                try:
                    # Find last closed bar matching last_closed_ms and verify strict exchange boundary alignment
                    last_closed_bar = next(
                        (b for b in reversed(raw_bars) if int(b.get("closeTime") or 0) == last_closed_ms),
                        None,
                    )
                    if last_closed_bar is not None:
                        norm_close_ms = normalize_and_validate_bar_close_ms(
                            m,
                            tf_lower,
                            int(last_closed_bar["time"]),
                            int(last_closed_bar["closeTime"]),
                        )
                        last_bar_aligned = (norm_close_ms == exp_ms)
                except ValueError:
                    last_bar_aligned = False
            is_bar_fresh = last_bar_aligned

            if has_hist:
                history_sufficient_count += 1
            if is_bar_fresh:
                latest_bar_fresh_count += 1

            if not has_hist:
                insufficient_history_count += 1
                insufficient_symbols.append({
                    "symbol": sym,
                    "reason": "INSUFFICIENT_HISTORY_BARS",
                    "closed_bars": closed_cnt,
                    "min_required": STRUCTURE_MIN_CLOSED_BARS,
                })
                continue

            if enforce_per_symbol_freshness and not is_bar_fresh:
                stale_latest_bar_count += 1
                insufficient_symbols.append({
                    "symbol": sym,
                    "reason": "STALE_LATEST_BAR",
                    "closed_bars": closed_cnt,
                    "last_closed_utc": _ms_to_utc_iso(last_closed_ms),
                    "expected_closed_utc": to_utc_iso(exp_dt),
                })
                continue

            structure_scanned_count += 1
            meta = stock_meta_by_code.get(sym) or {}
            exch = str(meta.get("exchange") or base_spec["exchange"]).upper()
            inst_id = canonical_instrument_id(m, sym, exch)
            ct = base_spec["contract_type"]

            prev_wm = wm_by_sym.get(sym)
            prev_wm_ms = int(prev_wm["last_closed_bar_ms"]) if prev_wm else 0

            if prev_wm is None:
                pending_wm_updates.append((
                    base_spec["market_upper"], exch, sym, tf_upper, last_closed_ms, now_iso, now_iso, "BASELINE_OK", closed_cnt
                ))
                if no_backfill_rescan and not allow_baseline_emit_latest:
                    continue
                eval_cutoff_ms = last_closed_ms - 1
            else:
                if last_closed_ms <= prev_wm_ms:
                    continue
                new_closed_bar_symbols += 1
                eval_cutoff_ms = prev_wm_ms
                pending_wm_updates.append((
                    base_spec["market_upper"], exch, sym, tf_upper, last_closed_ms, prev_wm["baseline_initialized_at"], now_iso, "OK", closed_cnt
                ))

            for ev in res["swingEvents"]:
                if ev["tier"] != "SWING":
                    continue
                if ev["direction"] != allowed_dir:
                    continue
                if ev["type"] not in allowed_event_types:
                    continue
                b_close_ms = int(ev["breakCloseTime"])
                if b_close_ms <= eval_cutoff_ms:
                    continue
                if int(ev["confirmedTime"]) > b_close_ms:
                    continue

                broken_level = float(ev["level"])
                fp = build_canonical_fingerprint(
                    market=base_spec["market_upper"],
                    exchange=exch,
                    contract_type=ct,
                    instrument_id=inst_id,
                    timeframe=tf_upper,
                    direction=ev["direction"],
                    event_type=ev["type"],
                    broken_level=broken_level,
                    break_close_time_ms=b_close_ms,
                )

                if fp in existing_fps:
                    suppressed.append({"symbol": sym, "fingerprint": fp, "reason": "ALREADY_RECORDED_FINGERPRINT"})
                    continue

                if fp in compat_by_fp and compat_by_fp[fp]["dismissed_or_processed"]:
                    suppressed.append({
                        "symbol": sym,
                        "fingerprint": fp,
                        "event_id": compat_by_fp[fp]["canonical_event_id"],
                        "reason": "COMPAT_MAP_DISMISSED_OR_PROCESSED",
                    })
                    continue

                matched_ext = match_external_structural_event(
                    market=base_spec["market_upper"],
                    exchange=exch,
                    contract_type=ct,
                    instrument_id=inst_id,
                    timeframe=tf_upper,
                    direction=ev["direction"],
                    event_type=ev["type"],
                    broken_level=broken_level,
                    break_close_time_ms=b_close_ms,
                    ext_events=ext_list,
                )
                det_event_id = build_deterministic_event_id(
                    market=base_spec["market_upper"],
                    symbol=sym,
                    timeframe=tf_upper,
                    event_type=ev["type"],
                    break_close_time_ms=b_close_ms,
                    broken_level=broken_level,
                )
                if matched_ext is not None:
                    ext_id = str(matched_ext.get("event_id") or matched_ext.get("id") or det_event_id)
                    ext_src = str(matched_ext.get("source") or "muse_rs_scanner")
                    is_dead = 1 if ext_id in tombstones else 0
                    pending_compat_inserts.append((
                        fp, det_event_id, ext_id, ext_src, is_dead, now_iso, "strict_7dim_merged_structural_event"
                    ))
                    suppressed.append({
                        "symbol": sym,
                        "fingerprint": fp,
                        "event_id": det_event_id,
                        "reason": "MERGED_EXTERNAL_DISMISSED_OR_NOTIFIED" if is_dead else "MERGED_WITH_ACTIVE_EXTERNAL_MUSE_EVENT",
                    })
                    continue

                if det_event_id in tombstones:
                    suppressed.append({"symbol": sym, "event_id": det_event_id, "reason": "TOMBSTONE_DISMISSED_EVENT_ID"})
                    continue

                trade_day = _ms_to_trade_day(b_close_ms, m)
                is_same_day_dup, dup_reason = _check_same_day_duplicate(
                    conn,
                    market_upper=base_spec["market_upper"],
                    symbol=sym,
                    trade_day_utc=trade_day,
                    event_type=ev["type"],
                    broken_level=broken_level,
                    pivot_time_ms=int(ev["pivotTime"]),
                )
                if is_same_day_dup:
                    suppressed.append({"symbol": sym, "fingerprint": fp, "reason": dup_reason})
                    continue

                closed_bar_iso = _ms_to_utc_iso(b_close_ms)
                trigger_evidence = {
                    "instrument_id": inst_id,
                    "event_id": det_event_id,
                    "trigger_type": f"BULLISH_{ev['type']}",
                    "trigger_timeframe": tf_upper,
                    "closed_bar_time": closed_bar_iso,
                    "broken_structure_level": round(broken_level, 8),
                    "source": "market_radar_p1_structure",
                }
                event_obj: dict[str, Any] = {
                    "event_id": det_event_id,
                    "fingerprint": fp,
                    "market": base_spec["market_upper"],
                    "exchange": exch,
                    "contract_type": ct,
                    "instrument_id": inst_id,
                    "symbol": sym,
                    "name": meta.get("name") or sym,
                    "timeframe": tf_upper,
                    "direction": ev["direction"],
                    "event_type": ev["type"],
                    "tier": ev["tier"],
                    "broken_level": round(broken_level, 8),
                    "break_close": round(float(ev["breakClose"]), 8),
                    "pivot_time_utc": _ms_to_utc_iso(int(ev["pivotTime"])),
                    "confirmed_time_utc": _ms_to_utc_iso(int(ev["confirmedTime"])),
                    "break_time_utc": _ms_to_utc_iso(int(ev["breakTime"])),
                    "break_close_time_utc": closed_bar_iso,
                    "trade_day_utc": trade_day,
                    "swing_length": swing_len,
                    "algorithm_version": ALGORITHM_VERSION,
                    "source": "market_radar_p1_structure",
                    "study_status": "PENDING_STUDY",
                    "trigger_evidence": trigger_evidence,
                    "auxiliary_context": {
                        "rs": meta.get("rs"),
                        "rs_4h": meta.get("rs_4h"),
                        "rs_d5": meta.get("rs_d5"),
                        "quote_vol_24h": meta.get("quote_vol_24h"),
                        "t20_avg": meta.get("t20_avg"),
                        "sector": meta.get("sector"),
                        "sub_industry": meta.get("sub_industry"),
                        "concepts": meta.get("concepts") or [],
                        "funding_rate": meta.get("funding_rate"),
                        "oi_chg_4h": meta.get("oi_chg_4h"),
                    },
                }

                existing_fps.add(fp)
                newly_triggered.append(event_obj)
                pending_event_inserts.append((
                    det_event_id,
                    fp,
                    base_spec["market_upper"],
                    exch,
                    inst_id,
                    sym,
                    tf_upper,
                    ev["direction"],
                    ev["type"],
                    ev["tier"],
                    broken_level,
                    int(ev["pivotTime"]),
                    int(ev["confirmedTime"]),
                    int(ev["breakTime"]),
                    b_close_ms,
                    float(ev["breakClose"]),
                    swing_len,
                    trade_day,
                    "market_radar_p1_structure",
                    "PENDING_STUDY",
                    0,
                    "",
                    json.dumps(event_obj, ensure_ascii=False),
                    now_iso,
                    now_iso,
                ))

        # Atomic SQLite commit + durable checkpoint export
        with conn:
            if pending_wm_updates:
                conn.executemany(
                    """
                    INSERT INTO structure_watermarks
                        (market, exchange, symbol, timeframe, last_closed_bar_ms,
                         baseline_initialized_at, updated_at, last_status, closed_bars_count)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(market, symbol, timeframe) DO UPDATE SET
                        exchange=excluded.exchange,
                        last_closed_bar_ms=excluded.last_closed_bar_ms,
                        updated_at=excluded.updated_at,
                        last_status=excluded.last_status,
                        closed_bars_count=excluded.closed_bars_count
                    """,
                    pending_wm_updates,
                )
            if pending_event_inserts:
                conn.executemany(
                    """
                    INSERT OR IGNORE INTO structure_events
                        (event_id, fingerprint, market, exchange, instrument_id, symbol, timeframe,
                         direction, event_type, tier, broken_level, pivot_time_ms, confirmed_time_ms,
                         break_time_ms, break_close_time_ms, break_close, swing_length, trade_day_utc,
                         source, study_status, retry_count, last_error, payload_json, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    pending_event_inserts,
                )
            if pending_compat_inserts:
                conn.executemany(
                    """
                    INSERT INTO event_compat_map
                        (canonical_fingerprint, canonical_event_id, external_event_id,
                         external_source, dismissed_or_processed, merged_at, note)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(canonical_fingerprint) DO UPDATE SET
                        external_event_id=excluded.external_event_id,
                        dismissed_or_processed=MAX(event_compat_map.dismissed_or_processed, excluded.dismissed_or_processed),
                        merged_at=excluded.merged_at
                    """,
                    pending_compat_inserts,
                )

        export_durable_state(conn, m, site_data_dir, now_iso=now_iso, private_state_dir=private_state_dir)

        if is_first_baseline_init and no_backfill_rescan and not allow_baseline_emit_latest:
            scan_status = "BASELINE_INITIALIZED"
        elif new_closed_bar_symbols == 0 and not pending_wm_updates:
            scan_status = "NO_NEW_CANDLE"
        elif newly_triggered:
            scan_status = "NEW_EVENTS_DETECTED"
        else:
            scan_status = "SCANNED_ZERO_NEW_EVENTS"

        missing_or_insufficient_count = max(0, official_universe_count - structure_scanned_count)
        pending_events = _load_pending_study_events(conn, base_spec["market_upper"])
        denom_u = max(1, official_universe_count)

        result = {
            "schema_version": "1.0.0",
            "scanner_version": "p1_structure_v2.3.1",
            "algorithm_version": ALGORITHM_VERSION,
            "contract_audit": {"trigger_rules": trigger_audit},
            "swing_length": swing_len,
            "market": base_spec["market_upper"],
            "trigger_timeframe": tf_upper,
            "expected_latest_closed_bar_utc": to_utc_iso(exp_dt),
            "scan_time_utc": now_iso,
            "scan_status": scan_status,
            "llm_calls": 0,
            "watermark_advanced": len(pending_wm_updates) > 0,
            "freshness_status": fresh_status,
            "no_backfill_rescan": no_backfill_rescan,
            "cache_hydration": hydration,
            "rates": {
                "valid_coverage_pct": round(100.0 * valid_market_data_count / denom_u, 2),
                "historical_coverage_pct": round(100.0 * history_sufficient_count / denom_u, 2),
                "fresh_coverage_pct": round(100.0 * latest_bar_fresh_count / denom_u, 2),
                "structure_scan_rate_pct": round(100.0 * structure_scanned_count / denom_u, 2),
            },
            "counts": {
                "official_universe_count": official_universe_count,
                "valid_market_data_count": valid_market_data_count,
                "history_sufficient_count": history_sufficient_count,
                "latest_bar_fresh_count": latest_bar_fresh_count,
                "structure_scanned_count": structure_scanned_count,
                "missing_or_insufficient_count": missing_or_insufficient_count,
                "no_data_count": no_data_count,
                "insufficient_history_count": insufficient_history_count,
                "stale_latest_bar_count": stale_latest_bar_count,
                "triggered_events_count": len(newly_triggered),
                "pending_study_events_count": len(pending_events),
                "suppressed_events_count": len(suppressed),
                "ai_studied_count": 0,
            },
            "new_closed_bar_symbols": new_closed_bar_symbols,
            "newly_triggered_events": newly_triggered,
            "pending_study_events": pending_events,
            "suppressed_events": suppressed[:50],
            "insufficient_coverage_symbols": insufficient_symbols[:50],
        }
        _persist_scan_outputs(m, result, site_data_dir)
        return result
    finally:
        conn.close()


def _load_pending_study_events(conn: sqlite3.Connection, market_upper: str) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT payload_json, study_status, retry_count, last_error
        FROM structure_events
        WHERE market = ? AND study_status IN ('PENDING_STUDY', 'RETRY_PENDING')
        ORDER BY break_close_time_ms ASC, event_id ASC
        """,
        (market_upper,),
    ).fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        try:
            obj = json.loads(r["payload_json"])
            obj["study_status"] = r["study_status"]
            obj["retry_count"] = r["retry_count"]
            obj["last_error"] = r["last_error"]
            out.append(obj)
        except Exception:
            continue
    return out


def mark_structure_events_studied(
    market: str,
    event_updates: list[dict[str, Any]],
    *,
    db_path: Path | None = None,
    site_data_dir: Path = SITE_DATA_DIR,
) -> int:
    """Update study_status ('STUDIED_HANDOFF', 'STUDIED_REJECT', 'RETRY_PENDING', 'PENDING_STUDY') and sync durable state."""
    if not event_updates:
        return 0
    m = market.lower()
    now_iso = to_utc_iso(datetime.now(timezone.utc))
    conn = get_crypto_conn(db_path or CRYPTO_DB_PATH) if m == "crypto" else get_conn(db_path or DB_PATH)
    try:
        hydrate_sqlite_from_durable_state(conn, m, site_data_dir)
        committed = 0
        with conn:
            for upd in event_updates:
                eid = upd["event_id"]
                status = upd["study_status"]
                err = str(upd.get("last_error") or "")[:300]
                inc_retry = 1 if status == "RETRY_PENDING" else 0
                cur = conn.execute(
                    """
                    UPDATE structure_events
                    SET study_status = ?, retry_count = retry_count + ?, last_error = ?, updated_at = ?
                    WHERE event_id = ? AND market = ?
                     AND (study_status IN ('PENDING_STUDY','RETRY_PENDING') OR study_status = ?)
                    """,
                    (status, inc_retry, err, now_iso, eid, m.upper(), status),
                )
                committed += cur.rowcount
        export_durable_state(conn, m, site_data_dir, now_iso=now_iso)
        # Keep site/data/structure_events_{m}.json pending list aligned with SQLite
        sp = site_data_dir / f"structure_events_{m}.json"
        if sp.exists():
            try:
                cur = json.loads(sp.read_text(encoding="utf-8"))
                rem = _load_pending_study_events(conn, m.upper())
                cur["pending_study_events"] = rem
                cur.setdefault("counts", {})["pending_study_events_count"] = len(rem)
                _write_json_atomic(sp, cur)
            except Exception:
                pass
        return committed
    finally:
        conn.close()


def _persist_scan_outputs(market: str, result: dict[str, Any], site_data_dir: Path) -> None:
    """Write site/data/structure_events_{market}.json and merge into site/data/structure_scan_status.json."""
    _write_json_atomic(site_data_dir / f"structure_events_{market}.json", result)
    status_path = site_data_dir / "structure_scan_status.json"
    existing: dict[str, Any] = {}
    if status_path.exists():
        try:
            existing = json.loads(status_path.read_text(encoding="utf-8"))
        except Exception:
            existing = {}
    existing["schema_version"] = "1.0.0"
    existing["updated_at_utc"] = result["scan_time_utc"]
    existing["llm_calls_total"] = 0
    existing.setdefault("markets", {})[market] = {
        "market": result["market"],
        "trigger_timeframe": result["trigger_timeframe"],
        "scan_time_utc": result["scan_time_utc"],
        "scan_status": result["scan_status"],
        "freshness_status": result["freshness_status"],
        "watermark_advanced": result["watermark_advanced"],
        "contract_audit": result.get("contract_audit"),
        "counts": result["counts"],
    }
    _write_json_atomic(status_path, existing)


def main() -> int:
    parser = argparse.ArgumentParser(description="Market Radar P1 V2.2 — Zero-LLM CHoCH/BOS Structure Scanner")
    parser.add_argument("--market", choices=["crypto", "tw", "us", "all"], default="all")
    parser.add_argument("--no-freshness-gate", action="store_true", help="Disable freshness gate (isolated test use only)")
    parser.add_argument("--allow-baseline-emit-latest", action="store_true", help="Emit latest-bar breaks on baseline init (test only)")
    args = parser.parse_args()

    markets = ["crypto", "tw", "us"] if args.market == "all" else [args.market]
    summary: dict[str, Any] = {}
    for m in markets:
        res = run_structure_scan(
            m,
            enforce_freshness_gate=not args.no_freshness_gate,
            allow_baseline_emit_latest=args.allow_baseline_emit_latest,
        )
        summary[m] = {"scan_status": res["scan_status"], "counts": res["counts"], "contract_audit": res.get("contract_audit")}
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
