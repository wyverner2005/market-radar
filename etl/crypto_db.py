"""Market Radar V3 — Dedicated Lightweight SQLite Store for Binance USDT Perpetuals.

Kept strictly separate from `data/market_radar.sqlite3` (488MB TW/US DB) so hourly
Crypto GitHub Actions jobs stay fast (<40MB cache) and never contend with TW/US runs.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .config import DATA_DIR

CRYPTO_DB_PATH = DATA_DIR / "market_radar_crypto.sqlite3"


def ensure_crypto_sqlite_healthy_and_backup(
    db_path: Path = CRYPTO_DB_PATH,
    *,
    create_backup: bool = False,
    allow_fresh_init: bool | None = None,
    site_data_dir: Path | None = None,
) -> dict[str, Any]:
    """Verify Crypto SQLite integrity via PRAGMA quick_check, recover from rotating backups if corrupt, and optionally refresh backups."""
    from .db import ensure_sqlite_healthy_and_backup

    return ensure_sqlite_healthy_and_backup(
        db_path,
        create_backup=create_backup,
        allow_fresh_init=allow_fresh_init,
        site_data_dir=site_data_dir,
        owned_markets=("crypto",),
    )


def get_crypto_conn(
    db_path: Path = CRYPTO_DB_PATH,
    *,
    allow_fresh_init: bool | None = None,
    site_data_dir: Path | None = None,
) -> sqlite3.Connection:
    ensure_crypto_sqlite_healthy_and_backup(
        db_path,
        create_backup=False,
        allow_fresh_init=allow_fresh_init,
        site_data_dir=site_data_dir,
    )
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    init_crypto_schema(conn)
    return conn


def init_crypto_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS crypto_symbols (
            symbol TEXT PRIMARY KEY,
            base_asset TEXT NOT NULL,
            quote_asset TEXT NOT NULL,
            contract_type TEXT NOT NULL,
            status TEXT NOT NULL,
            onboard_date INTEGER,
            price_precision INTEGER,
            qty_precision INTEGER,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS crypto_klines (
            symbol TEXT NOT NULL,
            interval TEXT NOT NULL,
            open_time_ms INTEGER NOT NULL,
            close_time_ms INTEGER NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            quote_volume REAL NOT NULL,
            PRIMARY KEY (symbol, interval, open_time_ms)
        );
        CREATE INDEX IF NOT EXISTS idx_cklines_sym_iv ON crypto_klines(symbol, interval, open_time_ms DESC);

        CREATE TABLE IF NOT EXISTS crypto_oi_snapshots (
            symbol TEXT NOT NULL,
            ts_hour_utc TEXT NOT NULL,
            oi_qty REAL,
            oi_usdt REAL,
            funding_rate REAL,
            mark_price REAL,
            quote_vol_24h REAL,
            PRIMARY KEY (symbol, ts_hour_utc)
        );
        CREATE INDEX IF NOT EXISTS idx_coi_ts ON crypto_oi_snapshots(ts_hour_utc DESC);

        CREATE TABLE IF NOT EXISTS crypto_rs_history (
            ts_hour_utc TEXT NOT NULL,
            as_of_date TEXT NOT NULL,
            symbol TEXT NOT NULL,
            rs_1d INTEGER,
            rs_1d_rank INTEGER,
            rs_4h INTEGER,
            rs_4h_rank INTEGER,
            close REAL,
            quote_vol_24h REAL,
            PRIMARY KEY (ts_hour_utc, symbol)
        );
        CREATE INDEX IF NOT EXISTS idx_crs_sym_ts ON crypto_rs_history(symbol, ts_hour_utc DESC);
        CREATE INDEX IF NOT EXISTS idx_crs_date ON crypto_rs_history(as_of_date DESC);

        CREATE TABLE IF NOT EXISTS crypto_pipeline_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            started_at TEXT NOT NULL,
            finished_at TEXT NOT NULL,
            status TEXT NOT NULL,
            as_of_utc TEXT NOT NULL,
            as_of_date TEXT NOT NULL,
            symbols_requested INTEGER NOT NULL,
            symbols_succeeded INTEGER NOT NULL,
            coverage_pct REAL NOT NULL,
            integrity_status TEXT NOT NULL,
            integrity_json TEXT NOT NULL,
            errors_json TEXT NOT NULL
        );

        -- P1 Zero-LLM Market Structure Watermarks, Events & Compatibility Mapping
        CREATE TABLE IF NOT EXISTS structure_watermarks (
            market TEXT NOT NULL,
            exchange TEXT NOT NULL,
            symbol TEXT NOT NULL,
            timeframe TEXT NOT NULL,
            last_closed_bar_ms INTEGER NOT NULL,
            baseline_initialized_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            last_status TEXT NOT NULL DEFAULT 'OK',
            closed_bars_count INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (market, symbol, timeframe)
        );

        CREATE TABLE IF NOT EXISTS structure_events (
            event_id TEXT PRIMARY KEY,
            fingerprint TEXT NOT NULL UNIQUE,
            market TEXT NOT NULL,
            exchange TEXT NOT NULL,
            instrument_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            timeframe TEXT NOT NULL,
            direction TEXT NOT NULL,
            event_type TEXT NOT NULL,
            tier TEXT NOT NULL DEFAULT 'SWING',
            broken_level REAL NOT NULL,
            pivot_time_ms INTEGER NOT NULL,
            confirmed_time_ms INTEGER NOT NULL,
            break_time_ms INTEGER NOT NULL,
            break_close_time_ms INTEGER NOT NULL,
            break_close REAL NOT NULL,
            swing_length INTEGER NOT NULL DEFAULT 50,
            trade_day_utc TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'market_radar_p1_structure',
            study_status TEXT NOT NULL DEFAULT 'PENDING_STUDY',
            retry_count INTEGER NOT NULL DEFAULT 0,
            last_error TEXT DEFAULT '',
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_se_market_status ON structure_events(market, study_status, break_close_time_ms DESC);
        CREATE INDEX IF NOT EXISTS idx_se_sym_day ON structure_events(market, symbol, trade_day_utc);

        CREATE TABLE IF NOT EXISTS event_compat_map (
            canonical_fingerprint TEXT PRIMARY KEY,
            canonical_event_id TEXT NOT NULL,
            external_event_id TEXT NOT NULL,
            external_source TEXT NOT NULL,
            dismissed_or_processed INTEGER NOT NULL DEFAULT 0,
            merged_at TEXT NOT NULL,
            note TEXT DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS idx_ecm_ext_id ON event_compat_map(external_event_id);
        """
    )
    conn.commit()


def upsert_crypto_symbols(conn: sqlite3.Connection, symbols: list[dict[str, Any]]) -> None:
    # Called only after a successfully validated official full exchangeInfo response.
    # Never delete history; mark contracts no longer in the active official universe inactive.
    active = [s["symbol"] for s in symbols]
    if not active or len(set(active)) != len(active) or any(s.get("quoteAsset")!="USDT" or s.get("contractType")!="PERPETUAL" or s.get("status")!="TRADING" for s in symbols):
        raise ValueError("Invalid complete active USDT-M universe")
    conn.execute("UPDATE crypto_symbols SET status='INACTIVE' WHERE quote_asset='USDT' AND contract_type='PERPETUAL'")
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = [
        (
            s["symbol"],
            s["baseAsset"],
            s["quoteAsset"],
            s["contractType"],
            s["status"],
            s.get("onboardDate"),
            s.get("pricePrecision"),
            s.get("quantityPrecision"),
            now_iso,
        )
        for s in symbols
    ]
    conn.executemany(
        """
        INSERT INTO crypto_symbols
            (symbol, base_asset, quote_asset, contract_type, status, onboard_date, price_precision, qty_precision, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol) DO UPDATE SET
            status=excluded.status,
            base_asset=excluded.base_asset, quote_asset=excluded.quote_asset, contract_type=excluded.contract_type,
            onboard_date=excluded.onboard_date,
            price_precision=excluded.price_precision,
            qty_precision=excluded.qty_precision,
            updated_at=excluded.updated_at
        """,
        rows,
    )


def get_latest_kline_times(conn: sqlite3.Connection, interval: str) -> dict[str, int]:
    rows = conn.execute(
        "SELECT symbol, MAX(open_time_ms) AS max_ot FROM crypto_klines WHERE interval = ? GROUP BY symbol",
        (interval,),
    ).fetchall()
    return {r["symbol"]: int(r["max_ot"]) for r in rows}


def upsert_crypto_klines(conn: sqlite3.Connection, symbol: str, interval: str, bars: list[dict[str, Any]]) -> None:
    if not bars:
        return
    conn.executemany(
        """
        INSERT INTO crypto_klines
            (symbol, interval, open_time_ms, close_time_ms, open, high, low, close, volume, quote_volume)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol, interval, open_time_ms) DO UPDATE SET
            close_time_ms=excluded.close_time_ms,
            open=excluded.open,
            high=excluded.high,
            low=excluded.low,
            close=excluded.close,
            volume=excluded.volume,
            quote_volume=excluded.quote_volume
        """,
        [
            (
                symbol,
                interval,
                int(b["open_time_ms"]),
                int(b["close_time_ms"]),
                float(b["open"]),
                float(b["high"]),
                float(b["low"]),
                float(b["close"]),
                float(b["volume"]),
                float(b["quote_volume"]),
            )
            for b in bars
        ],
    )


def load_klines_bulk(
    conn: sqlite3.Connection,
    symbols: list[str],
    interval: str,
    max_bars: int,
) -> dict[str, list[dict[str, Any]]]:
    """Load up to `max_bars` most recent closed klines per symbol, sorted oldest->newest."""
    out: dict[str, list[dict[str, Any]]] = {}
    chunk_sz = 300
    for i in range(0, len(symbols), chunk_sz):
        batch = symbols[i : i + chunk_sz]
        ph = ",".join("?" for _ in batch)
        rows = conn.execute(
            f"""
            SELECT symbol, open_time_ms, close_time_ms, open, high, low, close, volume, quote_volume
            FROM crypto_klines
            WHERE interval = ? AND symbol IN ({ph})
            ORDER BY symbol ASC, open_time_ms ASC
            """,
            [interval, *batch],
        ).fetchall()
        for r in rows:
            sym = r["symbol"]
            out.setdefault(sym, []).append(
                {
                    "open_time_ms": int(r["open_time_ms"]),
                    "close_time_ms": int(r["close_time_ms"]),
                    "open": float(r["open"]),
                    "high": float(r["high"]),
                    "low": float(r["low"]),
                    "close": float(r["close"]),
                    "volume": float(r["volume"]),
                    "quote_volume": float(r["quote_volume"]),
                }
            )
    for sym in list(out.keys()):
        if len(out[sym]) > max_bars:
            out[sym] = out[sym][-max_bars:]
    return out


def upsert_oi_snapshots(conn: sqlite3.Connection, ts_hour_utc: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    conn.executemany(
        """
        INSERT INTO crypto_oi_snapshots
            (symbol, ts_hour_utc, oi_qty, oi_usdt, funding_rate, mark_price, quote_vol_24h)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol, ts_hour_utc) DO UPDATE SET
            oi_qty=excluded.oi_qty,
            oi_usdt=excluded.oi_usdt,
            funding_rate=excluded.funding_rate,
            mark_price=excluded.mark_price,
            quote_vol_24h=excluded.quote_vol_24h
        """,
        [
            (
                r["symbol"],
                ts_hour_utc,
                r.get("oi_qty"),
                r.get("oi_usdt"),
                r.get("funding_rate"),
                r.get("mark_price"),
                r.get("quote_vol_24h"),
            )
            for r in rows
        ],
    )


def load_prior_oi_map(conn: sqlite3.Connection, current_ts_iso: str, hours_back: int) -> dict[str, float]:
    """Return latest OI (USDT) per symbol at or before (current_ts - hours_back)."""
    cur_dt = datetime.fromisoformat(current_ts_iso.replace("Z", "+00:00"))
    target_iso = (cur_dt - timedelta(hours=hours_back)).strftime("%Y-%m-%dT%H:00:00Z")
    window_start = (cur_dt - timedelta(hours=hours_back + 4)).strftime("%Y-%m-%dT%H:00:00Z")
    rows = conn.execute(
        """
        SELECT a.symbol, a.oi_usdt
        FROM crypto_oi_snapshots a
        INNER JOIN (
            SELECT symbol, MAX(ts_hour_utc) AS max_ts
            FROM crypto_oi_snapshots
            WHERE ts_hour_utc <= ? AND ts_hour_utc >= ? AND oi_usdt IS NOT NULL AND oi_usdt > 0
            GROUP BY symbol
        ) b ON a.symbol = b.symbol AND a.ts_hour_utc = b.max_ts
        """,
        (target_iso, window_start),
    ).fetchall()
    return {r["symbol"]: float(r["oi_usdt"]) for r in rows}


def save_rs_history(conn: sqlite3.Connection, ts_hour_utc: str, as_of_date: str, items: list[dict[str, Any]]) -> None:
    conn.executemany(
        """
        INSERT INTO crypto_rs_history
            (ts_hour_utc, as_of_date, symbol, rs_1d, rs_1d_rank, rs_4h, rs_4h_rank, close, quote_vol_24h)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(ts_hour_utc, symbol) DO UPDATE SET
            as_of_date=excluded.as_of_date,
            rs_1d=excluded.rs_1d,
            rs_1d_rank=excluded.rs_1d_rank,
            rs_4h=excluded.rs_4h,
            rs_4h_rank=excluded.rs_4h_rank,
            close=excluded.close,
            quote_vol_24h=excluded.quote_vol_24h
        """,
        [
            (
                ts_hour_utc,
                as_of_date,
                it["code"],
                it.get("rs"),
                it.get("rs_rank"),
                it.get("rs_4h"),
                it.get("rs_4h_rank"),
                it.get("close"),
                it.get("quote_vol_24h"),
            )
            for it in items
        ],
    )


def prune_old_crypto_data(conn: sqlite3.Connection) -> None:
    """Keep SQLite compact (<40MB) across hourly GitHub Actions runs."""
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    cutoffs = {
        "1d": now_ms - 280 * 86400 * 1000,
        "4h": now_ms - 45 * 86400 * 1000,
        "30m": now_ms - 6 * 86400 * 1000,
    }
    for iv, cut_ms in cutoffs.items():
        conn.execute("DELETE FROM crypto_klines WHERE interval = ? AND open_time_ms < ?", (iv, cut_ms))

    cut_oi = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%dT%H:00:00Z")
    conn.execute("DELETE FROM crypto_oi_snapshots WHERE ts_hour_utc < ?", (cut_oi,))

    cut_rs = (datetime.now(timezone.utc) - timedelta(days=65)).strftime("%Y-%m-%d")
    conn.execute("DELETE FROM crypto_rs_history WHERE as_of_date < ?", (cut_rs,))
    conn.commit()


def record_crypto_pipeline_run(
    conn: sqlite3.Connection,
    started_at: str,
    status: str,
    as_of_utc: str,
    as_of_date: str,
    symbols_requested: int,
    symbols_succeeded: int,
    integrity: dict[str, Any],
    errors: list[str],
) -> None:
    finished_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    cov = round(100.0 * symbols_succeeded / max(1, symbols_requested), 2)
    conn.execute(
        """
        INSERT INTO crypto_pipeline_runs
            (started_at, finished_at, status, as_of_utc, as_of_date,
             symbols_requested, symbols_succeeded, coverage_pct,
             integrity_status, integrity_json, errors_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            started_at,
            finished_at,
            status,
            as_of_utc,
            as_of_date,
            symbols_requested,
            symbols_succeeded,
            cov,
            integrity.get("status", "PASS"),
            json.dumps(integrity, ensure_ascii=False),
            json.dumps(errors[:50], ensure_ascii=False),
        ),
    )
    conn.commit()
