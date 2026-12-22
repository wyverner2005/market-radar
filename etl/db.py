"""Market Radar V1.0 — SQLite Incremental Cache & Point-in-Time Snapshot DB.

Supports:
- Incremental OHLCV caching (daily + 1H bars) with split/dividend jump detection
- Taiwan official TWSE/TPEx full-market daily quotes & T86 institutional flows
- Point-in-Time daily snapshots (zero lookahead bias for Market Replay)
- Pipeline run audit logs & automated data integrity check records
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import DB_PATH


SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;

CREATE TABLE IF NOT EXISTS dim_securities (
    market TEXT NOT NULL,
    code TEXT NOT NULL,
    yahoo_symbol TEXT NOT NULL,
    name TEXT NOT NULL,
    sector TEXT NOT NULL,
    sub_industry TEXT DEFAULT '',
    themes_json TEXT DEFAULT '[]',
    market_cap REAL DEFAULT 0,
    status TEXT DEFAULT 'ACTIVE',
    first_seen_date TEXT,
    last_seen_date TEXT,
    PRIMARY KEY (market, code)
);

CREATE TABLE IF NOT EXISTS ohlcv_daily (
    symbol TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    open REAL,
    high REAL,
    low REAL,
    close REAL,
    adj_close REAL,
    volume REAL,
    turnover REAL,
    PRIMARY KEY (symbol, trade_date)
);
CREATE INDEX IF NOT EXISTS idx_ohlcv_daily_date ON ohlcv_daily(trade_date);

CREATE TABLE IF NOT EXISTS ohlcv_1h_cache (
    symbol TEXT PRIMARY KEY,
    updated_at TEXT NOT NULL,
    bars_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tw_official_daily (
    trade_date TEXT NOT NULL,
    code TEXT NOT NULL,
    name TEXT,
    board TEXT,            -- TWSE or TPEX
    sector TEXT,
    close REAL,
    change REAL,
    change_pct REAL,
    volume REAL,
    trade_value REAL,      -- Actual NTD turnover
    PRIMARY KEY (trade_date, code)
);
CREATE INDEX IF NOT EXISTS idx_tw_official_date ON tw_official_daily(trade_date);

CREATE TABLE IF NOT EXISTS tw_institutional (
    trade_date TEXT NOT NULL,
    code TEXT NOT NULL,
    foreign_net REAL DEFAULT 0,
    trust_net REAL DEFAULT 0,
    dealer_net REAL DEFAULT 0,
    total_net REAL DEFAULT 0,
    PRIMARY KEY (trade_date, code)
);

CREATE TABLE IF NOT EXISTS daily_snapshots (
    market TEXT NOT NULL,
    snapshot_date TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (market, snapshot_date)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    market TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,
    as_of_date TEXT,
    symbols_requested INTEGER DEFAULT 0,
    symbols_succeeded INTEGER DEFAULT 0,
    coverage_pct REAL DEFAULT 0,
    integrity_status TEXT DEFAULT 'UNKNOWN',
    integrity_json TEXT DEFAULT '{}',
    errors_json TEXT DEFAULT '[]'
);
"""


def get_conn(db_path: Path = DB_PATH) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA_SQL)
    return conn


def get_latest_bar_date(conn: sqlite3.Connection, symbol: str) -> str | None:
    row = conn.execute(
        "SELECT MAX(trade_date) AS d FROM ohlcv_daily WHERE symbol = ?", (symbol,)
    ).fetchone()
    return row["d"] if row and row["d"] else None


def detect_adj_jump(
    conn: sqlite3.Connection, symbol: str, incoming_bars: list[dict[str, Any]]
) -> bool:
    """Detect corporate action (split / ex-dividend) by comparing overlapping adj/close ratios."""
    if not incoming_bars:
        return False
    dates = [b["trade_date"] for b in incoming_bars[-10:]]
    placeholders = ",".join("?" for _ in dates)
    rows = conn.execute(
        f"SELECT trade_date, close, adj_close FROM ohlcv_daily "
        f"WHERE symbol = ? AND trade_date IN ({placeholders})",
        [symbol, *dates],
    ).fetchall()
    existing = {r["trade_date"]: r for r in rows}
    for b in incoming_bars[-10:]:
        old = existing.get(b["trade_date"])
        if old and old["close"] and b["close"] and old["adj_close"] and b["adj_close"]:
            old_ratio = old["adj_close"] / old["close"]
            new_ratio = b["adj_close"] / b["close"]
            if old_ratio > 0 and abs(new_ratio - old_ratio) / old_ratio > 0.005:
                return True
    return False


def upsert_daily_bars(
    conn: sqlite3.Connection, symbol: str, bars: list[dict[str, Any]]
) -> int:
    if not bars:
        return 0
    rows = [
        (
            symbol,
            b["trade_date"],
            b.get("open"),
            b.get("high"),
            b.get("low"),
            b.get("close"),
            b.get("adj_close", b.get("close")),
            b.get("volume", 0.0),
            b.get("turnover", (b.get("close") or 0.0) * (b.get("volume") or 0.0)),
        )
        for b in bars
        if b.get("close") is not None and b["close"] > 0
    ]
    conn.executemany(
        """
        INSERT INTO ohlcv_daily
            (symbol, trade_date, open, high, low, close, adj_close, volume, turnover)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol, trade_date) DO UPDATE SET
            open=excluded.open,
            high=excluded.high,
            low=excluded.low,
            close=excluded.close,
            adj_close=excluded.adj_close,
            volume=excluded.volume,
            turnover=excluded.turnover
        """,
        rows,
    )
    return len(rows)


def upsert_1h_bars(
    conn: sqlite3.Connection, symbol: str, bars: list[dict[str, Any]]
) -> None:
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """
        INSERT INTO ohlcv_1h_cache (symbol, updated_at, bars_json)
        VALUES (?, ?, ?)
        ON CONFLICT(symbol) DO UPDATE SET
            updated_at=excluded.updated_at,
            bars_json=excluded.bars_json
        """,
        (symbol, now, json.dumps(bars, separators=(",", ":"))),
    )


def save_snapshot(
    conn: sqlite3.Connection, market: str, snapshot_date: str, payload: dict[str, Any]
) -> None:
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """
        INSERT INTO daily_snapshots (market, snapshot_date, payload_json, created_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(market, snapshot_date) DO UPDATE SET
            payload_json=excluded.payload_json,
            created_at=excluded.created_at
        """,
        (market, snapshot_date, json.dumps(payload, ensure_ascii=False, separators=(",", ":")), now),
    )


def record_pipeline_run(
    conn: sqlite3.Connection,
    market: str,
    started_at: str,
    status: str,
    as_of_date: str | None,
    symbols_requested: int,
    symbols_succeeded: int,
    integrity: dict[str, Any],
    errors: list[str],
) -> None:
    finished_at = datetime.now(timezone.utc).isoformat()
    coverage = round(100.0 * symbols_succeeded / max(1, symbols_requested), 2)
    conn.execute(
        """
        INSERT INTO pipeline_runs (
            market, started_at, finished_at, status, as_of_date,
            symbols_requested, symbols_succeeded, coverage_pct,
            integrity_status, integrity_json, errors_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            market,
            started_at,
            finished_at,
            status,
            as_of_date,
            symbols_requested,
            symbols_succeeded,
            coverage,
            integrity.get("status", "OK"),
            json.dumps(integrity, ensure_ascii=False),
            json.dumps(errors[:50], ensure_ascii=False),
        ),
    )
    conn.commit()
