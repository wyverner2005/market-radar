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
    exchange TEXT DEFAULT '',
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
    tier TEXT DEFAULT '',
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

-- V2.0 Concept Taxonomy Master
CREATE TABLE IF NOT EXISTS dim_concepts (
    concept_id TEXT PRIMARY KEY,
    market TEXT NOT NULL,
    name TEXT NOT NULL,
    category TEXT NOT NULL,
    pair_key TEXT DEFAULT '',
    description TEXT DEFAULT '',
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    merged_into TEXT DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- V2.0 Stock-to-Concept Memberships (Point-in-Time safe via effective_from/effective_to)
CREATE TABLE IF NOT EXISTS concept_memberships (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    market TEXT NOT NULL,
    code TEXT NOT NULL,
    concept_id TEXT NOT NULL,
    relevance TEXT NOT NULL DEFAULT 'PRIMARY',
    confidence REAL NOT NULL DEFAULT 0.85,
    review_status TEXT NOT NULL DEFAULT 'CURATED',
    source TEXT NOT NULL,
    evidence_note TEXT DEFAULT '',
    effective_from TEXT NOT NULL,
    effective_to TEXT DEFAULT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(market, code, concept_id, effective_from)
);
CREATE INDEX IF NOT EXISTS idx_cm_lookup ON concept_memberships(market, concept_id, effective_from, effective_to);

-- V2.0 Concept Change Audit Log (for Muse weekly maintenance & human review)
CREATE TABLE IF NOT EXISTS concept_change_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    changed_at TEXT NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target_type TEXT NOT NULL,
    target_key TEXT NOT NULL,
    diff_json TEXT NOT NULL
);

-- V2.0 Security Lifecycle Events (IPO / DELISTED / RENAME / TICKER_CHANGE)
CREATE TABLE IF NOT EXISTS security_lifecycle (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    market TEXT NOT NULL,
    code TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_date TEXT NOT NULL,
    old_value TEXT DEFAULT '',
    new_value TEXT DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_sl_lookup ON security_lifecycle(market, event_date);
"""


def _ensure_migrations(conn: sqlite3.Connection) -> None:
    """Idempotent schema migrations for existing V1 SQLite caches."""
    sec_cols = {r["name"] for r in conn.execute("PRAGMA table_info(dim_securities)").fetchall()}
    if "exchange" not in sec_cols:
        conn.execute("ALTER TABLE dim_securities ADD COLUMN exchange TEXT DEFAULT ''")
    h1_cols = {r["name"] for r in conn.execute("PRAGMA table_info(ohlcv_1h_cache)").fetchall()}
    if "tier" not in h1_cols:
        conn.execute("ALTER TABLE ohlcv_1h_cache ADD COLUMN tier TEXT DEFAULT ''")


def get_conn(db_path: Path = DB_PATH) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA_SQL)
    _ensure_migrations(conn)
    return conn


def get_latest_bar_date(conn: sqlite3.Connection, symbol: str) -> str | None:
    row = conn.execute(
        "SELECT MAX(trade_date) AS d FROM ohlcv_daily WHERE symbol = ?", (symbol,)
    ).fetchone()
    return row["d"] if row and row["d"] else None


def get_all_latest_bar_dates(conn: sqlite3.Connection) -> dict[str, str]:
    rows = conn.execute("SELECT symbol, MAX(trade_date) AS d FROM ohlcv_daily GROUP BY symbol").fetchall()
    return {r["symbol"]: r["d"] for r in rows if r["d"]}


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
    conn: sqlite3.Connection, symbol: str, bars: list[dict[str, Any]], tier: str = ""
) -> str:
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """
        INSERT INTO ohlcv_1h_cache (symbol, updated_at, tier, bars_json)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(symbol) DO UPDATE SET
            updated_at=excluded.updated_at,
            tier=CASE WHEN excluded.tier != '' THEN excluded.tier ELSE ohlcv_1h_cache.tier END,
            bars_json=excluded.bars_json
        """,
        (symbol, now, tier, json.dumps(bars, separators=(",", ":"))),
    )
    return now


def load_1h_cache_meta(conn: sqlite3.Connection, symbols: list[str]) -> dict[str, dict[str, Any]]:
    """Load cached 1H bars alongside updated_at & tier for rolling incremental reuse."""
    out: dict[str, dict[str, Any]] = {}
    if not symbols:
        return out
    wanted = set(symbols)
    rows = conn.execute("SELECT symbol, updated_at, tier, bars_json FROM ohlcv_1h_cache").fetchall()
    for r in rows:
        if r["symbol"] in wanted:
            try:
                cached = json.loads(r["bars_json"])
            except Exception:
                continue
            out[r["symbol"]] = {
                "updated_at": r["updated_at"] or "",
                "tier": r["tier"] or "",
                "bars": [[b["t"], b["o"], b["h"], b["l"], b["c"], b["v"]] for b in cached[-180:]],
            }
    return out


def sync_security_lifecycle(
    conn: sqlite3.Connection,
    market: str,
    stock_meta: list[dict[str, Any]],
    event_date: str,
    min_full_count: int = 800,
) -> dict[str, int]:
    """Track IPOs, renames, and delistings in dim_securities + security_lifecycle."""
    existing_rows = conn.execute(
        "SELECT code, name, status, first_seen_date FROM dim_securities WHERE market = ?",
        (market,),
    ).fetchall()
    existing = {r["code"]: dict(r) for r in existing_rows}
    has_baseline = len(existing) >= min_full_count
    current_codes = {m["code"] for m in stock_meta}

    counts = {"ipo": 0, "rename": 0, "delisted": 0}
    events: list[tuple[str, str, str, str, str, str]] = []

    for m in stock_meta:
        code = m["code"]
        old = existing.get(code)
        if old is None:
            if has_baseline:
                events.append((market, code, "IPO", event_date, "", m["name"]))
                counts["ipo"] += 1
        else:
            if old["name"] and m["name"] and old["name"] != m["name"]:
                events.append((market, code, "RENAME", event_date, old["name"], m["name"]))
                counts["rename"] += 1

    # Only mark delisted if the incoming universe is full-sized (prevents partial outage false delistings)
    if has_baseline and len(stock_meta) >= min_full_count:
        delist_codes: list[str] = []
        for code, old in existing.items():
            if old.get("status") == "ACTIVE" and code not in current_codes:
                events.append((market, code, "DELISTED", event_date, old["name"], ""))
                delist_codes.append(code)
                counts["delisted"] += 1
        if delist_codes:
            conn.executemany(
                "UPDATE dim_securities SET status = 'DELISTED' WHERE market = ? AND code = ?",
                [(market, c) for c in delist_codes],
            )

    if events:
        conn.executemany(
            """
            INSERT INTO security_lifecycle (market, code, event_type, event_date, old_value, new_value)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            events,
        )

    conn.executemany(
        """
        INSERT INTO dim_securities
            (market, code, yahoo_symbol, name, sector, sub_industry, themes_json, market_cap, exchange, status, first_seen_date, last_seen_date)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?)
        ON CONFLICT(market, code) DO UPDATE SET
            yahoo_symbol=excluded.yahoo_symbol,
            name=excluded.name,
            sector=excluded.sector,
            sub_industry=CASE WHEN excluded.sub_industry != '' THEN excluded.sub_industry ELSE dim_securities.sub_industry END,
            themes_json=CASE WHEN excluded.themes_json != '[]' THEN excluded.themes_json ELSE dim_securities.themes_json END,
            market_cap=CASE WHEN excluded.market_cap > 0 THEN excluded.market_cap ELSE dim_securities.market_cap END,
            exchange=CASE WHEN excluded.exchange != '' THEN excluded.exchange ELSE dim_securities.exchange END,
            status='ACTIVE',
            first_seen_date=COALESCE(dim_securities.first_seen_date, excluded.first_seen_date),
            last_seen_date=excluded.last_seen_date
        """,
        [
            (
                market,
                m["code"],
                m["yahoo_symbol"],
                m["name"],
                m["sector"],
                m.get("sub_industry", ""),
                json.dumps(m.get("themes", []), ensure_ascii=False),
                float(m.get("market_cap") or 0.0),
                m.get("exchange", ""),
                m.get("listing_date") or event_date,
                event_date,
            )
            for m in stock_meta
        ],
    )
    return counts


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
