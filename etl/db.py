"""Market Radar V1.0 — SQLite Incremental Cache & Point-in-Time Snapshot DB.

Supports:
- Incremental OHLCV caching (daily + 1H bars) with split/dividend jump detection
- Taiwan official TWSE/TPEx full-market daily quotes & T86 institutional flows
- Point-in-Time daily snapshots (zero lookahead bias for Market Replay)
- Pipeline run audit logs & automated data integrity check records
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import DB_PATH, SITE_DATA_DIR


class SqliteRecoveryError(RuntimeError):
    """Raised fail-closed when primary SQLite and all backups are corrupt/missing and silent empty init is forbidden."""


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

CREATE TABLE IF NOT EXISTS db_generation_meta (
    market TEXT PRIMARY KEY,
    last_trade_date TEXT NOT NULL,
    last_updated_utc TEXT NOT NULL,
    run_id TEXT DEFAULT '',
    run_attempt TEXT DEFAULT ''
);

CREATE TABLE IF NOT EXISTS tw_official_universe_cache (
    board TEXT PRIMARY KEY,
    as_of_date TEXT NOT NULL,
    source_url TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    version_tag TEXT NOT NULL,
    company_count INTEGER NOT NULL,
    codes_json TEXT NOT NULL,
    cached_at_utc TEXT NOT NULL
);
"""


def _ensure_migrations(conn: sqlite3.Connection) -> None:
    """Idempotent schema migrations for existing V1 SQLite caches."""
    sec_cols = {r["name"] for r in conn.execute("PRAGMA table_info(dim_securities)").fetchall()}
    if "exchange" not in sec_cols:
        conn.execute("ALTER TABLE dim_securities ADD COLUMN exchange TEXT DEFAULT ''")
    h1_cols = {r["name"] for r in conn.execute("PRAGMA table_info(ohlcv_1h_cache)").fetchall()}
    if "tier" not in h1_cols:
        conn.execute("ALTER TABLE ohlcv_1h_cache ADD COLUMN tier TEXT DEFAULT ''")


def _backup_generation_paths(db_path: Path, max_rotations: int = 3) -> list[Path]:
    """Return ordered backup generation paths: [.bak, .bak.1, .bak.2, ...]."""
    base_bak = db_path.with_suffix(db_path.suffix + ".bak")
    paths = [base_bak]
    for idx in range(1, max(1, max_rotations)):
        paths.append(db_path.with_name(f"{base_bak.name}.{idx}"))
    return paths


def _sqlite_quick_check(path: Path) -> tuple[bool, str]:
    if not path.exists() or path.stat().st_size == 0:
        return False, "MISSING"
    try:
        conn = sqlite3.connect(str(path), timeout=30)
        try:
            row = conn.execute("PRAGMA quick_check(1)").fetchone()
            status = str(row[0]) if row else "EMPTY"
            return status.lower() == "ok", status
        finally:
            conn.close()
    except Exception as exc:
        return False, f"ERROR:{type(exc).__name__}"


def _prior_published_markets_exist(site_data_dir: Path | None, markets: tuple[str, ...]) -> list[str]:
    """Detect whether published snapshots already exist for any of `markets` (indicating non-fresh deployment).

    Fail-closed: a corrupt/unreadable existing manifest.json raises SqliteRecoveryError instead of silently ignoring.
    """
    if site_data_dir is None or not site_data_dir.exists():
        return []
    found: list[str] = []
    mf_path = site_data_dir / "manifest.json"
    if mf_path.exists():
        try:
            obj = json.loads(mf_path.read_text(encoding="utf-8"))
            if not isinstance(obj, dict) or not isinstance(obj.get("markets"), dict):
                raise ValueError("manifest root missing markets object")
            mkts = obj["markets"]
            for m in markets:
                ent = mkts.get(m)
                if isinstance(ent, dict) and (ent.get("symbols_succeeded") or ent.get("as_of_date")):
                    found.append(m)
        except Exception as exc:
            raise SqliteRecoveryError(
                f"SQLITE_MANIFEST_CORRUPT: existing {mf_path.name} is unreadable or invalid ({type(exc).__name__}: {exc}). "
                "Refusing silent SQLite initialization."
            ) from exc
    for m in markets:
        if m not in found and (site_data_dir / f"latest_{m}.json").exists():
            found.append(m)
    return found


def ensure_sqlite_healthy_and_backup(
    db_path: Path = DB_PATH,
    *,
    create_backup: bool = False,
    max_rotations: int = 3,
    allow_fresh_init: bool | None = None,
    site_data_dir: Path | None = None,
    owned_markets: tuple[str, ...] = ("tw", "us"),
) -> dict[str, Any]:
    """Verify SQLite integrity via PRAGMA quick_check, recover from rotating backups if corrupt/missing,
    and optionally create a WAL-checkpointed, quick_check-verified rotating backup (.bak, .bak.1, .bak.2).

    Fail-closed recovery guarantees:
      - If primary DB is corrupt and NO healthy backup exists -> raises SqliteRecoveryError (never silent empty DB).
      - If primary DB is missing and backup files exist but ALL are corrupt -> raises SqliteRecoveryError.
      - If primary DB + all backups are missing while published snapshots already exist for owned_markets
        and fresh init was not explicitly authorized -> raises SqliteRecoveryError.
    """
    import shutil

    db_path.parent.mkdir(parents=True, exist_ok=True)
    generations = _backup_generation_paths(db_path, max_rotations=max_rotations)
    bak_path = generations[0]
    env_fresh = os.environ.get("MARKET_RADAR_ALLOW_FRESH_DB_INIT", "").strip().lower() in ("1", "true", "yes")
    fresh_allowed = env_fresh if allow_fresh_init is None else bool(allow_fresh_init)

    result: dict[str, Any] = {
        "db_path": str(db_path),
        "existed": db_path.exists(),
        "quick_check": "NEW",
        "recovered_from_backup": False,
        "recovered_from_generation": None,
        "backup_updated": False,
        "backup_generations": [str(p) for p in generations if p.exists()],
    }

    def _recover_from_generations() -> bool:
        for gen_path in generations:
            g_ok, _ = _sqlite_quick_check(gen_path)
            if g_ok:
                shutil.copy2(gen_path, db_path)
                result["recovered_from_backup"] = True
                result["recovered_from_generation"] = gen_path.name
                result["quick_check"] = "RECOVERED_FROM_BACKUP"
                return True
        return False

    if db_path.exists() and db_path.stat().st_size > 0:
        ok, status_str = _sqlite_quick_check(db_path)
        result["quick_check"] = status_str

        if not ok:
            ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            corrupt_path = db_path.with_name(f"{db_path.name}.corrupt.{ts_tag}")
            shutil.move(str(db_path), str(corrupt_path))
            for suffix in ("-wal", "-shm"):
                side = Path(str(db_path) + suffix)
                if side.exists():
                    side.unlink()
            result["quarantined_to"] = str(corrupt_path)
            if not _recover_from_generations():
                raise SqliteRecoveryError(
                    f"SQLITE_RECOVERY_FAILED: primary DB {db_path.name} failed quick_check ({status_str}), "
                    f"quarantined to {corrupt_path.name}, and no healthy rotating backup (.bak/.bak.1/.bak.2) available."
                )
        elif create_backup:
            tmp_bak = db_path.with_suffix(db_path.suffix + ".bak.tmp")
            src = sqlite3.connect(str(db_path), timeout=30)
            try:
                # Flush WAL pages into the primary file so actions/cache archives a complete, self-contained DB.
                try:
                    src.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
                except Exception:
                    pass
                dst = sqlite3.connect(str(tmp_bak), timeout=30)
                try:
                    src.backup(dst)
                finally:
                    dst.close()
            finally:
                src.close()

            # Verify new backup BEFORE rotating older healthy generations
            tmp_ok, tmp_status = _sqlite_quick_check(tmp_bak)
            if not tmp_ok:
                if tmp_bak.exists():
                    tmp_bak.unlink()
                result["backup_error"] = f"backup_quick_check_failed:{tmp_status}"
            else:
                for idx in range(len(generations) - 1, 0, -1):
                    older = generations[idx]
                    newer = generations[idx - 1]
                    if newer.exists():
                        newer.replace(older)
                tmp_bak.replace(bak_path)
                result["backup_updated"] = True
    else:
        # Primary DB missing or zero-byte: attempt automatic recovery from durable rotating backups
        existing_gens = [g for g in generations if g.exists()]
        if existing_gens:
            if not _recover_from_generations():
                raise SqliteRecoveryError(
                    f"SQLITE_RECOVERY_FAILED: primary DB {db_path.name} missing/empty and all existing backups "
                    f"({[g.name for g in existing_gens]}) failed quick_check."
                )
        else:
            # Check if published snapshots already exist -> refuse silent empty DB creation unless explicit fresh init!
            prior_mkts = _prior_published_markets_exist(site_data_dir, owned_markets)
            if prior_mkts and not fresh_allowed:
                raise SqliteRecoveryError(
                    f"SQLITE_MISSING_WITH_PRIOR_DATA: {db_path.name} and all backups are missing while published "
                    f"data exists for {prior_mkts}. Restore DB from backup/artifact or explicitly enable fresh init."
                )

    result["backup_generations"] = [str(p) for p in generations if p.exists()]
    return result


def record_sqlite_generation_watermark(
    conn: sqlite3.Connection,
    market: str,
    trade_date: str,
) -> None:
    """Record monotonic market trade_date watermark in sqlite_generation_meta."""
    if not trade_date:
        return
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    run_attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "")
    conn.execute(
        """
        INSERT INTO db_generation_meta (market, last_trade_date, last_updated_utc, run_id, run_attempt)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(market) DO UPDATE SET
            last_trade_date = CASE
                WHEN excluded.last_trade_date >= db_generation_meta.last_trade_date
                THEN excluded.last_trade_date ELSE db_generation_meta.last_trade_date END,
            last_updated_utc = excluded.last_updated_utc,
            run_id = excluded.run_id,
            run_attempt = excluded.run_attempt
        """,
        (market.lower(), trade_date, now_iso, run_id, run_attempt),
    )


def verify_sqlite_watermark_monotonic(
    conn: sqlite3.Connection,
    site_data_dir: Path | None,
    markets: tuple[str, ...] = ("tw", "us"),
    *,
    allow_fresh_bootstrap: bool = False,
) -> dict[str, Any]:
    """Fail-closed SQLite recovery & monotonicity verifier against published manifest/snapshots.

    Guarantees (P0-D):
      - Existing corrupt/unreadable manifest.json or latest_{m}.json ALWAYS fails closed (even in bootstrap mode).
      - Existing published market with missing SQLite watermark or missing OHLCV rows FAILS (unless explicit,
        isolated `allow_fresh_bootstrap=True` on a genuinely empty DB).
      - Artificially bumping `db_generation_meta` WITHOUT matching actual `ohlcv_daily` rows, symbol counts,
        and required symbols FAILS.
      - Watermark or actual OHLCV max date older than published `as_of_date` FAILS.
    """
    regressions: list[str] = []
    checked: dict[str, Any] = {}
    bootstrap_bypassed: list[str] = []

    if site_data_dir is None:
        return {
            "ok": True,
            "checked": checked,
            "regressions": regressions,
            "bootstrap_mode": False,
            "bootstrap_bypassed_markets": bootstrap_bypassed,
        }

    mf_path = site_data_dir / "manifest.json"
    mkts_obj: dict[str, Any] = {}
    if mf_path.exists():
        try:
            mf = json.loads(mf_path.read_text(encoding="utf-8"))
            if not isinstance(mf, dict) or not isinstance(mf.get("markets"), dict):
                raise ValueError("manifest root missing markets dict")
            mkts_obj = mf["markets"]
        except Exception as exc:
            return {
                "ok": False,
                "checked": checked,
                "regressions": [f"manifest_corrupt:{type(exc).__name__}:{exc}"],
                "bootstrap_mode": False,
                "bootstrap_bypassed_markets": bootstrap_bypassed,
            }

    # Check required tables exist in SQLite
    existing_tables = {
        r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }

    for m_raw in markets:
        m = m_raw.lower()
        ent = mkts_obj.get(m) if isinstance(mkts_obj, dict) else None
        if ent is not None and not isinstance(ent, dict):
            regressions.append(f"{m}:manifest_market_entry_invalid")
            continue

        latest_path = site_data_dir / f"latest_{m}.json"
        latest_obj: dict[str, Any] | None = None
        if latest_path.exists():
            try:
                parsed_latest = json.loads(latest_path.read_text(encoding="utf-8"))
                if not isinstance(parsed_latest, dict):
                    raise ValueError("latest root is not dict")
                latest_obj = parsed_latest
            except Exception as exc:
                regressions.append(f"{m}:latest_snapshot_corrupt:{type(exc).__name__}:{exc}")
                continue

        pub_date_raw = (ent or {}).get("as_of_date") or (latest_obj or {}).get("as_of_date")
        if not pub_date_raw:
            continue
        pub_date = str(pub_date_raw)[:10]

        # Published counts & required symbols
        latest_stocks = latest_obj.get("stocks") if isinstance(latest_obj, dict) and isinstance(latest_obj.get("stocks"), list) else None
        required_ys: set[str] = set()
        if latest_stocks is not None:
            for st in latest_stocks:
                if isinstance(st, dict):
                    ys = str(st.get("yahoo_symbol") or "").strip()
                    if ys:
                        required_ys.add(ys)
            pub_symbols_count: int | None = len(latest_stocks)
        else:
            raw_succ = (ent or {}).get("symbols_succeeded")
            pub_symbols_count = raw_succ if (isinstance(raw_succ, int) and not isinstance(raw_succ, bool)) else None

        counts_d = (ent or {}).get("counts") if isinstance((ent or {}).get("counts"), dict) else {}
        raw_fresh_cnt = counts_d.get("latest_bar_fresh_count")
        if raw_fresh_cnt is None:
            raw_fresh_cnt = (ent or {}).get("latest_bar_fresh_count")
        pub_fresh_count = raw_fresh_cnt if (isinstance(raw_fresh_cnt, int) and not isinstance(raw_fresh_cnt, bool)) else None

        # Metadata watermarks
        pr_date = None
        if "pipeline_runs" in existing_tables:
            row = conn.execute(
                "SELECT MAX(as_of_date) FROM pipeline_runs WHERE market = ? AND status = 'SUCCESS'",
                (m,),
            ).fetchone()
            pr_date = row[0] if row and row[0] else None
        meta_date = None
        if "db_generation_meta" in existing_tables:
            meta_row = conn.execute(
                "SELECT last_trade_date FROM db_generation_meta WHERE market = ?",
                (m,),
            ).fetchone()
            meta_date = meta_row[0] if meta_row and meta_row[0] else None
        db_date = max(filter(None, [pr_date, meta_date]), default=None)

        # Actual OHLCV daily data verification (prevents spoofed watermark bumping!)
        ohlcv_max_date = None
        ohlcv_row_count = 0
        ohlcv_distinct_symbols = 0
        ohlcv_symbols_at_pub = 0
        missing_required_syms: list[str] = []

        if "ohlcv_daily" in existing_tables:
            if m == "tw":
                mkt_where = "(symbol LIKE '%.TW' OR symbol LIKE '%.TWO') AND symbol NOT LIKE '^%'"
            elif m == "us":
                mkt_where = "symbol NOT LIKE '%.TW' AND symbol NOT LIKE '%.TWO' AND symbol NOT LIKE '^%' AND symbol NOT LIKE '%:%'"
            else:
                mkt_where = "1=1"
            agg = conn.execute(
                f"SELECT MAX(trade_date), COUNT(*), COUNT(DISTINCT symbol) FROM ohlcv_daily WHERE {mkt_where}"
            ).fetchone()
            if agg:
                ohlcv_max_date = agg[0]
                ohlcv_row_count = int(agg[1] or 0)
                ohlcv_distinct_symbols = int(agg[2] or 0)
            at_pub = conn.execute(
                f"SELECT COUNT(DISTINCT symbol) FROM ohlcv_daily WHERE {mkt_where} AND trade_date >= ?",
                (pub_date,),
            ).fetchone()
            ohlcv_symbols_at_pub = int(at_pub[0] or 0) if at_pub else 0

            if required_ys:
                present_ys: set[str] = set()
                req_list = sorted(required_ys)
                for i in range(0, len(req_list), 400):
                    batch = req_list[i : i + 400]
                    ph = ",".join("?" for _ in batch)
                    rows = conn.execute(
                        f"SELECT DISTINCT symbol FROM ohlcv_daily WHERE symbol IN ({ph})",
                        batch,
                    ).fetchall()
                    present_ys.update(str(r[0]) for r in rows)
                missing_required_syms = sorted(required_ys - present_ys)

        checked[m] = {
            "published_as_of_date": pub_date,
            "sqlite_watermark_date": db_date,
            "sqlite_ohlcv_max_date": ohlcv_max_date,
            "sqlite_ohlcv_row_count": ohlcv_row_count,
            "sqlite_ohlcv_distinct_symbols": ohlcv_distinct_symbols,
            "sqlite_ohlcv_symbols_at_pub": ohlcv_symbols_at_pub,
            "published_symbols_count": pub_symbols_count,
            "missing_required_symbols_count": len(missing_required_syms),
        }

        if db_date is None and ohlcv_row_count == 0:
            if allow_fresh_bootstrap:
                bootstrap_bypassed.append(m)
                continue
            regressions.append(f"{m}:sqlite_watermark_missing(published={pub_date})")
            continue

        if db_date is None:
            regressions.append(f"{m}:sqlite_watermark_meta_missing(published={pub_date})")
        elif db_date < pub_date:
            regressions.append(f"{m}:sqlite_watermark({db_date})<published({pub_date})")

        if ohlcv_row_count == 0 or ohlcv_max_date is None:
            regressions.append(f"{m}:sqlite_missing_ohlcv_data(watermark={db_date},published={pub_date})")
        elif ohlcv_max_date < pub_date:
            regressions.append(f"{m}:sqlite_ohlcv_date({ohlcv_max_date})<published({pub_date})")

        if pub_symbols_count is not None and pub_symbols_count > 0 and ohlcv_distinct_symbols < pub_symbols_count:
            regressions.append(
                f"{m}:sqlite_symbol_count_shortfall(db={ohlcv_distinct_symbols}<published={pub_symbols_count})"
            )
        if pub_fresh_count is not None and pub_fresh_count > 0 and ohlcv_symbols_at_pub < pub_fresh_count:
            regressions.append(
                f"{m}:sqlite_as_of_symbol_count_shortfall(db={ohlcv_symbols_at_pub}<published_fresh={pub_fresh_count})"
            )
        if missing_required_syms:
            regressions.append(
                f"{m}:sqlite_missing_required_symbols:{len(missing_required_syms)}({','.join(missing_required_syms[:5])})"
            )

    return {
        "ok": len(regressions) == 0,
        "checked": checked,
        "regressions": regressions,
        "bootstrap_mode": bool(allow_fresh_bootstrap and bootstrap_bypassed),
        "bootstrap_bypassed_markets": bootstrap_bypassed,
    }


TW_OFFICIAL_UNIVERSE_MIN_COUNT: dict[str, int] = {
    "TWSE": 800,
    "TPEX": 500,
}


def save_tw_official_universe_cache(
    conn: sqlite3.Connection,
    board: str,
    *,
    as_of_date: str,
    source_url: str,
    payload_sha256: str,
    codes: set[str] | list[str],
    version_tag: str = "tw_official_v1",
) -> bool:
    """Persist verified official TWSE/TPEx company master universe to SQLite for traceable fallback."""
    b = board.strip().upper()
    min_req = TW_OFFICIAL_UNIVERSE_MIN_COUNT.get(b, 500)
    clean_codes = sorted({str(c).strip() for c in codes if str(c).strip()})
    if len(clean_codes) < min_req or not as_of_date or not payload_sha256 or len(payload_sha256) != 64:
        return False
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    conn.execute(
        """
        INSERT INTO tw_official_universe_cache
            (board, as_of_date, source_url, payload_sha256, version_tag, company_count, codes_json, cached_at_utc)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(board) DO UPDATE SET
            as_of_date=excluded.as_of_date,
            source_url=excluded.source_url,
            payload_sha256=excluded.payload_sha256,
            version_tag=excluded.version_tag,
            company_count=excluded.company_count,
            codes_json=excluded.codes_json,
            cached_at_utc=excluded.cached_at_utc
        """,
        (
            b,
            as_of_date[:10],
            source_url,
            payload_sha256,
            version_tag,
            len(clean_codes),
            json.dumps(clean_codes, separators=(",", ":")),
            now_iso,
        ),
    )
    return True


def load_tw_official_universe_cache(
    conn: sqlite3.Connection | None,
    board: str,
    *,
    expected_date: str | None = None,
    max_age_days: int = 14,
) -> dict[str, Any] | None:
    """Load verified, date/version/SHA-256 traceable official TWSE/TPEx universe cache from SQLite."""
    if conn is None:
        return None
    b = board.strip().upper()
    min_req = TW_OFFICIAL_UNIVERSE_MIN_COUNT.get(b, 500)
    try:
        tbl = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tw_official_universe_cache'"
        ).fetchone()
        if not tbl:
            return None
        row = conn.execute(
            "SELECT board, as_of_date, source_url, payload_sha256, version_tag, company_count, codes_json, cached_at_utc "
            "FROM tw_official_universe_cache WHERE board = ?",
            (b,),
        ).fetchone()
        if not row:
            return None
        as_of_date = str(row["as_of_date"] if isinstance(row, sqlite3.Row) else row[1])
        source_url = str(row["source_url"] if isinstance(row, sqlite3.Row) else row[2])
        payload_sha256 = str(row["payload_sha256"] if isinstance(row, sqlite3.Row) else row[3])
        version_tag = str(row["version_tag"] if isinstance(row, sqlite3.Row) else row[4])
        company_count = int(row["company_count"] if isinstance(row, sqlite3.Row) else row[5])
        codes_raw = str(row["codes_json"] if isinstance(row, sqlite3.Row) else row[6])
        cached_at_utc = str(row["cached_at_utc"] if isinstance(row, sqlite3.Row) else row[7])

        if len(payload_sha256) != 64 or not as_of_date or not version_tag:
            return None
        codes = json.loads(codes_raw)
        if not isinstance(codes, list) or len(codes) != company_count or len(codes) < min_req:
            return None
        if expected_date:
            from datetime import date as _date
            age = (_date.fromisoformat(expected_date[:10]) - _date.fromisoformat(as_of_date[:10])).days
            if age < 0 or age > max_age_days:
                return None
        return {
            "board": b,
            "as_of_date": as_of_date,
            "source_url": source_url,
            "payload_sha256": payload_sha256,
            "version_tag": version_tag,
            "company_count": company_count,
            "codes": set(str(c) for c in codes),
            "cached_at_utc": cached_at_utc,
        }
    except Exception:
        return None


def write_sqlite_backup_checksum_manifest(db_path: Path, out_path: Path) -> dict[str, Any]:
    """Generate SHA-256 verification manifest for SQLite primary + rotating backups (for durable GHA artifacts)."""
    generations = [db_path, *_backup_generation_paths(db_path, max_rotations=3)]
    files_info: dict[str, Any] = {}
    for p in generations:
        if p.exists():
            ok, qc = _sqlite_quick_check(p)
            h = hashlib.sha256()
            with p.open("rb") as fh:
                for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                    h.update(chunk)
            files_info[p.name] = {
                "bytes": p.stat().st_size,
                "sha256": h.hexdigest(),
                "quick_check": qc,
                "quick_check_ok": ok,
            }
    payload = {
        "schema_version": "1.0.0",
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "github_run_id": os.environ.get("GITHUB_RUN_ID", ""),
        "github_run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT", ""),
        "files": files_info,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return payload


def get_conn(
    db_path: Path = DB_PATH,
    *,
    allow_fresh_init: bool | None = None,
    site_data_dir: Path | None = None,
) -> sqlite3.Connection:
    ensure_sqlite_healthy_and_backup(
        db_path,
        create_backup=False,
        allow_fresh_init=allow_fresh_init,
        site_data_dir=site_data_dir,
        owned_markets=("tw", "us"),
    )
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=60)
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
