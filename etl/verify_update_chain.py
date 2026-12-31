"""Market Radar P0 — Full Update Chain & Snapshot Content Consistency Verifier (V2.3.2).

Verifies end-to-end without touching production `main` or `data-live`:
  1. Scoped SQLite integrity (`PRAGMA quick_check(1)`), rotating backups & watermark monotonicity
  2. Strict Snapshot Content Consistency per market (`tw`, `us`, `crypto`):
       - All 32 shards (`s0.json`..`s31.json`) + `top.json` present, valid JSON, zero duplicates/missing
       - Deterministic shard bucket placement & strict OHLCV schema validation per symbol
       - Per-symbol SQLite <-> `latest_{m}.json` <-> shard last closed bar date & OHLCV parity
       - Cryptographic `snapshot_id`, `shard_sha256`, and `symbol_last_bar_digest` binding
       - Manifest counts strictly match actual symbol sets & shard last closed bar dates
  3. Unified Fail-Closed Manifest Validation (real + synthetic missing/corrupt/stale assertions)
     — ALWAYS included in `overall_status` and non-zero exit code on failure!
  4. Market-scoped CLI (`--market tw|us|crypto|all --output <report>`):
     TW verification NEVER fails due to absent US or Crypto/Binance DBs/files.
  5. Isolated `scripts/publish_data_live.sh` push/restore cycle against a temp bare Git remote
     proving cross-market isolation and local HTTP Pages serving.
"""

from __future__ import annotations

import argparse
import hashlib
import http.server
import json
import math
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from .config import DB_PATH, EXTRA_BENCHMARK_SYMBOLS, SITE_DATA_DIR, US_GICS_SECTORS, US_SUBINDUSTRY_ETFS
from .crypto_db import CRYPTO_DB_PATH
from .db import TW_OFFICIAL_UNIVERSE_MIN_COUNT, load_tw_official_universe_cache
from .market_calendar import (
    STRUCTURE_MIN_CLOSED_BARS,
    TF_SECONDS,
    expected_latest_closed_bar_utc,
    normalize_and_validate_bar_close_ms,
    parse_utc_iso,
    to_utc_iso,
    validate_manifest_fail_closed,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SITE_DIR = SITE_DATA_DIR.parent
LIVE_PAGES_MANIFEST_URL = "https://wyverner2005.github.io/market-radar/data/manifest.json"
EXPECTED_SHARDS = 32
TW_PUBLISH_GATE_MIN_BOARD_QUOTES: dict[str, int] = {"TWSE": 800, "TPEX": 700}
TW_PUBLISH_GATE_MIN_TOTAL_QUOTES = 1500
TW_BOARD_MIN_COVERAGE_PCT = 85.0
TW_OFFICIAL_UNIVERSE_CACHE_MAX_AGE_DAYS = 14


def _shard_for_code(code: str, num_shards: int = EXPECTED_SHARDS) -> int:
    h = 0
    for ch in code:
        h = (h * 31 + ord(ch)) & 0xFFFFFFFF
    return h % num_shards


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _is_finite_num(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val))


def _validate_ohlcv_bar(bar: Any, *, expect_date_str: bool = False, crypto_step_sec: int | None = None) -> tuple[bool, str]:
    if not isinstance(bar, (list, tuple)) or len(bar) < 6:
        return False, "bar_not_6_elem_list"
    t_val, o, h, l, c, v = bar[0], bar[1], bar[2], bar[3], bar[4], bar[5]
    if expect_date_str:
        if not isinstance(t_val, str) or len(t_val) != 10 or t_val[4] != "-" or t_val[7] != "-":
            return False, f"invalid_date_str:{t_val!r}"
        try:
            date.fromisoformat(t_val)
        except ValueError:
            return False, f"invalid_calendar_date:{t_val!r}"
    else:
        if isinstance(t_val, bool) or not isinstance(t_val, (int, float)) or int(t_val) <= 0:
            return False, f"invalid_ts:{t_val!r}"
        if crypto_step_sec is not None and int(t_val) % crypto_step_sec != 0:
            return False, f"unaligned_crypto_ts:{t_val}"
    if not all(_is_finite_num(x) for x in (o, h, l, c, v)):
        return False, "non_finite_ohlcv"
    o_f, h_f, l_f, c_f, v_f = float(o), float(h), float(l), float(c), float(v)
    if o_f <= 0 or h_f <= 0 or l_f <= 0 or c_f <= 0 or v_f < 0:
        return False, "non_positive_ohlc_or_neg_vol"
    if h_f < max(o_f, l_f, c_f) - 1e-5 or l_f > min(o_f, h_f, c_f) + 1e-5:
        return False, "ohlc_range_violation"
    return True, ""


def _validate_ohlcv_series(
    bars: Any,
    *,
    market: str,
    tf: str,
    expect_date_str: bool = False,
    crypto_step_sec: int | None = None,
    max_date_str: str | None = None,
    max_close_ms: int | None = None,
) -> tuple[bool, str]:
    """Validate EVERY historical bar in a shard OHLCV series: values, strict order, no duplicates, closed boundaries."""
    if not isinstance(bars, list):
        return False, "series_not_list"
    prev_key: Any = None
    for idx, bar in enumerate(bars):
        ok_b, err_b = _validate_ohlcv_bar(bar, expect_date_str=expect_date_str, crypto_step_sec=crypto_step_sec)
        if not ok_b:
            return False, f"bar[{idx}]:{err_b}"
        if expect_date_str:
            cur_key: Any = str(bar[0])
            if prev_key is not None and cur_key <= prev_key:
                return False, f"bar[{idx}]:unsorted_or_duplicate_date:{cur_key}<={prev_key}"
            if max_date_str is not None and cur_key > max_date_str:
                return False, f"bar[{idx}]:future_or_unclosed_date:{cur_key}>{max_date_str}"
            prev_key = cur_key
        else:
            cur_ts = int(bar[0])
            if prev_key is not None and cur_ts <= prev_key:
                return False, f"bar[{idx}]:unsorted_or_duplicate_ts:{cur_ts}<={prev_key}"
            if market in ("tw", "us") and tf == "1h":
                try:
                    close_ms = normalize_and_validate_bar_close_ms(market, "1h", cur_ts * 1000)
                except ValueError as exc:
                    return False, f"bar[{idx}]:{exc}"
                if max_close_ms is not None and close_ms > max_close_ms:
                    return False, f"bar[{idx}]:future_or_unclosed_1h:{close_ms}>{max_close_ms}"
            elif market == "crypto" and crypto_step_sec is not None:
                close_ms = (cur_ts + crypto_step_sec) * 1000
                if max_close_ms is not None and close_ms > max_close_ms:
                    return False, f"bar[{idx}]:future_or_unclosed_{tf}:{close_ms}>{max_close_ms}"
            prev_key = cur_ts
    return True, ""


def compute_snapshot_evidence(
    market: str,
    as_of_key: str,
    latest_stocks: list[dict[str, Any]],
    shard_objs_by_idx: dict[int, dict[str, Any]],
    shard_bytes_by_idx: dict[int, bytes],
    top_bytes: bytes,
    *,
    expected_shards: int = EXPECTED_SHARDS,
) -> dict[str, Any]:
    """Compute non-UI cryptographic snapshot evidence binding latest JSON, all 32 shards, and per-symbol last bars."""
    m = market.lower()
    by_code = {str(s["code"]): s for s in latest_stocks if isinstance(s, dict) and s.get("code")}
    codes_sorted = sorted(by_code.keys())

    # Flatten shard lookup
    shard_by_code: dict[str, dict[str, Any]] = {}
    for idx in range(expected_shards):
        sh_obj = shard_objs_by_idx.get(idx) or {}
        for code, entry in sh_obj.items():
            shard_by_code[str(code)] = entry

    digest_rows: list[Any] = []
    for code in codes_sorted:
        st = by_code[code]
        ch = shard_by_code.get(code) or {}
        d1 = ch.get("d1") or []
        d1_last = d1[-1] if d1 else None
        if m == "crypto":
            h4 = ch.get("h4") or []
            m30 = ch.get("m30") or []
            digest_rows.append([
                code,
                st.get("close"),
                d1_last,
                h4[-1] if h4 else None,
                m30[-1] if m30 else None,
            ])
        else:
            h1 = ch.get("h1") or []
            digest_rows.append([
                code,
                st.get("price"),
                d1_last,
                h1[-1] if h1 else None,
            ])

    canonical_digest_bytes = json.dumps(digest_rows, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    symbol_last_bar_digest = _sha256_bytes(canonical_digest_bytes)
    latest_symbols_sha256 = _sha256_bytes("\n".join(codes_sorted).encode("utf-8"))
    shard_sha256 = {
        f"s{idx}.json": _sha256_bytes(shard_bytes_by_idx[idx])
        for idx in range(expected_shards)
        if idx in shard_bytes_by_idx
    }
    top_sha256 = _sha256_bytes(top_bytes) if top_bytes else None
    snapshot_id = f"{m}:{as_of_key}:{symbol_last_bar_digest[:16]}"
    return {
        "schema_version": "1.0.0",
        "snapshot_id": snapshot_id,
        "market": m,
        "as_of_key": as_of_key,
        "num_shards": expected_shards,
        "latest_symbols_count": len(codes_sorted),
        "latest_symbols_sha256": latest_symbols_sha256,
        "symbol_last_bar_digest": symbol_last_bar_digest,
        "top_sha256": top_sha256,
        "shard_sha256": shard_sha256,
    }


def _check_sqlite(db_path: Path, tables: list[str]) -> dict[str, Any]:
    bak_base = db_path.with_suffix(db_path.suffix + ".bak")
    generations = [
        p.name
        for p in (
            bak_base,
            db_path.with_name(f"{bak_base.name}.1"),
            db_path.with_name(f"{bak_base.name}.2"),
        )
        if p.exists()
    ]
    info: dict[str, Any] = {
        "path": str(db_path),
        "exists": db_path.exists(),
        "size_mb": round(db_path.stat().st_size / (1024 * 1024), 2) if db_path.exists() else 0.0,
        "backup_exists": bak_base.exists(),
        "backup_generations": generations,
        "quick_check": "MISSING",
        "table_counts": {},
    }
    if not db_path.exists():
        return info
    conn = sqlite3.connect(str(db_path), timeout=30)
    try:
        row = conn.execute("PRAGMA quick_check(1)").fetchone()
        info["quick_check"] = str(row[0]) if row else "EMPTY"
        for tbl in tables:
            try:
                cnt = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
                info["table_counts"][tbl] = int(cnt)
            except Exception as exc:
                info["table_counts"][tbl] = f"ERR:{exc}"
    finally:
        conn.close()
    return info


def _extract_1h_bar_tuple(bar: Any) -> tuple[int, float, float, float, float, float] | None:
    """Normalize a cached 1H bar (dict {t,o,h,l,c,v} or list [t,o,h,l,c,v]) into (t_sec, o, h, l, c, v)."""
    try:
        if isinstance(bar, dict):
            t_raw = bar.get("t") if "t" in bar else bar.get("open_time_ms")
            if t_raw is None:
                return None
            t_sec = int(t_raw) // 1000 if int(t_raw) > 10_000_000_000 else int(t_raw)
            return (
                t_sec,
                float(bar.get("o", bar.get("open"))),
                float(bar.get("h", bar.get("high"))),
                float(bar.get("l", bar.get("low"))),
                float(bar.get("c", bar.get("close"))),
                float(bar.get("v", bar.get("volume", 0.0))),
            )
        if isinstance(bar, (list, tuple)) and len(bar) >= 6:
            t_sec = int(bar[0]) // 1000 if int(bar[0]) > 10_000_000_000 else int(bar[0])
            return (t_sec, float(bar[1]), float(bar[2]), float(bar[3]), float(bar[4]), float(bar[5]))
    except Exception:
        return None
    return None


def _is_strict_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _canonical_bc_for_compare(bc: dict[str, Any]) -> dict[str, Any]:
    """Strip optional HTTP telemetry (`source_evidence`) when cross-checking persisted board_completeness copies."""
    return {k: v for k, v in bc.items() if k != "source_evidence"}


def _extract_board_completeness(container: dict[str, Any], label: str, issues: list[str]) -> dict[str, Any] | None:
    top_bc = container.get("board_completeness")
    integ = container.get("integrity")
    int_bc = integ.get("board_completeness") if isinstance(integ, dict) else None
    if top_bc is not None and not isinstance(top_bc, dict):
        issues.append(f"tw_board_completeness_invalid_type:{label}")
        top_bc = None
    if int_bc is not None and not isinstance(int_bc, dict):
        issues.append(f"tw_board_completeness_invalid_type:{label}.integrity")
        int_bc = None
    if isinstance(top_bc, dict) and isinstance(int_bc, dict):
        if _canonical_bc_for_compare(top_bc) != _canonical_bc_for_compare(int_bc):
            issues.append(f"tw_board_completeness_internal_mismatch:{label}")
    return top_bc if isinstance(top_bc, dict) else (int_bc if isinstance(int_bc, dict) else None)


def _verify_tw_official_daily_parity(
    conn: sqlite3.Connection,
    existing_tables: set[str],
    *,
    as_of_date: str,
    latest_payload: dict[str, Any],
    manifest_entry: dict[str, Any],
    valid_entries: list[tuple[str, str, dict[str, Any]]],
    seen_codes: set[str],
    sqlite_latest: dict[str, dict[str, Any]],
    shard_by_code: dict[str, dict[str, Any]],
    mf_official_cnt: int | None,
    require_sqlite: bool,
    publish_gate: bool,
) -> dict[str, Any]:
    """Strict TW official daily parity gate (V2.3.2.2):
    Verifies SQLite `tw_official_daily` date/exchange/per-board valid quote counts, symbol sets,
    persisted same-day `board_completeness` evidence, traceable `tw_official_universe_cache`,
    and official raw close vs SQLite `ohlcv_daily` raw close (plus adjust-ratio shard parity).
    """
    strict = bool(require_sqlite or publish_gate)
    issues: list[str] = []
    summary: dict[str, Any] = {
        "checked": False,
        "strict": strict,
        "publish_gate": bool(publish_gate),
        "as_of_date": as_of_date,
        "tw_official_daily_counts": {"TWSE": 0, "TPEX": 0, "total": 0},
        "price_symbols_checked": 0,
        "board_completeness_verified": False,
        "universe_cache_verified": False,
        "issues": issues,
    }

    if "tw_official_daily" not in existing_tables:
        if strict:
            issues.append("missing_table:tw_official_daily")
            summary["checked"] = True
        return summary

    if not as_of_date:
        if strict:
            issues.append("tw_official_missing_as_of_date")
            summary["checked"] = True
        return summary

    off_rows = conn.execute(
        "SELECT code, board, close, volume, trade_value FROM tw_official_daily WHERE trade_date = ?",
        (as_of_date,),
    ).fetchall()
    if not off_rows:
        if strict:
            latest_db_date = conn.execute("SELECT MAX(trade_date) FROM tw_official_daily").fetchone()[0]
            issues.append(f"tw_official_daily_missing_for_date:as_of={as_of_date}(latest_db_date={latest_db_date})")
            summary["checked"] = True
        else:
            return summary

    summary["checked"] = True
    off_by_code: dict[str, dict[str, Any]] = {}
    off_codes_by_board: dict[str, set[str]] = {"TWSE": set(), "TPEX": set()}
    invalid_board_codes: list[str] = []
    invalid_close_codes: list[str] = []

    for r in off_rows:
        code = str(r["code"] or "").strip()
        board = str(r["board"] or "").strip().upper()
        close_val = r["close"]
        if not code:
            invalid_board_codes.append("<empty>")
            continue
        if board not in ("TWSE", "TPEX"):
            invalid_board_codes.append(f"{code}:{board!r}")
            continue
        if not _is_finite_num(close_val) or float(close_val) <= 0:
            invalid_close_codes.append(f"{code}:{close_val!r}")
            continue
        off_by_code[code] = {"board": board, "close": float(close_val)}
        off_codes_by_board[board].add(code)

    summary["tw_official_daily_counts"] = {
        "TWSE": len(off_codes_by_board["TWSE"]),
        "TPEX": len(off_codes_by_board["TPEX"]),
        "total": len(off_by_code),
    }

    if invalid_board_codes:
        issues.append(f"tw_official_invalid_board:{len(invalid_board_codes)}({','.join(invalid_board_codes[:5])})")
    if invalid_close_codes:
        issues.append(f"tw_official_invalid_close:{len(invalid_close_codes)}({','.join(invalid_close_codes[:5])})")

    if mf_official_cnt is not None and len(off_by_code) > mf_official_cnt:
        issues.append(
            f"sqlite_tw_official_exceeds_manifest_official:sqlite={len(off_by_code)}>manifest_official={mf_official_cnt}"
        )

    # 1. Resolve & cross-check persisted board_completeness evidence across manifest, latest, and pipeline_runs
    bc_mf = _extract_board_completeness(manifest_entry, "manifest", issues)
    bc_lat = _extract_board_completeness(latest_payload, "latest", issues)
    bc_sql: dict[str, Any] | None = None
    if "pipeline_runs" in existing_tables:
        pr_row = conn.execute(
            "SELECT integrity_json FROM pipeline_runs "
            "WHERE market = 'tw' AND status = 'SUCCESS' AND as_of_date = ? "
            "ORDER BY id DESC LIMIT 1",
            (as_of_date,),
        ).fetchone()
        if pr_row and pr_row["integrity_json"]:
            try:
                pr_int = json.loads(pr_row["integrity_json"])
                if isinstance(pr_int, dict) and isinstance(pr_int.get("board_completeness"), dict):
                    bc_sql = pr_int["board_completeness"]
            except Exception:
                issues.append("tw_board_completeness_corrupt_sqlite_pipeline_runs")

    if bc_mf is not None and bc_lat is not None:
        if _canonical_bc_for_compare(bc_mf) != _canonical_bc_for_compare(bc_lat):
            issues.append("tw_board_completeness_mismatch:manifest_vs_latest")

    bc = bc_mf if bc_mf is not None else (bc_lat if bc_lat is not None else bc_sql)
    if bc is not None and bc_sql is not None:
        if _canonical_bc_for_compare(bc) != _canonical_bc_for_compare(bc_sql):
            issues.append("tw_board_completeness_mismatch:sqlite_pipeline_runs_vs_json")

    excused_no_trade: dict[str, set[str]] = {"TWSE": set(), "TPEX": set()}
    excused_other: dict[str, set[str]] = {"TWSE": set(), "TPEX": set()}
    excused_overflow: dict[str, int] = {"TWSE": 0, "TPEX": 0}
    bc_board_objs: dict[str, dict[str, Any]] = {}

    snap_codes_by_board: dict[str, set[str]] = {"TWSE": set(), "TPEX": set()}
    for code, _, st in valid_entries:
        ex = str(st.get("exchange") or "").strip().upper()
        if ex in snap_codes_by_board:
            snap_codes_by_board[ex].add(code)

    bc_issues_before = len(issues)
    if bc is None:
        if strict:
            issues.append("missing_tw_board_completeness_evidence")
    else:
        bc_date = str(bc.get("expected_tw_date") or "")
        if bc_date != as_of_date:
            issues.append(f"tw_board_completeness_date_mismatch:bc={bc_date}!=as_of={as_of_date}")
        if bc.get("official_universe_trusted") is not True:
            issues.append("tw_board_completeness_untrusted:official_universe_trusted!=True")
        if bc.get("completeness_gate_passed") is not True:
            issues.append("tw_board_completeness_gate_failed:completeness_gate_passed!=True")
        gate_reasons = bc.get("completeness_gate_reasons")
        if gate_reasons is not None:
            if not isinstance(gate_reasons, list):
                issues.append("tw_board_completeness_invalid_gate_reasons_type")
            elif len(gate_reasons) > 0:
                issues.append(f"tw_board_completeness_gate_reasons_nonempty:{','.join(str(x) for x in gate_reasons[:5])}")

        sum_b_off = 0
        sum_b_valid = 0
        all_boards_have_int_counts = True
        for b_upper, b_lower in (("TWSE", "twse"), ("TPEX", "tpex")):
            top_flag = bc.get(f"{b_lower}_official_master_trusted")
            if top_flag is not None and top_flag is not True:
                issues.append(f"tw_board_master_untrusted:{b_upper}")
            b_obj = bc.get(b_lower)
            board_active = bool(
                publish_gate
                or snap_codes_by_board[b_upper]
                or off_codes_by_board[b_upper]
                or (isinstance(b_obj, dict) and (_is_strict_int(b_obj.get("official_universe_count")) and b_obj["official_universe_count"] > 0))
            )
            if not board_active:
                continue
            if not isinstance(b_obj, dict):
                issues.append(f"tw_board_completeness_missing_board:{b_upper}")
                all_boards_have_int_counts = False
                continue
            bc_board_objs[b_upper] = b_obj
            if b_obj.get("official_master_trusted") is not True:
                issues.append(f"tw_board_master_untrusted:{b_upper}")
            univ_status = b_obj.get("universe_status")
            if (publish_gate or univ_status is not None) and univ_status != "COMPLETE_VERIFIED":
                issues.append(f"tw_board_universe_status_invalid:{b_upper}:{univ_status!r}")
            dates_seen = b_obj.get("dates_seen")
            if dates_seen != [as_of_date]:
                issues.append(f"tw_board_dates_seen_mismatch:{b_upper}:{dates_seen!r}!={[as_of_date]!r}")

            b_off_cnt = b_obj.get("official_universe_count")
            b_valid_cnt = b_obj.get("valid_parsed_rows")
            if not _is_strict_int(b_off_cnt) or b_off_cnt <= 0:
                issues.append(f"tw_board_invalid_official_universe_count:{b_upper}:{b_off_cnt!r}")
                all_boards_have_int_counts = False
                continue
            if not _is_strict_int(b_valid_cnt) or b_valid_cnt <= 0:
                issues.append(f"tw_board_invalid_valid_parsed_rows:{b_upper}:{b_valid_cnt!r}")
                all_boards_have_int_counts = False
                continue

            sum_b_off += b_off_cnt
            sum_b_valid += b_valid_cnt
            if b_valid_cnt > b_off_cnt:
                issues.append(f"tw_board_valid_exceeds_official:{b_upper}:{b_valid_cnt}>{b_off_cnt}")

            actual_b_cnt = len(off_codes_by_board[b_upper])
            if actual_b_cnt != b_valid_cnt:
                issues.append(
                    f"tw_official_board_count_mismatch:{b_upper}:sqlite={actual_b_cnt}!=board_completeness={b_valid_cnt}"
                )

            comp_bc_cov = round(100.0 * b_valid_cnt / b_off_cnt, 2)
            rec_cov = b_obj.get("board_coverage_pct")
            if rec_cov is not None:
                if not _is_finite_num(rec_cov) or abs(float(rec_cov) - comp_bc_cov) > 0.05:
                    issues.append(f"tw_board_coverage_pct_mismatch:{b_upper}:recorded={rec_cov}!=computed={comp_bc_cov}")
            elif publish_gate:
                issues.append(f"tw_board_missing_coverage_pct:{b_upper}")

            actual_cov = round(100.0 * actual_b_cnt / b_off_cnt, 2)
            if actual_cov < TW_BOARD_MIN_COVERAGE_PCT:
                issues.append(
                    f"tw_official_board_coverage_below_85pct:{b_upper}:actual={actual_cov}%(sqlite={actual_b_cnt}/official={b_off_cnt})"
                )

            # Validate classification & missing_codes accounting (no-trade / suspended / newly listed)
            cls_obj = b_obj.get("classification")
            mc_obj = b_obj.get("missing_codes")
            if cls_obj is None:
                if publish_gate:
                    issues.append(f"tw_board_missing_classification:{b_upper}")
            elif not isinstance(cls_obj, dict):
                issues.append(f"tw_board_invalid_classification_type:{b_upper}")
            else:
                req_cls_keys = (
                    "no_quote_or_suspended_in_feed_count",
                    "absent_from_quote_feed_count",
                    "newly_listed_without_quote_count",
                    "missing_or_delisted_from_feed_count",
                    "in_quote_but_not_company_list_count",
                )
                cls_vals: dict[str, int] = {}
                cls_ok = True
                for ck in req_cls_keys:
                    cv = cls_obj.get(ck)
                    if not _is_strict_int(cv) or cv < 0:
                        issues.append(f"tw_board_invalid_classification_count:{b_upper}:{ck}={cv!r}")
                        cls_ok = False
                    else:
                        cls_vals[ck] = cv
                if cls_ok:
                    no_q = cls_vals["no_quote_or_suspended_in_feed_count"]
                    absent = cls_vals["absent_from_quote_feed_count"]
                    newly = cls_vals["newly_listed_without_quote_count"]
                    miss_del = cls_vals["missing_or_delisted_from_feed_count"]
                    unlisted = cls_vals["in_quote_but_not_company_list_count"]
                    if newly + miss_del != absent:
                        issues.append(
                            f"tw_board_classification_absent_mismatch:{b_upper}:{newly}+{miss_del}!={absent}"
                        )
                    if b_valid_cnt + no_q + absent != b_off_cnt:
                        issues.append(
                            f"tw_board_classification_total_mismatch:{b_upper}:valid({b_valid_cnt})+no_quote({no_q})+absent({absent})!=official({b_off_cnt})"
                        )
                    co_cnt = b_obj.get("official_company_common_count")
                    if _is_strict_int(co_cnt) and co_cnt + unlisted != b_off_cnt:
                        issues.append(
                            f"tw_board_company_union_mismatch:{b_upper}:company({co_cnt})+unlisted({unlisted})!=official({b_off_cnt})"
                        )

                    if mc_obj is not None:
                        if not isinstance(mc_obj, dict):
                            issues.append(f"tw_board_invalid_missing_codes_type:{b_upper}")
                        else:
                            for mc_key, exp_n, bucket in (
                                ("no_quote_or_suspended_in_feed", no_q, excused_no_trade[b_upper]),
                                ("newly_listed_without_quote", newly, excused_other[b_upper]),
                                ("missing_or_delisted_from_feed", miss_del, excused_other[b_upper]),
                            ):
                                lst = mc_obj.get(mc_key)
                                if lst is None:
                                    if exp_n > 0:
                                        issues.append(f"tw_board_missing_codes_list_absent:{b_upper}:{mc_key}(count={exp_n})")
                                    continue
                                if not isinstance(lst, list):
                                    issues.append(f"tw_board_invalid_missing_codes_list:{b_upper}:{mc_key}")
                                    continue
                                clean_lst = [str(x).strip() for x in lst if str(x).strip()]
                                if (exp_n <= 100 and len(clean_lst) != exp_n) or (
                                    exp_n > 100 and not (100 <= len(clean_lst) <= exp_n)
                                ):
                                    issues.append(
                                        f"tw_board_missing_codes_len_mismatch:{b_upper}:{mc_key}:len={len(clean_lst)}!=count={exp_n}"
                                    )
                                bucket.update(clean_lst)
                                if exp_n > len(clean_lst):
                                    excused_overflow[b_upper] += exp_n - len(clean_lst)
                    elif (no_q + absent) > 0 and publish_gate:
                        issues.append(f"tw_board_missing_codes_object_absent:{b_upper}")

        if all_boards_have_int_counts:
            bc_tot_off = bc.get("total_official_universe_count")
            if not _is_strict_int(bc_tot_off) or bc_tot_off != sum_b_off:
                issues.append(
                    f"tw_board_completeness_total_official_mismatch:recorded={bc_tot_off}!=sum_boards={sum_b_off}"
                )
            elif mf_official_cnt is not None and mf_official_cnt < bc_tot_off:
                issues.append(
                    f"tw_manifest_official_below_board_completeness:manifest={mf_official_cnt}<board_completeness={bc_tot_off}"
                )
            bc_tot_valid = bc.get("total_valid_parsed_rows")
            if bc_tot_valid is not None:
                if not _is_strict_int(bc_tot_valid) or bc_tot_valid != sum_b_valid:
                    issues.append(
                        f"tw_board_completeness_total_valid_mismatch:recorded={bc_tot_valid}!=sum_boards={sum_b_valid}"
                    )
                if _is_strict_int(bc_tot_valid) and len(off_by_code) != bc_tot_valid:
                    issues.append(
                        f"tw_official_total_count_mismatch:sqlite={len(off_by_code)}!=board_completeness={bc_tot_valid}"
                    )

        summary["board_completeness_verified"] = (len(issues) == bc_issues_before)

    # 2. Full-market TW dual-board publish-gate floors (matches run_tw_pipeline TWSE>=800, TPEX>=700, total>=1500)
    if publish_gate:
        for b_upper, min_q in TW_PUBLISH_GATE_MIN_BOARD_QUOTES.items():
            actual_b = len(off_codes_by_board[b_upper])
            if actual_b < min_q:
                issues.append(f"tw_official_board_count_below_min:{b_upper}:actual={actual_b}<min={min_q}")
            snap_b = len(snap_codes_by_board[b_upper])
            if snap_b < min_q:
                issues.append(f"tw_snapshot_board_count_below_min:{b_upper}:actual={snap_b}<min={min_q}")
        if len(off_by_code) < TW_PUBLISH_GATE_MIN_TOTAL_QUOTES:
            issues.append(
                f"tw_official_total_count_below_min:actual={len(off_by_code)}<min={TW_PUBLISH_GATE_MIN_TOTAL_QUOTES}"
            )

    # 3. Cross-check traceable SQLite tw_official_universe_cache (mandatory in publish_gate, checked whenever present)
    cache_issues_before = len(issues)
    twse_cache = load_tw_official_universe_cache(
        conn, "TWSE", expected_date=as_of_date, max_age_days=TW_OFFICIAL_UNIVERSE_CACHE_MAX_AGE_DAYS
    )
    tpex_cache = load_tw_official_universe_cache(
        conn, "TPEX", expected_date=as_of_date, max_age_days=TW_OFFICIAL_UNIVERSE_CACHE_MAX_AGE_DAYS
    )
    if publish_gate:
        if twse_cache is None:
            issues.append("tw_official_universe_cache_missing_or_invalid:TWSE")
        if tpex_cache is None:
            issues.append("tw_official_universe_cache_missing_or_invalid:TPEX")
    eff_cache_by_board: dict[str, set[str]] = {}
    if twse_cache is not None:
        eff_cache_by_board["TWSE"] = set(twse_cache["codes"])
    if tpex_cache is not None:
        eff_cache_by_board["TPEX"] = set(tpex_cache["codes"]) - eff_cache_by_board.get("TWSE", set())

    for b_upper, eff_codes in eff_cache_by_board.items():
        b_obj = bc_board_objs.get(b_upper)
        if b_obj is not None:
            co_cnt = b_obj.get("official_company_common_count")
            if _is_strict_int(co_cnt) and len(eff_codes) != co_cnt:
                issues.append(
                    f"tw_universe_cache_count_mismatch:{b_upper}:cache={len(eff_codes)}!=board_completeness={co_cnt}"
                )
            rec_sha = b_obj.get("official_company_codes_sha256")
            if isinstance(rec_sha, str) and rec_sha:
                comp_sha = _sha256_bytes("\n".join(sorted(eff_codes)).encode("utf-8"))
                if rec_sha != comp_sha:
                    issues.append(f"tw_universe_cache_codes_sha256_mismatch:{b_upper}")
        missing_from_daily = eff_codes - off_codes_by_board[b_upper]
        known_excused = excused_no_trade[b_upper] | excused_other[b_upper]
        unaccounted = sorted(missing_from_daily - known_excused)
        if len(unaccounted) > excused_overflow[b_upper]:
            issues.append(
                f"tw_official_unaccounted_missing_from_universe_cache:{b_upper}:{len(unaccounted)}({','.join(unaccounted[:5])})"
            )

    if eff_cache_by_board:
        summary["universe_cache_verified"] = (
            (len(issues) == cache_issues_before)
            and (not publish_gate or ("TWSE" in eff_cache_by_board and "TPEX" in eff_cache_by_board))
        )

    # 4. Per-symbol Exchange, Code Set, Official Raw Close <-> SQLite ohlcv_daily Raw Close & Adjust-Ratio Shard Parity
    missing_snap_by_board: dict[str, list[str]] = {"TWSE": [], "TPEX": []}
    active_contradiction_codes: list[str] = []
    overflow_used: dict[str, int] = {"TWSE": 0, "TPEX": 0}
    price_checked_n = 0

    for code, ys, st in valid_entries:
        exch = str(st.get("exchange") or "").strip().upper()
        if exch not in ("TWSE", "TPEX"):
            issues.append(f"tw_snapshot_invalid_exchange:{code}:{exch!r}")
            continue
        if (exch == "TWSE" and not ys.endswith(".TW")) or (exch == "TPEX" and not ys.endswith(".TWO")):
            issues.append(f"tw_exchange_yahoo_suffix_mismatch:{code}:exchange={exch},yahoo_symbol={ys}")

        off_row = off_by_code.get(code)
        db_bar = sqlite_latest.get(ys)
        if off_row is None:
            in_no_trade = code in excused_no_trade[exch]
            in_other_excused = code in excused_other[exch]
            is_as_of_bar = db_bar is not None and str(db_bar["trade_date"]) == as_of_date
            db_vol = float(db_bar.get("volume") or 0.0) if db_bar is not None else 0.0
            if in_no_trade or in_other_excused:
                if is_as_of_bar and (db_vol > 0.0 or not in_no_trade):
                    active_contradiction_codes.append(f"{code}({exch})")
            elif overflow_used[exch] < excused_overflow[exch] and (not is_as_of_bar or db_vol == 0.0):
                overflow_used[exch] += 1
            else:
                missing_snap_by_board[exch].append(code)
            continue

        if off_row["board"] != exch:
            issues.append(f"tw_official_exchange_mismatch:{code}:official={off_row['board']}!=snapshot={exch}")

        if db_bar is not None and str(db_bar["trade_date"]) == as_of_date:
            db_raw_c = float(db_bar["close"] or 0.0)
            off_raw_c = float(off_row["close"])
            raw_tol = max(0.03, abs(off_raw_c) * 1e-4)
            if abs(off_raw_c - db_raw_c) > raw_tol:
                issues.append(
                    f"tw_official_close_mismatch:{code}:official_raw={off_raw_c}!=sqlite_raw={db_raw_c}"
                )
            else:
                price_checked_n += 1

            # Cross-check adjusted shard close using existing adjust ratio (NEVER compare raw official close directly to adj_close!)
            db_adj_c = float(db_bar["adj_close"]) if db_bar.get("adj_close") else db_raw_c
            ratio = (db_adj_c / db_raw_c) if db_raw_c > 0 else 1.0
            exp_adj_c = round(off_raw_c * ratio, 2)
            sh_d1 = (shard_by_code.get(code) or {}).get("d1") or []
            if sh_d1 and str(sh_d1[-1][0]) == as_of_date:
                sh_c = float(sh_d1[-1][4])
                adj_tol = max(0.03, abs(exp_adj_c) * 1e-4)
                if abs(sh_c - exp_adj_c) > adj_tol:
                    issues.append(
                        f"tw_official_adjusted_shard_close_mismatch:{code}:official_adj={exp_adj_c}!=shard={sh_c}(ratio={ratio:.6f})"
                    )

    for b_upper in ("TWSE", "TPEX"):
        miss = sorted(missing_snap_by_board[b_upper])
        if miss:
            issues.append(f"tw_official_missing_snapshot_symbols:{b_upper}:{len(miss)}({','.join(miss[:5])})")
    if active_contradiction_codes:
        issues.append(
            f"tw_official_missing_active_symbol:{len(active_contradiction_codes)}({','.join(active_contradiction_codes[:5])}):classified_missing_but_traded_in_ohlcv"
        )

    # Also check raw close parity for any extra official-daily symbols present in ohlcv_daily on as_of_date (e.g. newly listed <25d)
    extra_off_codes = sorted(set(off_by_code.keys()) - seen_codes)
    if extra_off_codes:
        extra_ys_to_code = {
            f"{c}{'.TW' if off_by_code[c]['board'] == 'TWSE' else '.TWO'}": c for c in extra_off_codes
        }
        extra_ys_list = list(extra_ys_to_code.keys())
        for i in range(0, len(extra_ys_list), 400):
            batch = extra_ys_list[i : i + 400]
            ph = ",".join("?" for _ in batch)
            ex_rows = conn.execute(
                f"SELECT symbol, close FROM ohlcv_daily WHERE trade_date = ? AND symbol IN ({ph})",
                [as_of_date, *batch],
            ).fetchall()
            for r in ex_rows:
                c = extra_ys_to_code[r["symbol"]]
                db_raw_c = float(r["close"] or 0.0)
                off_raw_c = float(off_by_code[c]["close"])
                raw_tol = max(0.03, abs(off_raw_c) * 1e-4)
                if abs(off_raw_c - db_raw_c) > raw_tol:
                    issues.append(
                        f"tw_official_close_mismatch:{c}:official_raw={off_raw_c}!=sqlite_raw={db_raw_c}"
                    )
                else:
                    price_checked_n += 1

    summary["price_symbols_checked"] = price_checked_n
    return summary


def _verify_sqlite_content_parity(
    market: str,
    latest_payload: dict[str, Any],
    shard_by_code: dict[str, dict[str, Any]],
    *,
    db_path: Path | None,
    crypto_db_path: Path | None,
    manifest_entry: dict[str, Any] | None = None,
    now_utc: datetime | None = None,
    require_sqlite: bool = False,
    publish_gate: bool = False,
) -> dict[str, Any]:
    """Per-symbol SQLite <-> latest_{m}.json <-> chart shard (1D + 1H / 1D+4H+30M) & universe parity."""
    m = market.lower()
    issues: list[str] = []
    stocks = latest_payload.get("stocks") or []
    expected_symbols = len(stocks)
    mf_ent = manifest_entry if isinstance(manifest_entry, dict) else {}
    mf_counts = mf_ent.get("counts") if isinstance(mf_ent.get("counts"), dict) else {}
    raw_mf_off = mf_counts.get("official_universe_count")
    if raw_mf_off is None:
        raw_mf_off = mf_ent.get("symbols_requested")
    mf_official_cnt = raw_mf_off if (isinstance(raw_mf_off, int) and not isinstance(raw_mf_off, bool)) else None

    if m in ("tw", "us"):
        if db_path is None or not db_path.exists():
            return {
                "checked": False,
                "skipped_reason": "equities_db_not_present",
                "symbols_checked": 0,
                "expected_symbols": expected_symbols,
                "h1_symbols_checked": 0,
                "issues": [],
            }
        as_of_date = str(latest_payload.get("as_of_date") or "")
        conn = sqlite3.connect(str(db_path), timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            existing_tables = {
                r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "ohlcv_daily" not in existing_tables:
                return {
                    "checked": False,
                    "skipped_reason": "missing_ohlcv_daily_table",
                    "symbols_checked": 0,
                    "expected_symbols": expected_symbols,
                    "h1_symbols_checked": 0,
                    "issues": ["missing_table:ohlcv_daily"],
                }

            # Strictly verify complete & unique code / exchange / yahoo_symbol mapping across ALL stocks
            valid_entries: list[tuple[str, str, dict[str, Any]]] = []
            seen_ys: dict[str, str] = {}
            seen_codes: set[str] = set()
            for idx, st in enumerate(stocks):
                if not isinstance(st, dict):
                    issues.append(f"sqlite_parity_invalid_stock_entry:idx={idx}")
                    continue
                code = str(st.get("code") or "").strip()
                ys = str(st.get("yahoo_symbol") or "").strip()
                exch = str(st.get("exchange") or "").strip()
                if not code:
                    issues.append(f"sqlite_parity_missing_code:idx={idx}")
                    continue
                if code in seen_codes:
                    issues.append(f"sqlite_parity_duplicate_code:{code}")
                    continue
                seen_codes.add(code)
                if not exch:
                    issues.append(f"sqlite_parity_missing_exchange:{code}")
                if not ys:
                    issues.append(f"sqlite_parity_missing_yahoo_symbol:{code}")
                    continue
                if ys in seen_ys:
                    issues.append(f"sqlite_parity_duplicate_yahoo_symbol:{ys}({seen_ys[ys]},{code})")
                    continue
                seen_ys[ys] = code
                valid_entries.append((code, ys, st))

            all_ys = [ys for _, ys, _ in valid_entries]
            sqlite_latest: dict[str, dict[str, Any]] = {}
            for i in range(0, len(all_ys), 400):
                batch = all_ys[i : i + 400]
                ph = ",".join("?" for _ in batch)
                if as_of_date:
                    rows = conn.execute(
                        f"""
                        SELECT a.symbol, a.trade_date, a.open, a.high, a.low, a.close, a.adj_close, a.volume
                        FROM ohlcv_daily a
                        INNER JOIN (
                            SELECT symbol, MAX(trade_date) AS max_d
                            FROM ohlcv_daily
                            WHERE symbol IN ({ph}) AND trade_date <= ?
                            GROUP BY symbol
                        ) b ON a.symbol = b.symbol AND a.trade_date = b.max_d
                        """,
                        [*batch, as_of_date],
                    ).fetchall()
                else:
                    rows = conn.execute(
                        f"""
                        SELECT a.symbol, a.trade_date, a.open, a.high, a.low, a.close, a.adj_close, a.volume
                        FROM ohlcv_daily a
                        INNER JOIN (
                            SELECT symbol, MAX(trade_date) AS max_d
                            FROM ohlcv_daily
                            WHERE symbol IN ({ph})
                            GROUP BY symbol
                        ) b ON a.symbol = b.symbol AND a.trade_date = b.max_d
                        """,
                        batch,
                    ).fetchall()
                for r in rows:
                    sqlite_latest[r["symbol"]] = dict(r)

            # Load 1H SQLite cache for parity verification
            sqlite_1h_map: dict[str, list[tuple[int, float, float, float, float, float]]] = {}
            if "ohlcv_1h_cache" in existing_tables and all_ys:
                exp_1h_ms = int(expected_latest_closed_bar_utc(m, "1h", now_utc=now_utc).timestamp() * 1000) if now_utc else None
                for i in range(0, len(all_ys), 400):
                    batch = all_ys[i : i + 400]
                    ph = ",".join("?" for _ in batch)
                    h1_rows = conn.execute(
                        f"SELECT symbol, bars_json FROM ohlcv_1h_cache WHERE symbol IN ({ph})",
                        batch,
                    ).fetchall()
                    for r in h1_rows:
                        try:
                            raw_bars = json.loads(r["bars_json"] or "[]")
                        except Exception:
                            issues.append(f"sqlite_corrupt_1h_json:{r['symbol']}")
                            continue
                        parsed_bars: list[tuple[int, float, float, float, float, float]] = []
                        if isinstance(raw_bars, list):
                            for b in raw_bars:
                                bt = _extract_1h_bar_tuple(b)
                                if bt is None:
                                    continue
                                if exp_1h_ms is not None:
                                    try:
                                        if normalize_and_validate_bar_close_ms(m, "1h", bt[0] * 1000) > exp_1h_ms:
                                            continue
                                    except ValueError:
                                        continue
                                parsed_bars.append(bt)
                        sqlite_1h_map[r["symbol"]] = parsed_bars

            checked_n = 0
            h1_checked_n = 0
            for code, ys, st in valid_entries:
                db_bar = sqlite_latest.get(ys)
                ch = shard_by_code.get(code)
                if db_bar is None:
                    issues.append(f"sqlite_missing_symbol:{code}({ys})")
                    continue
                if not ch or not ch.get("d1"):
                    issues.append(f"shard_missing_d1:{code}")
                    continue
                sh_last = ch["d1"][-1]
                if str(sh_last[0]) != str(db_bar["trade_date"]):
                    issues.append(f"sqlite_shard_date_mismatch:{code}:db={db_bar['trade_date']}!=shard={sh_last[0]}")
                    continue
                raw_c = float(db_bar["close"] or 0.0)
                adj_c = float(db_bar["adj_close"]) if db_bar.get("adj_close") else raw_c
                ratio = (adj_c / raw_c) if raw_c > 0 else 1.0
                exp_o = round(float(db_bar["open"] or 0.0) * ratio, 2)
                exp_h = round(float(db_bar["high"] or 0.0) * ratio, 2)
                exp_l = round(float(db_bar["low"] or 0.0) * ratio, 2)
                exp_c = round(adj_c, 2)
                exp_v = round(float(db_bar["volume"] or 0.0), 0)
                if (
                    abs(float(sh_last[1]) - exp_o) > 0.03
                    or abs(float(sh_last[2]) - exp_h) > 0.03
                    or abs(float(sh_last[3]) - exp_l) > 0.03
                    or abs(float(sh_last[4]) - exp_c) > 0.03
                    or abs(float(sh_last[5]) - exp_v) > max(1.0, abs(exp_v) * 1e-4)
                ):
                    issues.append(
                        f"sqlite_shard_ohlcv_mismatch:{code}:db={[db_bar['trade_date'], exp_o, exp_h, exp_l, exp_c, exp_v]}!=shard={sh_last}"
                    )
                if "price" in st and st["price"] is not None:
                    exp_px = round(raw_c, 2)
                    if abs(float(st["price"]) - exp_px) > 0.03:
                        issues.append(f"sqlite_latest_price_mismatch:{code}:db={exp_px}!=latest={st['price']}")

                # 1H SQLite cache <-> chart shard h1 parity
                sh_h1 = ch.get("h1") or []
                db_h1 = sqlite_1h_map.get(ys) or []
                if sh_h1:
                    if not db_h1:
                        issues.append(f"sqlite_missing_1h_cache:{code}({ys})")
                    else:
                        sh_h1_last = sh_h1[-1]
                        db_h1_last = db_h1[-1]
                        if int(sh_h1_last[0]) != int(db_h1_last[0]):
                            issues.append(
                                f"sqlite_shard_1h_ts_mismatch:{code}:db={db_h1_last[0]}!=shard={sh_h1_last[0]}"
                            )
                        elif (
                            abs(float(sh_h1_last[1]) - db_h1_last[1]) > 0.03
                            or abs(float(sh_h1_last[2]) - db_h1_last[2]) > 0.03
                            or abs(float(sh_h1_last[3]) - db_h1_last[3]) > 0.03
                            or abs(float(sh_h1_last[4]) - db_h1_last[4]) > 0.03
                            or abs(float(sh_h1_last[5]) - db_h1_last[5]) > max(1.0, abs(db_h1_last[5]) * 1e-4)
                        ):
                            issues.append(f"sqlite_shard_1h_ohlcv_mismatch:{code}")
                        else:
                            h1_checked_n += 1
                elif len(db_h1) >= 5:
                    issues.append(f"shard_missing_1h_present_in_sqlite:{code}({ys}):db_bars={len(db_h1)}")

                checked_n += 1

            if checked_n != expected_symbols:
                issues.append(f"sqlite_symbols_checked_mismatch:checked={checked_n}!=expected={expected_symbols}")

            # Universe completeness check against SQLite (catches under-declared snapshot universe!)
            latest_ys_set = set(seen_ys.keys())
            dim_syms: set[str] = set()
            if "dim_securities" in existing_tables:
                dim_rows = conn.execute(
                    "SELECT DISTINCT yahoo_symbol FROM dim_securities WHERE market = ? AND status = 'ACTIVE'",
                    (m,),
                ).fetchall()
                dim_syms = {str(r[0]).strip() for r in dim_rows if r[0]}

            if m == "tw":
                mkt_where = "(symbol LIKE '%.TW' OR symbol LIKE '%.TWO') AND symbol NOT LIKE '^%'"
            else:
                us_etf_excl = (
                    {s["code"] for s in US_GICS_SECTORS}
                    | {s["code"] for s in US_SUBINDUSTRY_ETFS}
                    | set(EXTRA_BENCHMARK_SYMBOLS)
                )
                mkt_where = "symbol NOT LIKE '%.TW' AND symbol NOT LIKE '%.TWO' AND symbol NOT LIKE '^%' AND symbol NOT LIKE '%:%'"

            if as_of_date:
                daily_rows = conn.execute(
                    f"SELECT DISTINCT symbol FROM ohlcv_daily WHERE {mkt_where} AND trade_date <= ?",
                    (as_of_date,),
                ).fetchall()
                as_of_rows = conn.execute(
                    f"SELECT DISTINCT symbol FROM ohlcv_daily WHERE {mkt_where} AND trade_date = ?",
                    (as_of_date,),
                ).fetchall()
            else:
                daily_rows = conn.execute(f"SELECT DISTINCT symbol FROM ohlcv_daily WHERE {mkt_where}").fetchall()
                as_of_rows = []
            daily_syms = {str(r[0]).strip() for r in daily_rows if r[0]}
            as_of_syms = {str(r[0]).strip() for r in as_of_rows if r[0]}
            if m == "us":
                daily_syms -= us_etf_excl
                as_of_syms -= us_etf_excl

            sqlite_universe_syms = (dim_syms | as_of_syms) if dim_syms else daily_syms
            if mf_official_cnt is not None and len(sqlite_universe_syms) > mf_official_cnt:
                issues.append(
                    f"sqlite_universe_exceeds_manifest_official:sqlite={len(sqlite_universe_syms)}>manifest_official={mf_official_cnt}"
                )
            omitted_as_of = sorted(as_of_syms - latest_ys_set)
            if omitted_as_of:
                allowed_unexported = max(0, (mf_official_cnt or 0) - len(latest_ys_set))
                if mf_official_cnt is None or len(omitted_as_of) > allowed_unexported or len(latest_ys_set) == mf_official_cnt:
                    issues.append(
                        f"sqlite_as_of_symbols_omitted_from_snapshot:{len(omitted_as_of)}({','.join(omitted_as_of[:5])})"
                    )
            tw_official_parity: dict[str, Any] | None = None
            if m == "tw":
                tw_official_parity = _verify_tw_official_daily_parity(
                    conn,
                    existing_tables,
                    as_of_date=as_of_date,
                    latest_payload=latest_payload,
                    manifest_entry=mf_ent,
                    valid_entries=valid_entries,
                    seen_codes=seen_codes,
                    sqlite_latest=sqlite_latest,
                    shard_by_code=shard_by_code,
                    mf_official_cnt=mf_official_cnt,
                    require_sqlite=require_sqlite,
                    publish_gate=publish_gate,
                )
                if tw_official_parity.get("issues"):
                    issues.extend(tw_official_parity["issues"])

            out_parity: dict[str, Any] = {
                "checked": True,
                "symbols_checked": checked_n,
                "expected_symbols": expected_symbols,
                "h1_symbols_checked": h1_checked_n,
                "sqlite_universe_count": len(sqlite_universe_syms),
                "issues": issues[:50],
                "total_issues": len(issues),
            }
            if tw_official_parity is not None:
                out_parity["tw_official_daily_parity"] = {
                    **tw_official_parity,
                    "issues": tw_official_parity["issues"][:30],
                    "total_issues": len(tw_official_parity["issues"]),
                }
            return out_parity
        finally:
            conn.close()

    # Crypto SQLite parity
    if crypto_db_path is None or not crypto_db_path.exists():
        return {
            "checked": False,
            "skipped_reason": "crypto_db_not_present",
            "symbols_checked": 0,
            "expected_symbols": expected_symbols,
            "issues": [],
        }
    conn = sqlite3.connect(str(crypto_db_path), timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        existing_tables = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        if "crypto_klines" not in existing_tables:
            return {
                "checked": False,
                "skipped_reason": "missing_crypto_klines_table",
                "symbols_checked": 0,
                "expected_symbols": expected_symbols,
                "issues": ["missing_table:crypto_klines"],
            }
        syms = [str(s["code"]).strip() for s in stocks if isinstance(s, dict) and s.get("code")]
        checked_n = 0
        for iv, sh_key in (("1d", "d1"), ("4h", "h4"), ("30m", "m30")):
            db_last: dict[str, dict[str, Any]] = {}
            for i in range(0, len(syms), 300):
                batch = syms[i : i + 300]
                ph = ",".join("?" for _ in batch)
                rows = conn.execute(
                    f"""
                    SELECT a.symbol, a.open_time_ms, a.close_time_ms, a.open, a.high, a.low, a.close, a.volume
                    FROM crypto_klines a
                    INNER JOIN (
                        SELECT symbol, MAX(open_time_ms) AS max_ot
                        FROM crypto_klines
                        WHERE interval = ? AND symbol IN ({ph})
                        GROUP BY symbol
                    ) b ON a.symbol = b.symbol AND a.open_time_ms = b.max_ot
                    WHERE a.interval = ?
                    """,
                    [iv, *batch, iv],
                ).fetchall()
                for r in rows:
                    db_last[r["symbol"]] = dict(r)
            for sym in syms:
                bar = db_last.get(sym)
                ch = shard_by_code.get(sym)
                if bar is None:
                    issues.append(f"sqlite_missing_crypto_kline:{sym}:{iv}")
                    continue
                arr = (ch or {}).get(sh_key) or []
                if not arr:
                    issues.append(f"shard_missing_crypto_{sh_key}:{sym}")
                    continue
                sh_last = arr[-1]
                if iv == "1d":
                    exp_t: Any = datetime.fromtimestamp(int(bar["open_time_ms"]) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
                    if str(sh_last[0]) != exp_t:
                        issues.append(f"sqlite_shard_1d_date_mismatch:{sym}:db={exp_t}!=shard={sh_last[0]}")
                        continue
                else:
                    exp_t = int(bar["open_time_ms"]) // 1000
                    if int(sh_last[0]) != exp_t:
                        issues.append(f"sqlite_shard_{iv}_ts_mismatch:{sym}:db={exp_t}!=shard={sh_last[0]}")
                        continue
                if (
                    abs(float(sh_last[1]) - float(bar["open"])) > 1e-6 * max(1.0, abs(float(bar["open"])))
                    or abs(float(sh_last[2]) - float(bar["high"])) > 1e-6 * max(1.0, abs(float(bar["high"])))
                    or abs(float(sh_last[3]) - float(bar["low"])) > 1e-6 * max(1.0, abs(float(bar["low"])))
                    or abs(float(sh_last[4]) - float(bar["close"])) > 1e-6 * max(1.0, abs(float(bar["close"])))
                    or abs(float(sh_last[5]) - round(float(bar["volume"]), 4)) > max(1e-3, abs(float(bar["volume"])) * 1e-4)
                ):
                    issues.append(f"sqlite_shard_{iv}_ohlcv_mismatch:{sym}")
                if iv == "4h":
                    checked_n += 1
        if checked_n != expected_symbols:
            issues.append(f"sqlite_symbols_checked_mismatch:checked={checked_n}!=expected={expected_symbols}")
        if "crypto_symbols" in existing_tables and mf_official_cnt is not None:
            cr_uni = int(conn.execute("SELECT COUNT(DISTINCT symbol) FROM crypto_symbols").fetchone()[0] or 0)
            if cr_uni > mf_official_cnt:
                issues.append(f"sqlite_universe_exceeds_manifest_official:sqlite={cr_uni}>manifest_official={mf_official_cnt}")
        return {
            "checked": True,
            "symbols_checked": checked_n,
            "expected_symbols": expected_symbols,
            "issues": issues[:50],
            "total_issues": len(issues),
        }
    finally:
        conn.close()


def verify_market_snapshot_consistency(
    site_data_dir: Path,
    market: str,
    *,
    db_path: Path | None = None,
    crypto_db_path: Path | None = None,
    now_utc: datetime | None = None,
    expected_shards: int = EXPECTED_SHARDS,
    require_sqlite: bool = False,
    require_snapshot_evidence: bool = True,
    publish_gate: bool = False,
) -> dict[str, Any]:
    """Comprehensive P0-A snapshot content consistency verifier for a single market."""
    m = market.lower()
    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    issues: list[str] = []

    latest_path = site_data_dir / f"latest_{m}.json"
    if not latest_path.exists():
        return {
            "market": m,
            "status": "FAIL",
            "latest_count": 0,
            "shard_files": 0,
            "shard_symbol_count": 0,
            "issues": [f"missing:{latest_path.name}"],
        }

    try:
        latest = json.loads(latest_path.read_text(encoding="utf-8"))
        if not isinstance(latest, dict):
            raise ValueError("latest root is not dict")
    except Exception as exc:
        return {"market": m, "status": "FAIL", "issues": [f"corrupt_json:{latest_path.name}:{exc}"]}

    stocks = latest.get("stocks")
    if not isinstance(stocks, list):
        return {"market": m, "status": "FAIL", "issues": [f"invalid_stocks_list:{latest_path.name}"]}

    codes: set[str] = set()
    latest_by_code: dict[str, dict[str, Any]] = {}
    dup_latest: list[str] = []
    seen_yahoo_syms: dict[str, str] = {}
    missing_yahoo_syms: list[str] = []
    dup_yahoo_syms: list[str] = []
    missing_exchanges: list[str] = []
    for s in stocks:
        if not isinstance(s, dict) or not isinstance(s.get("code"), str) or not s["code"].strip():
            issues.append("invalid_stock_entry_in_latest")
            continue
        c = s["code"].strip()
        if c in codes:
            dup_latest.append(c)
        codes.add(c)
        latest_by_code[c] = s
        if m in ("tw", "us"):
            exch = s.get("exchange")
            if not isinstance(exch, str) or not exch.strip():
                missing_exchanges.append(c)
            ys = s.get("yahoo_symbol")
            if not isinstance(ys, str) or not ys.strip():
                missing_yahoo_syms.append(c)
            else:
                ys_clean = ys.strip()
                if ys_clean in seen_yahoo_syms and seen_yahoo_syms[ys_clean] != c:
                    dup_yahoo_syms.append(f"{ys_clean}({seen_yahoo_syms[ys_clean]},{c})")
                else:
                    seen_yahoo_syms[ys_clean] = c
    if dup_latest:
        issues.append(f"duplicate_symbols_in_latest:{len(dup_latest)}")
    if missing_exchanges:
        issues.append(f"missing_exchange_in_latest:{len(missing_exchanges)}({','.join(missing_exchanges[:5])})")
    if missing_yahoo_syms:
        issues.append(f"missing_yahoo_symbol_in_latest:{len(missing_yahoo_syms)}({','.join(missing_yahoo_syms[:5])})")
    if dup_yahoo_syms:
        issues.append(f"duplicate_yahoo_symbol_in_latest:{len(dup_yahoo_syms)}({','.join(dup_yahoo_syms[:5])})")
    if not codes:
        issues.append(f"empty_stocks_in_latest:{m}")

    # Expected closed boundaries at `now` for full historical bar & boundary validation
    if m in ("tw", "us"):
        tz = ZoneInfo("Asia/Taipei" if m == "tw" else "America/New_York")
        cal_exp_1d_dt = expected_latest_closed_bar_utc(m, "1d", now_utc=now)
        cal_exp_1d_date = cal_exp_1d_dt.astimezone(tz).date().isoformat()
        cal_exp_1h_dt = expected_latest_closed_bar_utc(m, "1h", now_utc=now)
        cal_exp_1h_ms = int(cal_exp_1h_dt.timestamp() * 1000)
        cal_exp_4h_ms = None
        cal_exp_30m_ms = None
    else:
        cal_exp_1d_dt = expected_latest_closed_bar_utc("crypto", "1d", now_utc=now)
        cal_exp_1d_date = (cal_exp_1d_dt - timedelta(days=1)).date().isoformat()
        cal_exp_1h_ms = None
        cal_exp_4h_ms = int(expected_latest_closed_bar_utc("crypto", "4h", now_utc=now).timestamp() * 1000)
        cal_exp_30m_ms = int(expected_latest_closed_bar_utc("crypto", "30m", now_utc=now).timestamp() * 1000)

    # 1. Exact 32 shards check (s0.json..s31.json) + top.json + FULL historical OHLCV validation
    chart_dir = site_data_dir / "charts" / m
    shard_objs_by_idx: dict[int, dict[str, Any]] = {}
    shard_bytes_by_idx: dict[int, bytes] = {}
    shard_by_code: dict[str, dict[str, Any]] = {}
    dup_shard_codes: list[str] = []
    wrong_bucket_codes: list[str] = []
    schema_errors: list[str] = []

    if not chart_dir.exists():
        issues.append(f"missing_chart_dir:charts/{m}")
    else:
        existing_s_files = {p.name for p in chart_dir.glob("s*.json")}
        expected_s_files = {f"s{i}.json" for i in range(expected_shards)}
        missing_shards = sorted(expected_s_files - existing_s_files)
        extra_shards = sorted(existing_s_files - expected_s_files)
        if missing_shards:
            issues.append(f"missing_shards:{len(missing_shards)}_of_{expected_shards}({','.join(missing_shards[:5])})")
        if extra_shards:
            issues.append(f"unexpected_shards:{','.join(extra_shards[:5])}")

        for idx in range(expected_shards):
            sp = chart_dir / f"s{idx}.json"
            if not sp.exists():
                continue
            raw_b = sp.read_bytes()
            shard_bytes_by_idx[idx] = raw_b
            try:
                obj = json.loads(raw_b.decode("utf-8"))
                if not isinstance(obj, dict):
                    issues.append(f"shard_not_dict:s{idx}.json")
                    continue
            except Exception as exc:
                issues.append(f"shard_corrupt_json:s{idx}.json:{exc}")
                continue
            shard_objs_by_idx[idx] = obj
            for sym, entry in obj.items():
                if sym in shard_by_code:
                    dup_shard_codes.append(sym)
                if _shard_for_code(sym, expected_shards) != idx:
                    wrong_bucket_codes.append(f"{sym}@s{idx}")
                if sym in latest_by_code and latest_by_code[sym].get("sh") is not None:
                    if latest_by_code[sym]["sh"] != idx:
                        wrong_bucket_codes.append(f"{sym}:latest_sh={latest_by_code[sym]['sh']}!=s{idx}")
                if not isinstance(entry, dict):
                    schema_errors.append(f"{sym}:entry_not_dict")
                    continue
                d1 = entry.get("d1")
                if not isinstance(d1, list) or len(d1) == 0:
                    schema_errors.append(f"{sym}:missing_or_empty_d1")
                else:
                    ok_s, err_s = _validate_ohlcv_series(
                        d1,
                        market=m,
                        tf="1d",
                        expect_date_str=True,
                        max_date_str=cal_exp_1d_date,
                    )
                    if not ok_s:
                        schema_errors.append(f"{sym}:d1:{err_s}")
                if m == "crypto":
                    for tf_k, tf_n, step_s, max_ms in (
                        ("h4", "4h", 14400, cal_exp_4h_ms),
                        ("m30", "30m", 1800, cal_exp_30m_ms),
                    ):
                        arr = entry.get(tf_k)
                        if not isinstance(arr, list) or len(arr) == 0:
                            schema_errors.append(f"{sym}:missing_or_empty_{tf_k}")
                        else:
                            ok_s, err_s = _validate_ohlcv_series(
                                arr,
                                market="crypto",
                                tf=tf_n,
                                expect_date_str=False,
                                crypto_step_sec=step_s,
                                max_close_ms=max_ms,
                            )
                            if not ok_s:
                                schema_errors.append(f"{sym}:{tf_k}:{err_s}")
                else:
                    h1 = entry.get("h1")
                    if h1 is not None:
                        if not isinstance(h1, list):
                            schema_errors.append(f"{sym}:invalid_h1_type")
                        elif len(h1) > 0:
                            ok_s, err_s = _validate_ohlcv_series(
                                h1,
                                market=m,
                                tf="1h",
                                expect_date_str=False,
                                max_close_ms=cal_exp_1h_ms,
                            )
                            if not ok_s:
                                schema_errors.append(f"{sym}:h1:{err_s}")
                shard_by_code[sym] = entry

    if dup_shard_codes:
        issues.append(f"duplicate_symbols_across_shards:{len(dup_shard_codes)}({','.join(dup_shard_codes[:5])})")
    if wrong_bucket_codes:
        issues.append(f"wrong_shard_bucket:{len(wrong_bucket_codes)}({','.join(wrong_bucket_codes[:5])})")
    if schema_errors:
        issues.append(f"shard_schema_errors:{len(schema_errors)}({','.join(schema_errors[:5])})")

    shard_codes = set(shard_by_code.keys())
    if codes != shard_codes:
        issues.append(
            f"shard_symbol_set_mismatch:latest={len(codes)},shards={len(shard_codes)},"
            f"missing={len(codes - shard_codes)},extra={len(shard_codes - codes)}"
        )

    top_path = chart_dir / "top.json"
    top_bytes = b""
    if not top_path.exists():
        issues.append(f"missing_top_bundle:{m}")
    else:
        top_bytes = top_path.read_bytes()
        try:
            top_obj = json.loads(top_bytes.decode("utf-8"))
            if not isinstance(top_obj, dict):
                issues.append(f"corrupt_top_bundle:{m}")
            else:
                extra_top = set(top_obj.keys()) - codes
                if extra_top:
                    issues.append(f"top_bundle_extra_symbols:{len(extra_top)}")
                for tc, tv in top_obj.items():
                    if tc in shard_by_code and tv != shard_by_code[tc]:
                        issues.append(f"top_bundle_diverges_from_shard:{tc}")
                        break
        except Exception as exc:
            issues.append(f"corrupt_top_bundle:{m}:{exc}")

    index_count = None
    if m == "crypto":
        idx_path = site_data_dir / "crypto_chart_index.json"
        if not idx_path.exists():
            issues.append("missing:crypto_chart_index.json")
        else:
            try:
                idx = json.loads(idx_path.read_text(encoding="utf-8"))
                idx_syms = idx.get("symbols") or {}
                if not isinstance(idx_syms, dict):
                    issues.append("corrupt:crypto_chart_index.json")
                else:
                    index_count = len(idx_syms)
                    if set(idx_syms.keys()) != codes:
                        issues.append(f"index_mismatch:latest={len(codes)},index={len(idx_syms)}")
                    else:
                        for sym, meta in idx_syms.items():
                            if isinstance(meta, dict):
                                if meta.get("sh") != _shard_for_code(sym, expected_shards):
                                    issues.append(f"index_wrong_shard:{sym}")
                                    break
                                ch = shard_by_code.get(sym) or {}
                                if meta.get("bars_1d") is not None and meta["bars_1d"] != len(ch.get("d1") or []):
                                    issues.append(f"index_bars_1d_mismatch:{sym}")
                                    break
                                if meta.get("bars_4h") is not None and meta["bars_4h"] != len(ch.get("h4") or []):
                                    issues.append(f"index_bars_4h_mismatch:{sym}")
                                    break
                                if meta.get("bars_30m") is not None and meta["bars_30m"] != len(ch.get("m30") or []):
                                    issues.append(f"index_bars_30m_mismatch:{sym}")
                                    break
            except Exception as exc:
                issues.append(f"corrupt:crypto_chart_index.json:{exc}")

    # 2. Manifest cross-validation + actual symbol set + FULL shard count/freshness recomputation (1D+1H / 1D+4H+30M)
    manifest_path = site_data_dir / "manifest.json"
    mf_val = validate_manifest_fail_closed(manifest_path, m, now_utc=now, actual_symbol_set=codes)
    if not mf_val.get("manifest_valid"):
        issues.append(f"manifest_invalid:{mf_val.get('reason')}")

    manifest_entry: dict[str, Any] = {}
    if manifest_path.exists():
        try:
            mf_root = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(mf_root, dict) and isinstance(mf_root.get("markets"), dict) and isinstance(mf_root["markets"].get(m), dict):
                manifest_entry = mf_root["markets"][m]
        except Exception:
            manifest_entry = {}

    # Cross-check as_of_date / as_of_4h_utc between latest_{m}.json and manifest
    latest_aod = latest.get("as_of_date")
    mf_aod = manifest_entry.get("as_of_date")
    if mf_aod and latest_aod and str(mf_aod) != str(latest_aod):
        issues.append(f"as_of_date_mismatch:manifest={mf_aod}!=latest={latest_aod}")
    if m == "crypto":
        latest_4h = latest.get("as_of_4h_utc")
        mf_4h = manifest_entry.get("as_of_4h_utc") or manifest_entry.get("market_data_as_of_utc")
        if mf_4h and latest_4h and parse_utc_iso(str(mf_4h)) != parse_utc_iso(str(latest_4h)):
            issues.append(f"as_of_4h_mismatch:manifest={mf_4h}!=latest={latest_4h}")

    def _check_tf_count(tf_label: str, field_name: str, mf_tf_obj: dict[str, Any], actual_val: int) -> None:
        mf_v = mf_tf_obj.get(field_name)
        if isinstance(mf_v, int) and not isinstance(mf_v, bool) and mf_v != actual_val:
            issues.append(f"shard_{tf_label}_{field_name}_mismatch:manifest={mf_v}!=actual_shards={actual_val}")

    # Recompute actual valid, history-sufficient, fresh, stale, future, scannable counts & latest closes from shards!
    if shard_by_code:
        by_tf = ((manifest_entry.get("timeframe_validation") or {}).get("by_timeframe") or {})
        if m in ("tw", "us"):
            exp_1d_date = str(latest_aod or cal_exp_1d_date)
            d1_valid = 0
            d1_hist = 0
            d1_fresh = 0
            d1_future = 0
            shard_max_d1_date: str | None = None

            h1_valid = 0
            h1_hist = 0
            h1_fresh = 0
            h1_future = 0
            h1_scannable = 0
            h1_max_close_ms = 0

            for ch in shard_by_code.values():
                d1_arr = ch.get("d1")
                if isinstance(d1_arr, list) and d1_arr:
                    d1_valid += 1
                    if len(d1_arr) >= 25:
                        d1_hist += 1
                    last_d = str(d1_arr[-1][0])[:10]
                    if shard_max_d1_date is None or last_d > shard_max_d1_date:
                        shard_max_d1_date = last_d
                    if last_d == exp_1d_date:
                        d1_fresh += 1
                    elif last_d > exp_1d_date:
                        d1_future += 1

                h1_arr = ch.get("h1")
                if isinstance(h1_arr, list) and len(h1_arr) >= 5:
                    h1_valid += 1
                    has_h1_hist = len(h1_arr) >= STRUCTURE_MIN_CLOSED_BARS
                    if has_h1_hist:
                        h1_hist += 1
                    try:
                        c_ms = normalize_and_validate_bar_close_ms(m, "1h", int(h1_arr[-1][0]) * 1000)
                    except (ValueError, TypeError):
                        h1_future += 1
                        continue
                    if c_ms > h1_max_close_ms:
                        h1_max_close_ms = c_ms
                    if cal_exp_1h_ms is not None and c_ms == cal_exp_1h_ms:
                        h1_fresh += 1
                        if has_h1_hist:
                            h1_scannable += 1
                    elif cal_exp_1h_ms is not None and c_ms > cal_exp_1h_ms:
                        h1_future += 1

            d1_stale = max(0, d1_valid - d1_fresh - d1_future)
            h1_stale = max(0, h1_valid - h1_fresh - h1_future)
            actual_h1_max_iso = (
                to_utc_iso(datetime.fromtimestamp(h1_max_close_ms / 1000.0, tz=timezone.utc))
                if h1_max_close_ms > 0
                else None
            )

            if latest_aod and shard_max_d1_date and shard_max_d1_date != str(latest_aod):
                issues.append(f"shard_last_bar_date_mismatch:latest_as_of={latest_aod}!=shard_max_d1={shard_max_d1_date}")

            mf_1d = by_tf.get("1d") or {}
            _check_tf_count("1d", "valid_symbols", mf_1d, d1_valid)
            _check_tf_count("1d", "history_sufficient_symbols", mf_1d, d1_hist)
            _check_tf_count("1d", "fresh_symbols", mf_1d, d1_fresh)
            _check_tf_count("1d", "stale_symbols", mf_1d, d1_stale)
            _check_tf_count("1d", "future_anomaly_symbols", mf_1d, d1_future)

            mf_1h = by_tf.get("1h") or {}
            _check_tf_count("1h", "valid_symbols", mf_1h, h1_valid)
            _check_tf_count("1h", "history_sufficient_symbols", mf_1h, h1_hist)
            _check_tf_count("1h", "fresh_symbols", mf_1h, h1_fresh)
            _check_tf_count("1h", "stale_symbols", mf_1h, h1_stale)
            _check_tf_count("1h", "future_anomaly_symbols", mf_1h, h1_future)
            _check_tf_count("1h", "structure_scannable_symbols", mf_1h, h1_scannable)

            mf_1h_latest_raw = mf_1h.get("latest_closed_bar_utc")
            if mf_1h_latest_raw is not None or actual_h1_max_iso is not None:
                mf_1h_dt = parse_utc_iso(str(mf_1h_latest_raw)) if isinstance(mf_1h_latest_raw, str) else None
                act_1h_dt = parse_utc_iso(actual_h1_max_iso) if actual_h1_max_iso else None
                if mf_1h_dt != act_1h_dt:
                    issues.append(
                        f"shard_1h_latest_bar_mismatch:manifest={mf_1h_latest_raw}!=actual_shards={actual_h1_max_iso}"
                    )
        else:
            for tf_name, sh_key, step_s in (("1d", "d1", 86400), ("4h", "h4", 14400), ("30m", "m30", 1800)):
                tf_obj = by_tf.get(tf_name) or {}
                exp_iso = tf_obj.get("expected_closed_bar_utc")
                exp_dt = parse_utc_iso(exp_iso) if isinstance(exp_iso, str) else expected_latest_closed_bar_utc("crypto", tf_name, now_utc=now)
                if exp_dt is None:
                    continue
                exp_open_s = int(exp_dt.timestamp()) - step_s
                exp_open_date = (exp_dt - timedelta(days=1)).date().isoformat()
                tf_valid = 0
                tf_hist = 0
                tf_fresh = 0
                tf_future = 0
                tf_scannable = 0
                for ch in shard_by_code.values():
                    arr = ch.get(sh_key)
                    if not isinstance(arr, list) or not arr:
                        continue
                    tf_valid += 1
                    has_hist = len(arr) >= STRUCTURE_MIN_CLOSED_BARS
                    if has_hist:
                        tf_hist += 1
                    if tf_name == "1d":
                        last_d = str(arr[-1][0])[:10]
                        if last_d == exp_open_date:
                            tf_fresh += 1
                            if has_hist:
                                tf_scannable += 1
                        elif last_d > exp_open_date:
                            tf_future += 1
                    else:
                        last_ts = int(arr[-1][0])
                        if last_ts == exp_open_s:
                            tf_fresh += 1
                            if has_hist:
                                tf_scannable += 1
                        elif last_ts > exp_open_s:
                            tf_future += 1
                tf_stale = max(0, tf_valid - tf_fresh - tf_future)
                _check_tf_count(tf_name, "valid_symbols", tf_obj, tf_valid)
                _check_tf_count(tf_name, "history_sufficient_symbols", tf_obj, tf_hist)
                _check_tf_count(tf_name, "fresh_symbols", tf_obj, tf_fresh)
                _check_tf_count(tf_name, "stale_symbols", tf_obj, tf_stale)
                _check_tf_count(tf_name, "future_anomaly_symbols", tf_obj, tf_future)
                if tf_name == "4h":
                    _check_tf_count(tf_name, "structure_scannable_symbols", tf_obj, tf_scannable)

    # Verify mandatory cryptographic snapshot_id & snapshot_evidence binding BOTH manifest and latest
    mf_snap_id = manifest_entry.get("snapshot_id")
    lat_snap_id = latest.get("snapshot_id")
    if require_snapshot_evidence:
        if not isinstance(mf_snap_id, str) or not mf_snap_id.strip():
            issues.append("missing_snapshot_id_in_manifest")
        if not isinstance(lat_snap_id, str) or not lat_snap_id.strip():
            issues.append("missing_snapshot_id_in_latest")
    if (mf_snap_id is not None or lat_snap_id is not None) and mf_snap_id != lat_snap_id:
        issues.append(f"snapshot_id_mismatch:manifest={mf_snap_id}!=latest={lat_snap_id}")

    mf_ev = manifest_entry.get("snapshot_evidence")
    lat_ev = latest.get("snapshot_evidence")
    if require_snapshot_evidence:
        if not isinstance(mf_ev, dict):
            issues.append("missing_snapshot_evidence_in_manifest")
        if not isinstance(lat_ev, dict):
            issues.append("missing_snapshot_evidence_in_latest")
    if isinstance(mf_ev, dict) and isinstance(lat_ev, dict) and mf_ev != lat_ev:
        issues.append("snapshot_evidence_mismatch_manifest_vs_latest")

    recorded_ev = mf_ev if mf_ev is not None else lat_ev
    if recorded_ev is not None:
        if not isinstance(recorded_ev, dict):
            issues.append("invalid_snapshot_evidence_type")
        else:
            as_of_key = str(latest.get("as_of_4h_utc") if m == "crypto" else latest.get("as_of_date") or "")
            recomputed_ev = compute_snapshot_evidence(
                m,
                as_of_key,
                stocks,
                shard_objs_by_idx,
                shard_bytes_by_idx,
                top_bytes,
                expected_shards=expected_shards,
            )
            if recorded_ev.get("snapshot_id") != recomputed_ev["snapshot_id"]:
                issues.append(
                    f"snapshot_evidence_id_mismatch:recorded={recorded_ev.get('snapshot_id')}!=recomputed={recomputed_ev['snapshot_id']}"
                )
            if recorded_ev.get("symbol_last_bar_digest") != recomputed_ev["symbol_last_bar_digest"]:
                issues.append("snapshot_symbol_last_bar_digest_mismatch")
            if recorded_ev.get("latest_symbols_sha256") != recomputed_ev["latest_symbols_sha256"]:
                issues.append("snapshot_symbols_sha256_mismatch")
            if recorded_ev.get("shard_sha256") != recomputed_ev["shard_sha256"]:
                issues.append("snapshot_shard_sha256_mismatch")
            if recorded_ev.get("top_sha256") != recomputed_ev["top_sha256"]:
                issues.append("snapshot_top_sha256_mismatch")
            if recorded_ev.get("latest_symbols_count") != recomputed_ev["latest_symbols_count"]:
                issues.append("snapshot_latest_symbols_count_mismatch")
            if recorded_ev.get("num_shards") != recomputed_ev["num_shards"]:
                issues.append("snapshot_num_shards_mismatch")

    # 3. Per-symbol SQLite <-> latest <-> shard content parity (1D + 1H + universe + TW official daily check)
    sqlite_parity = _verify_sqlite_content_parity(
        m,
        latest,
        shard_by_code,
        db_path=db_path,
        crypto_db_path=crypto_db_path,
        manifest_entry=manifest_entry,
        now_utc=now,
        require_sqlite=require_sqlite,
        publish_gate=publish_gate,
    )
    if require_sqlite and not sqlite_parity.get("checked"):
        issues.append(f"sqlite_parity_unchecked:{sqlite_parity.get('skipped_reason')}")
    if sqlite_parity.get("issues"):
        issues.extend(sqlite_parity["issues"][:30])

    return {
        "market": m,
        "status": "PASS" if not issues else "FAIL",
        "latest_count": len(stocks),
        "shard_files": len(shard_objs_by_idx),
        "expected_shards": expected_shards,
        "shard_symbol_count": len(shard_codes),
        "index_count": index_count,
        "snapshot_id": mf_snap_id or lat_snap_id,
        "manifest_valid": mf_val.get("manifest_valid"),
        "manifest_freshness_status": mf_val.get("freshness_status"),
        "sqlite_content_parity": sqlite_parity,
        "issues": issues,
    }


def _check_market_files(site_data_dir: Path, market: str) -> dict[str, Any]:
    """Backward-compatible alias delegating to strict V2.3.2 snapshot consistency verifier."""
    return verify_market_snapshot_consistency(site_data_dir, market)


def _verify_isolated_data_live_and_http(site_dir: Path, markets: list[str] | None = None) -> dict[str, Any]:
    """Run actual publish_data_live.sh against a temp bare Git remote + serve via local HTTP."""
    script_src = REPO_ROOT / "scripts" / "publish_data_live.sh"
    target_markets = list(markets or ["tw", "us"])
    scope_csv = ",".join(sorted(set(target_markets) | {"global"}))

    with tempfile.TemporaryDirectory(prefix="mr-chain-verify-") as tmp:
        root = Path(tmp)
        bare = root / "origin.git"
        work = root / "repo"
        subprocess.run(["git", "init", "--bare", "-q", str(bare)], check=True)
        subprocess.run(["git", "init", "-q", str(work)], check=True)
        subprocess.run(["git", "-C", str(work), "config", "user.name", "Chain Verifier"], check=True)
        subprocess.run(["git", "-C", str(work), "config", "user.email", "verify@local"], check=True)
        subprocess.run(["git", "-C", str(work), "remote", "add", "origin", str(bare)], check=True)

        (work / "scripts").mkdir(parents=True)
        shutil.copy2(script_src, work / "scripts" / "publish_data_live.sh")
        os.symlink(str(REPO_ROOT / "etl"), str(work / "etl"))
        (work / "README.md").write_text("chain-verify\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(work), "add", "README.md", "scripts"], check=True)
        subprocess.run(["git", "-C", str(work), "commit", "-q", "-m", "init"], check=True)
        subprocess.run(["git", "-C", str(work), "push", "-q", "origin", "HEAD:main"], check=True)

        # 1. Bootstrap restore (EMPTY) -> copy current site/data -> publish scoped snapshot
        subprocess.run(
            ["bash", "scripts/publish_data_live.sh", "restore"],
            cwd=str(work),
            check=True,
            capture_output=True,
            text=True,
        )
        shutil.rmtree(work / "site" / "data", ignore_errors=True)
        shutil.copytree(site_dir / "data", work / "site" / "data")
        subprocess.run(
            ["bash", "scripts/publish_data_live.sh", "publish", "seed full snapshot", scope_csv],
            cwd=str(work),
            check=True,
            capture_output=True,
            text=True,
        )

        # 2. Cross-market isolation check: mutate primary market + a peer market, publish ONLY primary market
        primary_m = "crypto" if "crypto" in target_markets else target_markets[0]
        peer_m = "tw" if primary_m != "tw" else "us"
        subprocess.run(
            ["bash", "scripts/publish_data_live.sh", "restore"],
            cwd=str(work),
            check=True,
            capture_output=True,
            text=True,
        )
        peer_latest = work / "site" / "data" / f"latest_{peer_m}.json"
        orig_peer = peer_latest.read_bytes() if peer_latest.exists() else b""
        if orig_peer:
            peer_latest.write_text('{"corrupted_out_of_scope":true}', encoding="utf-8")
        mf_path = work / "site" / "data" / "manifest.json"
        mf_obj = json.loads(mf_path.read_text(encoding="utf-8"))
        mf_obj.setdefault("markets", {}).setdefault(primary_m, {})["chain_verify_marker"] = f"{primary_m}_only_ok"
        mf_obj.setdefault("markets", {}).setdefault(peer_m, {})["chain_verify_marker"] = "SHOULD_NOT_LEAK"
        mf_path.write_text(json.dumps(mf_obj), encoding="utf-8")

        subprocess.run(
            ["bash", "scripts/publish_data_live.sh", "publish", f"{primary_m} scoped update", primary_m],
            cwd=str(work),
            check=True,
            capture_output=True,
            text=True,
        )

        # 3. Restore from data-live into a fresh directory (simulating deploy-pages.yml)
        deploy_dir = root / "pages_build"
        deploy_dir.mkdir()
        subprocess.run(["git", "init", "-q", str(deploy_dir)], check=True)
        subprocess.run(["git", "-C", str(deploy_dir), "remote", "add", "origin", str(bare)], check=True)
        (deploy_dir / "scripts").mkdir()
        shutil.copy2(script_src, deploy_dir / "scripts" / "publish_data_live.sh")
        os.symlink(str(REPO_ROOT / "etl"), str(deploy_dir / "etl"))
        subprocess.run(
            ["bash", "scripts/publish_data_live.sh", "restore"],
            cwd=str(deploy_dir),
            check=True,
            capture_output=True,
            text=True,
        )

        restored_mf = json.loads((deploy_dir / "site" / "data" / "manifest.json").read_text(encoding="utf-8"))
        restored_peer_path = deploy_dir / "site" / "data" / f"latest_{peer_m}.json"
        restored_peer = restored_peer_path.read_bytes() if restored_peer_path.exists() else b""
        isolation_ok = (
            restored_mf.get("markets", {}).get(primary_m, {}).get("chain_verify_marker") == f"{primary_m}_only_ok"
            and restored_mf.get("markets", {}).get(peer_m, {}).get("chain_verify_marker") != "SHOULD_NOT_LEAK"
            and (not orig_peer or restored_peer == orig_peer)
        )

        # 4. Serve restored Pages artifact over local HTTP and fetch key endpoints
        class _QuietServer(http.server.ThreadingHTTPServer):
            allow_reuse_address = True

        class _QuietHandler(http.server.SimpleHTTPRequestHandler):
            def __init__(self, *a: Any, **kw: Any) -> None:
                super().__init__(*a, directory=str(deploy_dir / "site"), **kw)

            def log_message(self, fmt: str, *args: Any) -> None:
                pass

        srv = _QuietServer(("127.0.0.1", 0), _QuietHandler)
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        http_results: dict[str, Any] = {}
        try:
            rel_candidates = ["data/manifest.json"] + [f"data/latest_{m}.json" for m in target_markets]
            if "crypto" in target_markets:
                rel_candidates.append("data/crypto_chart_index.json")
            for rel in rel_candidates:
                if not (deploy_dir / "site" / rel).exists():
                    continue
                url = f"http://127.0.0.1:{port}/{rel}"
                with urllib.request.urlopen(url, timeout=5) as resp:
                    body = resp.read()
                    parsed = json.loads(body.decode("utf-8"))
                    http_results[rel] = {"http_status": resp.status, "bytes": len(body), "json_ok": isinstance(parsed, dict)}
        finally:
            srv.shutdown()
            srv.server_close()

        return {
            "status": "PASS" if (isolation_ok and http_results and all(v["http_status"] == 200 and v["json_ok"] for v in http_results.values())) else "FAIL",
            "cross_market_isolation_ok": isolation_ok,
            "http_endpoints": http_results,
        }


def _probe_live_pages_readonly() -> dict[str, Any]:
    try:
        req = urllib.request.Request(LIVE_PAGES_MANIFEST_URL, headers={"User-Agent": "MarketRadarP0Verifier/2.3.2"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = resp.read()
            mf = json.loads(body.decode("utf-8"))
            summary = {}
            for m, ent in (mf.get("markets") or {}).items():
                summary[m] = {
                    "as_of_date": ent.get("as_of_date"),
                    "latest_closed_candle_utc": ent.get("latest_closed_candle_utc"),
                    "freshness_status": ent.get("freshness_status"),
                    "data_lag_hours": ent.get("data_lag_hours"),
                    "api_status": ent.get("api_status"),
                    "symbols_succeeded": ent.get("symbols_succeeded"),
                }
            return {
                "url": LIVE_PAGES_MANIFEST_URL,
                "http_status": resp.status,
                "bytes": len(body),
                "generated_at_utc": mf.get("generated_at_utc"),
                "markets": summary,
            }
    except Exception as exc:
        return {"url": LIVE_PAGES_MANIFEST_URL, "error": str(exc)}


def run_verification(
    *,
    market: str = "all",
    check_live_pages: bool = False,
    site_data_dir: Path | None = None,
    db_path: Path | None = None,
    crypto_db_path: Path | None = None,
    run_git_chain: bool = True,
    require_sqlite: bool = False,
    publish_gate: bool = False,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    now_dt = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    sdata_dir = Path(site_data_dir) if site_data_dir is not None else SITE_DATA_DIR
    sdir = sdata_dir.parent
    eq_db = Path(db_path) if db_path is not None else DB_PATH
    cr_db = Path(crypto_db_path) if crypto_db_path is not None else CRYPTO_DB_PATH
    manifest_path = sdata_dir / "manifest.json"

    m_arg = market.lower()
    if m_arg == "all":
        target_markets = ["tw", "us"]
    elif m_arg in ("tw", "us", "crypto"):
        target_markets = [m_arg]
    else:
        raise ValueError(f"Unsupported --market value: {market}")

    need_eq_db = any(m in ("tw", "us") for m in target_markets)
    need_cr_db = "crypto" in target_markets

    sqlite_checks: dict[str, Any] = {}
    if need_eq_db:
        sqlite_checks["equities_db"] = _check_sqlite(
            eq_db,
            ["dim_securities", "ohlcv_daily", "ohlcv_1h_cache", "tw_official_daily", "pipeline_runs"],
        )
    if need_cr_db:
        sqlite_checks["crypto_db"] = _check_sqlite(
            cr_db,
            ["crypto_symbols", "crypto_klines", "crypto_oi_snapshots", "crypto_rs_history", "structure_watermarks", "structure_events"],
        )

    file_checks = {
        m: verify_market_snapshot_consistency(
            sdata_dir,
            m,
            db_path=eq_db if m in ("tw", "us") else None,
            crypto_db_path=cr_db if m == "crypto" else None,
            now_utc=now_dt,
            require_sqlite=require_sqlite,
            publish_gate=publish_gate,
        )
        for m in target_markets
    }
    manifest_checks = {
        m: validate_manifest_fail_closed(manifest_path, m, now_utc=now_dt)
        for m in target_markets
    }

    # Synthetic fail-closed checks (missing, corrupt & future manifest must NEVER return FRESH)
    with tempfile.TemporaryDirectory(prefix="mr-fc-") as tmp:
        missing_res = validate_manifest_fail_closed(Path(tmp) / "missing.json", target_markets[0], now_utc=now_dt)
        corrupt_p = Path(tmp) / "corrupt.json"
        corrupt_p.write_text("{not valid json", encoding="utf-8")
        corrupt_res = validate_manifest_fail_closed(corrupt_p, target_markets[0], now_utc=now_dt)
        fail_closed_ok = (
            not missing_res["manifest_valid"]
            and missing_res["freshness_status"] != "FRESH"
            and not corrupt_res["manifest_valid"]
            and corrupt_res["freshness_status"] != "FRESH"
        )

    chain_res: dict[str, Any] = {"status": "SKIPPED"}
    if run_git_chain:
        if (sdir / "data").exists():
            chain_res = _verify_isolated_data_live_and_http(sdir, markets=target_markets)
        else:
            chain_res = {"status": "FAIL", "error": f"missing_site_data_dir:{sdir / 'data'}"}

    report: dict[str, Any] = {
        "verified_at_utc": to_utc_iso(now_dt),
        "market_scope": m_arg,
        "target_markets": target_markets,
        "sqlite": sqlite_checks,
        "file_parity": file_checks,
        "manifest_fail_closed": manifest_checks,
        "synthetic_fail_closed_ok": fail_closed_ok,
        "isolated_data_live_http_chain": chain_res,
    }
    if check_live_pages:
        report["live_github_pages_readonly"] = _probe_live_pages_readonly()

    sqlite_ok = all(v["quick_check"] == "ok" for v in sqlite_checks.values()) if (require_sqlite or all(v["exists"] for v in sqlite_checks.values())) else False
    # If require_sqlite is False and DB exists -> must be ok; if DB missing -> fail when verifying full chain
    if sqlite_checks:
        sqlite_ok = all(v["quick_check"] == "ok" for v in sqlite_checks.values())
    else:
        sqlite_ok = True

    manifest_ok = all(bool(v.get("manifest_valid")) for v in manifest_checks.values())
    files_ok = all(v.get("status") == "PASS" for v in file_checks.values())
    chain_ok = (chain_res.get("status") == "PASS") if run_git_chain else True

    overall_ok = sqlite_ok and files_ok and manifest_ok and fail_closed_ok and chain_ok
    report["overall_status"] = "PASS" if overall_ok else "FAIL"
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Market Radar P0 full update chain & snapshot consistency")
    parser.add_argument("--market", choices=["tw", "us", "crypto", "all"], default="all", help="Market scope to verify (market-scoped isolation)")
    parser.add_argument("--check-live-pages", action="store_true", help="Also run read-only HTTP check of live GitHub Pages manifest")
    parser.add_argument("--output", type=str, default="", help="Optional JSON output path")
    parser.add_argument("--site-data-dir", type=str, default="", help="Override site/data directory")
    parser.add_argument("--db-path", type=str, default="", help="Override equities SQLite path")
    parser.add_argument("--crypto-db-path", type=str, default="", help="Override crypto SQLite path")
    parser.add_argument("--skip-git-chain", action="store_true", help="Skip isolated temp git/HTTP chain (faster publish-gate check)")
    parser.add_argument("--publish-gate", action="store_true", help="Strict pre-publish gate mode (skips temp git/HTTP chain, requires manifest+snapshot+SQLite PASS)")
    args = parser.parse_args()

    rep = run_verification(
        market=args.market,
        check_live_pages=args.check_live_pages,
        site_data_dir=Path(args.site_data_dir) if args.site_data_dir else None,
        db_path=Path(args.db_path) if args.db_path else None,
        crypto_db_path=Path(args.crypto_db_path) if args.crypto_db_path else None,
        run_git_chain=not (args.skip_git_chain or args.publish_gate),
        require_sqlite=args.publish_gate,
        publish_gate=args.publish_gate,
    )
    text = json.dumps(rep, ensure_ascii=False, indent=2)
    if args.output:
        out_p = Path(args.output)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(text, encoding="utf-8")
    print(text)
    return 0 if rep["overall_status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
