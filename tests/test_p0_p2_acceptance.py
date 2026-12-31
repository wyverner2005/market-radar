"""Automated Acceptance Test Suite for Market Radar x RS Scanner P0-P2 Upgrade (V2.1).

100% Portable: ZERO hardcoded machine-specific absolute paths (runs cleanly on GitHub Actions
or any developer host via relative repo resolution and optional `RS_SCANNER_DIR` env var).

Verifies:
1. Bit-for-bit 1-to-1 CHoCH/BOS parity between deployed JS (`market_structure.js`) and Python (`etl/market_structure.py`).
2. Strict closed-candle close-crossover (no unclosed bars, no wick fakeouts, no historical lookahead).
3. Fail-closed manifest gate: missing, corrupt, or incomplete `manifest.json` MUST return SOURCE_ERROR (never FRESH).
4. Per-symbol per-timeframe freshness & 4-way coverage separation (`history_sufficient`, `latest_bar_fresh`, `structure_scanned`, `stale/insufficient`).
5. Strict 7-dimension AND cross-source dedup with negative counterexamples (same price different time, same time different price, CHoCH vs BOS, Spot vs Perp, different exchange, missing fields MUST NOT merge).
6. SQLite cache-loss & restart durability via git-backed `structure_state_{market}.json` (zero lost events, zero resurrected tombstones, zero baseline reset).
7. Overflow candidates beyond `max_candidates` retained strictly as `PENDING_STUDY` (never prematurely marked `STUDIED_HANDOFF`).
8. Two-phase Drive delivery: ONLY marks `STUDIED_HANDOFF` after upload + manifest update + read-back verification; failures mark `RETRY_PENDING` and recover cleanly on retry.
9. Runtime contract audit (loads `scoring_rules_v2_1.json` & `scan_trigger_rules_v1_20261227.json` with SHA-256), complete `/data/charts/` shard URLs, and dual-TF lag rejection (`INSUFFICIENT_DATA_PENDING`).
10. Production `ai_hub_sync.py` cross-source merge + persistent `compat_state` tombstones across restarts.
"""

from __future__ import annotations

import json
import math
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _resolve_rs_scanner_dir() -> Path | None:
    env_p = os.environ.get("RS_SCANNER_DIR", "").strip()
    candidates = []
    if env_p:
        candidates.append(Path(env_p))
    candidates.append(REPO_ROOT.parent / "knowledge-planet" / "trading-in-the-zone" / "rs-scanner-v2")
    for c in candidates:
        if c.exists() and (c / "market_structure.js").exists():
            return c
    return None


RS_SCANNER_DIR = _resolve_rs_scanner_dir()
JS_STRUCTURE_PATH = (RS_SCANNER_DIR / "market_structure.js") if RS_SCANNER_DIR else None
if RS_SCANNER_DIR and str(RS_SCANNER_DIR) not in sys.path:
    sys.path.insert(0, str(RS_SCANNER_DIR))

try:
    import ai_hub_sync  # type: ignore  # noqa: E402
except ImportError:
    ai_hub_sync = None  # type: ignore

from etl import run_pipeline  # noqa: E402
from etl.crypto_fetchers import BinanceFapiError, fetch_klines_incremental_batch  # noqa: E402
from etl.gemini_prescreen import (  # noqa: E402
    deliver_prescreen_batch,
    evaluate_scoring_contract_v21,
    study_structure_events,
)
from etl.market_calendar import (  # noqa: E402
    classify_market_freshness,
    daily_close_utc_iso,
    expected_latest_closed_bar_utc,
    is_early_close_day,
    is_trading_day,
    sanitize_intraday_bars,
)
from etl.market_structure import compute_market_structure  # noqa: E402
from etl.structure_scanner import match_external_structural_event, run_structure_scan  # noqa: E402


def _make_valid_crypto_manifest_entry(
    as_of_4h_utc: str = "2026-12-28T08:00:00Z",
    generated_utc: str = "2026-12-28T08:10:00Z",
    as_of_1d_utc: str = "2026-12-28T00:00:00Z",
    as_of_30m_utc: str | None = None,
    official: int = 100,
    valid: int = 100,
    hist: int = 100,
    fresh: int = 100,
    scanned: int = 100,
) -> dict[str, Any]:
    m30 = as_of_30m_utc or as_of_4h_utc
    cov = round(100.0 * valid / official, 2)
    hcov = round(100.0 * hist / official, 2)
    fcov = round(100.0 * fresh / official, 2)
    scov = round(100.0 * scanned / official, 2)
    stale = max(0, valid - fresh)
    return {
        "as_of_date": as_of_4h_utc[:10],
        "as_of_4h_utc": as_of_4h_utc,
        "freshness_status": "FRESH",
        "integrity_status": "PASS",
        "market_data_as_of_utc": as_of_4h_utc,
        "latest_closed_candle_utc": as_of_4h_utc,
        "latest_closed_bar_utc": {"1d": as_of_1d_utc, "4h": as_of_4h_utc, "30m": m30},
        "data_generated_at_utc": generated_utc,
        "last_successful_update_utc": generated_utc,
        "symbols_requested": official,
        "symbols_succeeded": valid,
        "coverage_pct": cov,
        "historical_coverage_pct": hcov,
        "fresh_coverage_pct": fcov,
        "structure_scan_rate_pct": scov,
        "counts": {
            "official_universe_count": official,
            "valid_market_data_count": valid,
            "history_sufficient_count": hist,
            "latest_bar_fresh_count": fresh,
            "structure_scanned_count": scanned,
            "stale_symbols": stale,
        },
        "timeframe_validation": {
            "official_universe_count": official,
            "valid_market_data_count": valid,
            "history_sufficient_count": hist,
            "latest_bar_fresh_count": fresh,
            "structure_scanned_count": scanned,
            "stale_symbols": stale,
            "coverage_pct": cov,
            "historical_coverage_pct": hcov,
            "fresh_coverage_pct": fcov,
            "structure_scan_rate_pct": scov,
            "by_timeframe": {
                "1d": {
                    "expected_closed_bar_utc": as_of_1d_utc,
                    "latest_closed_bar_utc": as_of_1d_utc,
                    "tf_freshness_status": "FRESH",
                    "valid_symbols": valid,
                    "history_sufficient_symbols": hist,
                    "fresh_symbols": fresh,
                    "stale_symbols": stale,
                    "future_anomaly_symbols": 0,
                    "coverage_pct": cov,
                    "historical_coverage_pct": hcov,
                    "fresh_coverage_pct": fcov,
                },
                "4h": {
                    "expected_closed_bar_utc": as_of_4h_utc,
                    "latest_closed_bar_utc": as_of_4h_utc,
                    "tf_freshness_status": "FRESH",
                    "valid_symbols": valid,
                    "history_sufficient_symbols": hist,
                    "fresh_symbols": fresh,
                    "stale_symbols": stale,
                    "future_anomaly_symbols": 0,
                    "structure_scannable_symbols": scanned,
                    "coverage_pct": cov,
                    "historical_coverage_pct": hcov,
                    "fresh_coverage_pct": fcov,
                    "structure_scan_rate_pct": scov,
                },
                "30m": {
                    "expected_closed_bar_utc": m30,
                    "latest_closed_bar_utc": m30,
                    "tf_freshness_status": "FRESH",
                    "valid_symbols": valid,
                    "history_sufficient_symbols": hist,
                    "fresh_symbols": fresh,
                    "stale_symbols": stale,
                    "future_anomaly_symbols": 0,
                    "coverage_pct": cov,
                    "historical_coverage_pct": hcov,
                    "fresh_coverage_pct": fcov,
                },
            },
        },
    }


def _make_wave_candles(
    count: int = 240,
    step_ms: int = 14_400_000,
    start_ms: int = 1_760_000_000_000,
    seed_offset: float = 0.0,
) -> list[dict[str, Any]]:
    candles: list[dict[str, Any]] = []
    for i in range(count):
        wave = (
            100.0
            + 18.0 * math.sin((i + seed_offset) / 17.0)
            + 9.0 * math.cos((i + seed_offset) / 7.5)
            + 0.14 * i
        )
        o = round(wave - 0.6, 4)
        c = round(wave + 0.7 * math.sin(i * 0.9), 4)
        h = round(max(o, c) + 1.4, 4)
        l = round(min(o, c) - 1.3, 4)
        t = start_ms + i * step_ms
        candles.append({
            "time": t,
            "closeTime": t + step_ms - 1,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": 1000.0 + (i % 7) * 150.0,
        })
    return candles


def _make_bullish_breakout_series(
    *,
    break_close_val: float | None = None,
    wick_only: bool = False,
    unclosed_last: bool = False,
    now_ms: int = 1_798_445_400_000,
    step_ms: int = 14_400_000,
) -> list[dict[str, Any]]:
    """Build 180 bars aligned to exact 4H boundary with confirmed swing high=120.0 broken on final bar."""
    n = 180
    # Align closeTime to exact step_ms boundary <= now_ms (or unclosed +step_ms//2)
    boundary = (now_ms // step_ms) * step_ms
    end_close = (boundary + step_ms - 1) if unclosed_last else (boundary - 1)
    start_open = end_close - (n * step_ms) + 1
    bars: list[dict[str, Any]] = []
    for i in range(n):
        t = start_open + i * step_ms
        ct = t + step_ms - 1
        if i < 10:
            base = 92.0 - i * 0.8
        elif i == 10:
            base = 82.0
        elif i < 70:
            frac = (i - 10) / 60.0
            base = 84.0 + frac * 34.0
        elif i == 70:
            base = 118.5
        elif i < 125:
            base = 115.0 - min(15.0, (i - 70) * 0.3)
        elif i < n - 1:
            frac = (i - 125) / max(1, (n - 2 - 125))
            base = 102.0 + frac * 16.5
        else:
            base = 119.0

        o = round(base - 0.25, 4)
        c = round(base, 4)
        h = round(base + 0.5, 4)
        l = round(base - 0.5, 4)
        v = 1000.0
        if i == 10:
            l, o, c, h = 80.0, 83.0, 82.0, 84.0
        elif i == 70:
            h, o, c, l = 120.0, 117.0, 118.5, 116.5
        elif i == n - 1:
            if wick_only:
                o, h, l, c = 118.8, 123.5, 118.2, 119.6
            else:
                o = 119.2
                c = break_close_val if break_close_val is not None else 121.4
                h = c + 0.4
                l = 118.9
                v = 2400.0
        bars.append({"time": t, "closeTime": ct, "open": o, "high": h, "low": l, "close": c, "volume": v})
    return bars


def _make_clean_ltf(count: int = 90, step_ms: int = 1_800_000, end_close_ms: int = 1_798_444_799_999) -> list[dict[str, Any]]:
    bars = []
    start = end_close_ms - count * step_ms + 1
    for i in range(count):
        c = 100.0 + i * 0.25
        t = start + i * step_ms
        bars.append({
            "time": t,
            "closeTime": t + step_ms - 1,
            "open": round(c - 0.12, 4),
            "high": round(c + 0.18, 4),
            "low": round(c - 0.20, 4),
            "close": round(c, 4),
            "volume": 2500.0 if i == count - 1 else 1000.0,
        })
    return bars


class _FakeDriveAdapter:
    """In-memory Drive adapter for deterministic testing of upload, manifest verification & failure recovery."""

    def __init__(self, *, fail_upload: bool = False, corrupt_manifest_readback: bool = False):
        self.fail_upload = fail_upload
        self.corrupt_manifest_readback = corrupt_manifest_readback
        self.folders: dict[str, dict[str, str]] = {}
        self.store: dict[str, dict[str, Any]] = {}
        self._seq = 0

    def list_files(self, folder_id: str) -> list[dict[str, Any]]:
        return [{"name": n, "id": fid} for n, fid in self.folders.get(folder_id, {}).items()]

    def download_json(self, file_id: str) -> dict[str, Any]:
        obj = json.loads(json.dumps(self.store[file_id]))
        if self.corrupt_manifest_readback and obj.get("stage") == "02_Gemini_Scan":
            for m in (obj.get("markets") or {}).values():
                if isinstance(m, dict):
                    m["run_id"] = "CORRUPTED_RUN_ID"
        return obj

    def upsert_json(self, folder_id: str, filename: str, payload: dict[str, Any]) -> str:
        if self.fail_upload and filename.startswith("gemini_"):
            raise RuntimeError("Simulated Drive 503 upload outage")
        self.folders.setdefault(folder_id, {})
        if filename in self.folders[folder_id]:
            fid = self.folders[folder_id][filename]
        else:
            self._seq += 1
            fid = f"fake_fid_{self._seq}"
            self.folders[folder_id][filename] = fid
        self.store[fid] = json.loads(json.dumps(payload))
        return fid


class TestP0MarketCalendarAndFreshness(unittest.TestCase):
    def test_six_state_freshness_taxonomy(self):
        now = datetime(2026, 12, 28, 8, 10, tzinfo=timezone.utc)
        self.assertEqual(
            classify_market_freshness("crypto", "2026-12-28T08:00:00Z", primary_timeframe="4h", now_utc=now, coverage_pct=99.5)["freshness_status"],
            "FRESH",
        )
        self.assertEqual(
            classify_market_freshness(
                "crypto", "2026-12-28T08:00:00Z", primary_timeframe="4h", now_utc=now, coverage_pct=99.5,
                prev_watermark_utc="2026-12-28T08:00:00Z",
            )["freshness_status"],
            "NO_NEW_CANDLE",
        )
        self.assertEqual(
            classify_market_freshness("crypto", "2026-12-24T08:00:00Z", primary_timeframe="4h", now_utc=now, coverage_pct=99.5)["freshness_status"],
            "STALE",
        )
        self.assertEqual(
            classify_market_freshness("crypto", "2026-12-28T08:00:00Z", primary_timeframe="4h", now_utc=now, coverage_pct=72.0)["freshness_status"],
            "PARTIAL_COVERAGE",
        )
        self.assertEqual(
            classify_market_freshness("crypto", "2026-12-24T08:00:00Z", primary_timeframe="4h", now_utc=now, source_error=True)["freshness_status"],
            "SOURCE_ERROR",
        )
        sun_utc = datetime(2026, 12, 27, 15, 0, tzinfo=timezone.utc)
        self.assertEqual(
            classify_market_freshness("us", "2026-12-24T18:00:00Z", primary_timeframe="1d", now_utc=sun_utc, coverage_pct=99.0)["freshness_status"],
            "MARKET_CLOSED_EXPECTED",
        )

    def test_us_dst_early_close_and_tw_holidays(self):
        self.assertTrue(is_early_close_day("us", datetime(2026, 12, 24).date()))
        self.assertEqual(daily_close_utc_iso("us", "2026-12-24"), "2026-12-24T18:00:00Z")
        self.assertEqual(daily_close_utc_iso("us", "2026-07-15"), "2026-07-15T20:00:00Z")
        self.assertEqual(daily_close_utc_iso("us", "2026-12-28"), "2026-12-28T21:00:00Z")
        self.assertFalse(is_trading_day("us", datetime(2026, 12, 25).date()))
        self.assertEqual(
            expected_latest_closed_bar_utc("us", "1d", now_utc=datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)),
            datetime(2026, 12, 24, 18, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(daily_close_utc_iso("tw", "2026-12-28"), "2026-12-28T05:30:00Z")

    def test_sanitize_intraday_excludes_synthetic_unclosed_and_off_session(self):
        now = datetime(2026, 12, 28, 3, 15, tzinfo=timezone.utc)
        bars = [
            {"t": int(datetime(2026, 12, 28, 1, 0, tzinfo=timezone.utc).timestamp()), "o": 100, "h": 102, "l": 99, "c": 101, "v": 5000},
            {"t": int(datetime(2026, 12, 28, 2, 0, tzinfo=timezone.utc).timestamp()), "o": 101, "h": 101, "l": 101, "c": 101, "v": 0},
            {"t": int(datetime(2026, 12, 28, 3, 0, tzinfo=timezone.utc).timestamp()), "o": 101, "h": 103, "l": 100.5, "c": 102.5, "v": 3000},
            {"t": int(datetime(2026, 12, 28, 7, 0, tzinfo=timezone.utc).timestamp()), "o": 102, "h": 103, "l": 101, "c": 102, "v": 100},
        ]
        clean, stats = sanitize_intraday_bars("tw", "1h", bars, now_utc=now, expected_daily_close=101.2, expected_daily_date="2026-12-28")
        self.assertEqual(len(clean), 1)
        self.assertEqual(stats["excluded_synthetic_zero_vol"], 1)
        self.assertEqual(stats["excluded_unclosed"], 1)
        self.assertEqual(stats["excluded_off_session"], 1)
        self.assertTrue(stats["daily_1h_consistent"])

    def test_http_451_429_preserves_last_valid_crypto_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_site = Path(tmp)
            valid_latest = {
                "as_of_date": "2026-12-28",
                "as_of_4h_utc": "2026-12-28T04:00:00Z",
                "generated_at_utc": "2026-12-28T04:05:00Z",
                "universe_meta": {"usdt_perpetual_trading": 517},
                "stocks": [{"code": "BTCUSDT"}],
            }
            (tmp_site / "latest_crypto.json").write_text(json.dumps(valid_latest), encoding="utf-8")
            (tmp_site / "crypto_chart_index.json").write_text(json.dumps({"symbols": {"BTCUSDT": 0}}), encoding="utf-8")
            (tmp_site / "charts" / "crypto").mkdir(parents=True)
            (tmp_site / "charts" / "crypto" / "s0.json").write_text(json.dumps({"BTCUSDT": {}}), encoding="utf-8")

            orig_dir = run_pipeline.SITE_DATA_DIR
            try:
                run_pipeline.SITE_DATA_DIR = tmp_site
                for code, etype in [(451, "HTTP_451_GEO_BLOCK"), (429, "HTTP_429_RATE_LIMIT")]:
                    exc = BinanceFapiError(f"Simulated {code}", error_type=etype, endpoint="/fapi/v1/exchangeInfo", http_status=code)
                    entry = run_pipeline._merge_crypto_stale_into_manifest(exc, {"attempts": 1}, [etype])
                    self.assertEqual(entry["freshness_status"], "SOURCE_ERROR")
                    self.assertEqual(entry["api_status"], etype)
                    self.assertTrue(entry["preserved_last_valid_data"])
                    after = json.loads((tmp_site / "latest_crypto.json").read_text(encoding="utf-8"))
                    self.assertEqual(after["stocks"][0]["code"], "BTCUSDT")
            finally:
                run_pipeline.SITE_DATA_DIR = orig_dir

    def test_missing_or_corrupt_manifest_fails_closed_in_p1_and_p2(self):
        """V2.1 Requirement: Missing or unparseable manifest.json MUST fail-closed (SOURCE_ERROR), NEVER default to FRESH."""
        now_dt = datetime(2026, 12, 28, 8, 15, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            site_dir = Path(tmp) / "site_data"
            site_dir.mkdir()
            db_path = Path(tmp) / "crypto.sqlite3"

            # 1. Missing manifest.json
            p1_miss = run_structure_scan("crypto", db_path=db_path, site_data_dir=site_dir, now_utc=now_dt)
            self.assertEqual(p1_miss["freshness_status"], "SOURCE_ERROR")
            self.assertEqual(p1_miss["scan_status"], "SKIPPED_SOURCE_ERROR")
            self.assertFalse(p1_miss["watermark_advanced"])

            p2_miss = study_structure_events("crypto", site_data_dir=site_dir, db_path=db_path, now_utc=now_dt)
            self.assertEqual(p2_miss["freshness_status"], "SOURCE_ERROR")
            self.assertFalse(p2_miss["should_emit_candidate_file"])
            self.assertEqual(p2_miss["llm_calls"], 0)

            # 2. Unparseable/corrupt manifest.json
            (site_dir / "manifest.json").write_text("{corrupt json!!!", encoding="utf-8")
            p1_corrupt = run_structure_scan("crypto", db_path=db_path, site_data_dir=site_dir, now_utc=now_dt)
            self.assertEqual(p1_corrupt["freshness_status"], "SOURCE_ERROR")
            self.assertEqual(p1_corrupt["scan_status"], "SKIPPED_SOURCE_ERROR")

            p2_corrupt = study_structure_events("crypto", site_data_dir=site_dir, db_path=db_path, now_utc=now_dt)
            self.assertEqual(p2_corrupt["freshness_status"], "SOURCE_ERROR")
            self.assertFalse(p2_corrupt["should_emit_candidate_file"])

            # 3. Valid JSON but missing markets.crypto
            (site_dir / "manifest.json").write_text(json.dumps({"markets": {}}), encoding="utf-8")
            p1_empty = run_structure_scan("crypto", db_path=db_path, site_data_dir=site_dir, now_utc=now_dt)
            self.assertEqual(p1_empty["freshness_status"], "SOURCE_ERROR")
            self.assertEqual(p1_empty["scan_status"], "SKIPPED_SOURCE_ERROR")


class TestP1StructureEngineParityAndRules(unittest.TestCase):
    @unittest.skipIf(JS_STRUCTURE_PATH is None or not shutil.which("node"), "RS Scanner market_structure.js or node not available")
    def test_exact_1_to_1_parity_with_deployed_market_structure_js(self):
        for seed in (0.0, 7.3, 19.1):
            candles = _make_wave_candles(count=260, seed_offset=seed)
            cutoff_ms = candles[-1]["closeTime"] + 1000
            py_res = compute_market_structure(
                candles, swing_length=50, internal_length=5, include_internal=True,
                only_closed_bars=True, now_ms=cutoff_ms, tf="4h", market_code="CRYPTO",
            )
            node_script = (
                f"const ms = require({json.dumps(str(JS_STRUCTURE_PATH))});"
                "const input = JSON.parse(require('fs').readFileSync(0, 'utf8'));"
                "const res = ms.computeMarketStructure(input.candles, {"
                "  swingLength: 50, internalLength: 5, includeInternal: true,"
                "  onlyClosedBars: true, nowMs: input.nowMs, tf: '4h', marketCode: 'CRYPTO'"
                "});"
                "process.stdout.write(JSON.stringify(res));"
            )
            out = subprocess.check_output(
                ["node", "-e", node_script],
                input=json.dumps({"candles": candles, "nowMs": cutoff_ms}),
                text=True,
            )
            js_res = json.loads(out)
            self.assertEqual(py_res["status"], js_res["status"])
            self.assertEqual(py_res["swingTrend"], js_res["swingTrend"])
            self.assertEqual(len(py_res["swingEvents"]), len(js_res["swingEvents"]))
            for p_ev, j_ev in zip(py_res["swingEvents"], js_res["swingEvents"]):
                for field in ("id", "tier", "type", "direction", "pivotIndex", "pivotTime",
                              "confirmedIndex", "confirmedTime", "breakIndex", "breakTime", "breakCloseTime"):
                    self.assertEqual(p_ev[field], j_ev[field])
                self.assertAlmostEqual(p_ev["level"], j_ev["level"], places=8)

    def test_unclosed_wick_fakeout_and_historical_pivot_emit_zero_events(self):
        now_ms = int(datetime(2026, 12, 28, 8, 15, tzinfo=timezone.utc).timestamp() * 1000)
        wick_bars = _make_bullish_breakout_series(wick_only=True, unclosed_last=False, now_ms=now_ms)
        r_wick = compute_market_structure(wick_bars, swing_length=50, include_internal=False, only_closed_bars=True, now_ms=now_ms)
        self.assertEqual([e for e in r_wick["swingEvents"] if e["breakIndex"] == len(wick_bars) - 1], [])

        unclosed_bars = _make_bullish_breakout_series(wick_only=False, unclosed_last=True, now_ms=now_ms)
        r_unclosed = compute_market_structure(unclosed_bars, swing_length=50, include_internal=False, only_closed_bars=True, now_ms=now_ms)
        self.assertEqual(r_unclosed["closedCandles"], len(unclosed_bars) - 1)
        self.assertEqual([e for e in r_unclosed["swingEvents"] if e["breakIndex"] == len(unclosed_bars) - 1], [])

        closed_bars = _make_bullish_breakout_series(wick_only=False, unclosed_last=False, now_ms=now_ms)
        r_closed = compute_market_structure(closed_bars, swing_length=50, include_internal=False, only_closed_bars=True, now_ms=now_ms)
        final_evs = [e for e in r_closed["swingEvents"] if e["breakIndex"] == len(closed_bars) - 1]
        self.assertEqual(len(final_evs), 1)
        self.assertLessEqual(final_evs[0]["confirmedTime"], final_evs[0]["breakCloseTime"])

    def test_strict_7dim_cross_source_dedup_negative_counterexamples(self):
        """V2.1 Requirement: NEVER merge on price-close OR time-close alone, nor across type/contract/exchange."""
        base_ts_ms = int(datetime(2026, 12, 28, 8, 0, tzinfo=timezone.utc).timestamp() * 1000)
        base_iso = "2026-12-28T08:00:00Z"

        # Exact match (all 7 dims match) -> MUST MATCH
        exact_ext = [{
            "event_id": "MUSE_EXACT",
            "market": "CRYPTO", "exchange": "BINANCE", "contract_type": "USDT_PERPETUAL",
            "instrument_id": "BINANCE:SOLUSDT.P", "trigger_timeframe": "4H",
            "direction": "BULLISH", "trigger_type": "BULLISH_BOS",
            "broken_structure_level": 180.0, "closed_bar_time": base_iso,
        }]
        self.assertIsNotNone(match_external_structural_event(
            market="CRYPTO", exchange="BINANCE", contract_type="USDT_PERPETUAL",
            instrument_id="BINANCE:SOLUSDT.P", timeframe="4H", direction="BULLISH",
            event_type="BOS", broken_level=180.0, break_close_time_ms=base_ts_ms, ext_events=exact_ext,
        ))

        # Negative counterexamples — EVERY SINGLE ONE MUST RETURN None!
        counterexamples = [
            ("same_price_different_time_2_days_apart", {
                "event_id": "NEG_1", "market": "CRYPTO", "exchange": "BINANCE", "contract_type": "USDT_PERPETUAL",
                "instrument_id": "BINANCE:SOLUSDT.P", "trigger_timeframe": "4H", "direction": "BULLISH",
                "trigger_type": "BULLISH_BOS", "broken_structure_level": 180.0, "closed_bar_time": "2026-12-26T08:00:00Z",
            }),
            ("same_time_different_price_level", {
                "event_id": "NEG_2", "market": "CRYPTO", "exchange": "BINANCE", "contract_type": "USDT_PERPETUAL",
                "instrument_id": "BINANCE:SOLUSDT.P", "trigger_timeframe": "4H", "direction": "BULLISH",
                "trigger_type": "BULLISH_BOS", "broken_structure_level": 185.0, "closed_bar_time": base_iso,
            }),
            ("choch_vs_bos_mismatch", {
                "event_id": "NEG_3", "market": "CRYPTO", "exchange": "BINANCE", "contract_type": "USDT_PERPETUAL",
                "instrument_id": "BINANCE:SOLUSDT.P", "trigger_timeframe": "4H", "direction": "BULLISH",
                "trigger_type": "BULLISH_CHOCH", "broken_structure_level": 180.0, "closed_bar_time": base_iso,
            }),
            ("spot_vs_perpetual_mismatch", {
                "event_id": "NEG_4", "market": "CRYPTO", "exchange": "BINANCE", "contract_type": "SPOT",
                "instrument_id": "BINANCE:SOLUSDT", "trigger_timeframe": "4H", "direction": "BULLISH",
                "trigger_type": "BULLISH_BOS", "broken_structure_level": 180.0, "closed_bar_time": base_iso,
            }),
            ("different_exchange_bybit_vs_binance", {
                "event_id": "NEG_5", "market": "CRYPTO", "exchange": "BYBIT", "contract_type": "USDT_PERPETUAL",
                "instrument_id": "BYBIT:SOLUSDT.P", "trigger_timeframe": "4H", "direction": "BULLISH",
                "trigger_type": "BULLISH_BOS", "broken_structure_level": 180.0, "closed_bar_time": base_iso,
            }),
            ("different_timeframe_1h_vs_4h", {
                "event_id": "NEG_6", "market": "CRYPTO", "exchange": "BINANCE", "contract_type": "USDT_PERPETUAL",
                "instrument_id": "BINANCE:SOLUSDT.P", "trigger_timeframe": "1H", "direction": "BULLISH",
                "trigger_type": "BULLISH_BOS", "broken_structure_level": 180.0, "closed_bar_time": base_iso,
            }),
            ("missing_broken_level", {
                "event_id": "NEG_7", "market": "CRYPTO", "exchange": "BINANCE", "contract_type": "USDT_PERPETUAL",
                "instrument_id": "BINANCE:SOLUSDT.P", "trigger_timeframe": "4H", "direction": "BULLISH",
                "trigger_type": "BULLISH_BOS", "closed_bar_time": base_iso,
            }),
            ("missing_closed_bar_time", {
                "event_id": "NEG_8", "market": "CRYPTO", "exchange": "BINANCE", "contract_type": "USDT_PERPETUAL",
                "instrument_id": "BINANCE:SOLUSDT.P", "trigger_timeframe": "4H", "direction": "BULLISH",
                "trigger_type": "BULLISH_BOS", "broken_structure_level": 180.0,
            }),
        ]
        for label, bad_ext in counterexamples:
            with self.subTest(counterexample=label):
                self.assertIsNone(match_external_structural_event(
                    market="CRYPTO", exchange="BINANCE", contract_type="USDT_PERPETUAL",
                    instrument_id="BINANCE:SOLUSDT.P", timeframe="4H", direction="BULLISH",
                    event_type="BOS", broken_level=180.0, break_close_time_ms=base_ts_ms, ext_events=[bad_ext],
                ))

    def test_p1_4way_coverage_separation_and_cache_loss_restart_durability(self):
        """V2.1 Requirement: 4-way coverage separation + full SQLite wipe/cache-loss recovery from durable state."""
        t0_dt = datetime(2026, 12, 28, 4, 15, tzinfo=timezone.utc)
        t1_dt = datetime(2026, 12, 28, 8, 15, tzinfo=timezone.utc)
        t1_ms = int(t1_dt.timestamp() * 1000)

        full_bars = _make_bullish_breakout_series(now_ms=t1_ms)
        pre_break_bars = full_bars[:-1]  # Closes at 04:00Z (fresh at t0_dt!)
        stale_bars = full_bars[:-6]      # 24h stale at t1_dt (has 174 bars >= 52, but latest bar is STALE!)
        short_bars = full_bars[-20:]     # Only 20 bars (< 52)

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "crypto_cache.sqlite3"
            site_dir = Path(tmp) / "site_data"
            site_dir.mkdir(parents=True)

            stock_meta = {
                "MICROUSDT": {"code": "MICROUSDT", "exchange": "BINANCE", "rs": 18, "rs_4h": 22, "quote_vol_24h": 50_000.0},
                "MUSEUSDT": {"code": "MUSEUSDT", "exchange": "BINANCE", "rs": 85, "rs_4h": 88, "quote_vol_24h": 120_000_000.0},
                "STALEUSDT": {"code": "STALEUSDT", "exchange": "BINANCE", "rs": 70, "rs_4h": 70, "quote_vol_24h": 50_000_000.0},
                "NEWIPOUSDT": {"code": "NEWIPOUSDT", "exchange": "BINANCE", "rs": 50, "rs_4h": 50, "quote_vol_24h": 2_000_000.0},
            }

            # 1. Baseline init at t0 (04:15Z): MICROUSDT & MUSEUSDT fresh, STALEUSDT stale, NEWIPOUSDT short
            inputs_base = {
                "official_universe_count": 4,
                "symbols": ["MICROUSDT", "MUSEUSDT", "STALEUSDT", "NEWIPOUSDT"],
                "stock_meta_by_code": stock_meta,
                "bars_by_code": {"MICROUSDT": pre_break_bars, "MUSEUSDT": pre_break_bars, "STALEUSDT": stale_bars, "NEWIPOUSDT": short_bars},
                "market_manifest": _make_valid_crypto_manifest_entry(
                    as_of_4h_utc="2026-12-28T04:00:00Z",
                    generated_utc="2026-12-28T04:10:00Z",
                    as_of_1d_utc="2026-12-28T00:00:00Z",
                    as_of_30m_utc="2026-12-28T04:00:00Z",
                ),
            }
            res_base = run_structure_scan("crypto", db_path=db_path, site_data_dir=site_dir, now_utc=t0_dt, custom_inputs=inputs_base)
            self.assertEqual(res_base["scan_status"], "BASELINE_INITIALIZED")
            c = res_base["counts"]
            self.assertEqual(c["history_sufficient_count"], 3)    # MICRO, MUSE, STALE
            self.assertEqual(c["latest_bar_fresh_count"], 3)      # MICRO, MUSE, NEWIPO (short has fresh last bar!)
            self.assertEqual(c["structure_scanned_count"], 2)     # ONLY MICRO & MUSE have BOTH sufficient history & fresh bar!
            self.assertEqual(c["stale_latest_bar_count"], 1)      # STALEUSDT explicitly separated!
            self.assertEqual(c["insufficient_history_count"], 1)  # NEWIPOUSDT
            self.assertIn("sha256", res_base["contract_audit"]["trigger_rules"])

            # 2. Next 4H bar closes at t1 (08:15Z): MICRO triggers ($50k < $5M, RS=18!), MUSE merges with dismissed tombstone!
            muse_dismissed = [{
                "event_id": "MUSE-DISMISSED-4H-120",
                "market": "CRYPTO", "exchange": "BINANCE", "contract_type": "USDT_PERPETUAL",
                "instrument_id": "BINANCE:MUSEUSDT.P", "trigger_timeframe": "4H",
                "direction": "BULLISH", "trigger_type": "BULLISH_BOS",
                "broken_structure_level": 120.0,
                "closed_bar_time": datetime.fromtimestamp(full_bars[-1]["closeTime"] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "source": "muse_rs_scanner",
                "dismissed": True,
            }]
            inputs_t1 = {
                **inputs_base,
                "market_manifest": _make_valid_crypto_manifest_entry(
                    as_of_4h_utc="2026-12-28T08:00:00Z",
                    generated_utc="2026-12-28T08:10:00Z",
                    as_of_1d_utc="2026-12-28T00:00:00Z",
                    as_of_30m_utc="2026-12-28T08:00:00Z",
                ),
                "bars_by_code": {"MICROUSDT": full_bars, "MUSEUSDT": full_bars, "STALEUSDT": stale_bars, "NEWIPOUSDT": short_bars},
            }
            res_t1 = run_structure_scan(
                "crypto", db_path=db_path, site_data_dir=site_dir, now_utc=t1_dt,
                external_events=muse_dismissed, custom_inputs=inputs_t1, private_state_dir=Path(tmp)/"private",
            )
            self.assertEqual(res_t1["scan_status"], "NEW_EVENTS_DETECTED")
            self.assertEqual(res_t1["counts"]["triggered_events_count"], 1)
            self.assertEqual(res_t1["newly_triggered_events"][0]["symbol"], "MICROUSDT")
            self.assertTrue((site_dir / "structure_state_crypto.json").exists())

            # 3. SIMULATE COMPLETE SQLITE CACHE LOSS / EVICTION!
            db_path.unlink()
            self.assertFalse(db_path.exists())

            # 4. Restart P1 on brand-new empty SQLite (WITHOUT passing muse_dismissed again!):
            #    MUST hydrate from structure_state_crypto.json -> NO baseline reset, NO lost pending event, NO resurrected tombstone!
            res_after_wipe = run_structure_scan(
                "crypto", db_path=db_path, site_data_dir=site_dir, now_utc=t1_dt,
                custom_inputs=inputs_t1, private_state_dir=Path(tmp)/"private",
            )
            self.assertEqual(res_after_wipe["scan_status"], "NO_NEW_CANDLE")
            self.assertEqual(res_after_wipe["cache_hydration"]["watermarks_hydrated"], 2)
            self.assertEqual(res_after_wipe["cache_hydration"]["events_hydrated"], 1)
            self.assertEqual(res_after_wipe["cache_hydration"]["compat_hydrated"], 1)
            # Pending event for MICROUSDT survived SQLite wipe intact!
            self.assertEqual(len(res_after_wipe["pending_study_events"]), 1)
            self.assertEqual(res_after_wipe["pending_study_events"][0]["symbol"], "MICROUSDT")

    def test_crypto_outage_catchup_requests_latest_window(self):
        recorded_params: list[dict[str, Any]] = []
        class _FakeClient:
            def get_json(self, path: str, params: dict[str, Any] | None = None):
                recorded_params.append(dict(params or {}))
                return []
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        fetch_klines_incremental_batch(
            _FakeClient(),  # type: ignore[arg-type]
            ["BTCUSDT"], interval="30m",
            latest_open_ms_map={"BTCUSDT": now_ms - 96 * 3600 * 1000},
            full_limit=180, inc_limit=24, max_workers=1,
        )
        self.assertNotIn("startTime", recorded_params[0])
        self.assertEqual(recorded_params[0]["limit"], 180)

        recorded_params.clear()
        fetch_klines_incremental_batch(
            _FakeClient(),  # type: ignore[arg-type]
            ["BTCUSDT"], interval="4h",
            latest_open_ms_map={"BTCUSDT": now_ms - 96 * 3600 * 1000},
            full_limit=200, inc_limit=18, max_workers=1,
        )
        self.assertIn("startTime", recorded_params[0])
        self.assertGreaterEqual(recorded_params[0]["limit"], 25)


class TestP2EventDeliverySafetyAndAiHub(unittest.TestCase):
    def _seed_p1_events_in_db(
        self,
        db_path: Path,
        site_dir: Path,
        symbols: list[str],
        break_close_iso: str = "2026-12-28T08:00:00Z",
    ) -> list[dict[str, Any]]:
        from etl.crypto_db import get_crypto_conn
        from etl.structure_scanner import export_durable_state
        conn = get_crypto_conn(db_path)
        evs = []
        b_ms = int(datetime.fromisoformat(break_close_iso.replace("Z", "+00:00")).timestamp() * 1000)
        with conn:
            for idx, sym in enumerate(symbols):
                eid = f"MR-CRYPTO-{sym}-4H-BOS-20261228T0800Z-{idx:06d}"
                fp = f"CRYPTO|BINANCE|USDT_PERPETUAL|BINANCE:{sym}.P|4H|BULLISH|BOS|120|{break_close_iso}"
                ev = {
                    "event_id": eid,
                    "fingerprint": fp,
                    "market": "CRYPTO",
                    "exchange": "BINANCE",
                    "contract_type": "USDT_PERPETUAL",
                    "instrument_id": f"BINANCE:{sym}.P",
                    "symbol": sym,
                    "name": sym,
                    "timeframe": "4H",
                    "direction": "BULLISH",
                    "event_type": "BOS",
                    "broken_level": 120.0,
                    "break_close": 121.4,
                    "break_close_time_utc": break_close_iso,
                    "source": "market_radar_p1_structure",
                    "trigger_evidence": {
                        "instrument_id": f"BINANCE:{sym}.P",
                        "event_id": eid,
                        "trigger_type": "BULLISH_BOS",
                        "trigger_timeframe": "4H",
                        "closed_bar_time": break_close_iso,
                        "broken_structure_level": 120.0,
                        "source": "market_radar_p1_structure",
                    },
                }
                evs.append(ev)
                conn.execute(
                    """
                    INSERT INTO structure_events
                        (event_id, fingerprint, market, exchange, instrument_id, symbol, timeframe,
                         direction, event_type, tier, broken_level, pivot_time_ms, confirmed_time_ms,
                         break_time_ms, break_close_time_ms, break_close, swing_length, trade_day_utc,
                         source, study_status, retry_count, last_error, payload_json, created_at, updated_at)
                    VALUES (?, ?, 'CRYPTO', 'BINANCE', ?, ?, '4H', 'BULLISH', 'BOS', 'SWING',
                            120.0, ?, ?, ?, ?, 121.4, 50, '2026-12-28',
                            'market_radar_p1_structure', 'PENDING_STUDY', 0, '', ?, ?, ?)
                    """,
                    (eid, fp, f"BINANCE:{sym}.P", sym, b_ms - 86400000, b_ms - 43200000, b_ms - 14400000, b_ms,
                     json.dumps(ev), break_close_iso, break_close_iso),
                )
        export_durable_state(conn, "crypto", site_dir)
        conn.close()
        return evs

    def test_zero_events_makes_zero_llm_calls_and_no_empty_candidate_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            site_dir = Path(tmp)
            db_path = Path(tmp) / "crypto.sqlite3"
            (site_dir / "manifest.json").write_text(
                json.dumps({"schema_version": "3.1", "generated_at_utc": "2026-12-28 08:10 UTC", "markets": {"crypto": _make_valid_crypto_manifest_entry()}}),
                encoding="utf-8",
            )
            llm_counter = {"n": 0}
            env = study_structure_events(
                "crypto", site_data_dir=site_dir, db_path=db_path, now_utc=datetime(2026,12,28,8,15,tzinfo=timezone.utc),
                llm_study_hook=lambda _p: (llm_counter.__setitem__("n", llm_counter["n"] + 1) or {"summary": "nope"}),
            )
            self.assertEqual(llm_counter["n"], 0)
            self.assertEqual(env["llm_calls"], 0)
            self.assertFalse(env["should_emit_candidate_file"])
            self.assertEqual(env["skipped_reason"], "NO_NEW_STRUCTURE_EVENTS")

            fake_drive = _FakeDriveAdapter()
            deliv = deliver_prescreen_batch(env, db_path=db_path, site_data_dir=site_dir, drive_adapter=fake_drive)
            self.assertEqual(deliv["action"], "skipped_zero_new_events")
            self.assertEqual(deliv["items"], 0)
            # Zero candidate files written to 02_Gemini_Scan folder!
            self.assertEqual(fake_drive.list_files("1A4njMhNEdhCIqJSLOeaXwyXRj5eJH4bW"), [])

    def test_overflow_candidates_retained_and_two_phase_drive_failure_retry(self):
        """V2.1 Requirement: Overflow candidates remain PENDING_STUDY; upload/verify failures mark RETRY_PENDING and never lose events."""
        now_dt = datetime(2026, 12, 28, 8, 15, tzinfo=timezone.utc)
        now_ms = int(now_dt.timestamp() * 1000)
        htf = _make_bullish_breakout_series(break_close_val=121.2, now_ms=now_ms)
        ltf = _make_clean_ltf(count=90, end_close_ms=htf[-1]["closeTime"])
        bg1d = _make_clean_ltf(count=90, step_ms=86_400_000, end_close_ms=(now_ms//86400000)*86400000-1)
        syms = ["AAAUSDT", "BBBUSDT", "CCCUSDT", "DDDUSDT", "EEEUSDT"]

        with tempfile.TemporaryDirectory() as tmp:
            site_dir = Path(tmp) / "site_data"
            site_dir.mkdir()
            db_path = Path(tmp) / "crypto_p2.sqlite3"
            (site_dir / "manifest.json").write_text(
                json.dumps({"schema_version": "3.1", "generated_at_utc": "2026-12-28 08:10 UTC", "markets": {"crypto": _make_valid_crypto_manifest_entry()}}),
                encoding="utf-8",
            )
            (site_dir / "latest_crypto.json").write_text(json.dumps({
                "as_of_4h_utc": "2026-12-28T08:00:00Z",
                "stocks": [{"code": s, "sh": i, "rs": 80 + i, "rs_4h": 80 + i} for i, s in enumerate(syms)],
            }), encoding="utf-8")
            self._seed_p1_events_in_db(db_path, site_dir, syms)
            bars_map = {s: (htf, ltf, bg1d) for s in syms}

            # Round 1: max_candidates=2 -> 2 selected, 3 overflow deferred; check shard URL & contract SHA!
            env1 = study_structure_events("crypto", site_data_dir=site_dir, db_path=db_path, max_candidates=2, now_utc=now_dt, bars_override=bars_map)
            self.assertEqual(env1["stats"]["emitted_count"], 2)
            self.assertEqual(env1["stats"]["overflow_deferred_count"], 3)
            self.assertEqual(len(env1["contract_audit"]["scoring_rules"]["sha256"]), 64)
            self.assertEqual(len(env1["contract_audit"]["trigger_rules"]["sha256"]), 64)
            # Verify complete /data/charts/ shard URL!
            ch_ref = env1["items"][0]["chart_reference"]
            self.assertTrue(ch_ref["shard_path"].startswith("/data/charts/crypto/s"))
            self.assertTrue(ch_ref["market_radar_shard_url"].startswith("https://wyverner2005.github.io/market-radar/data/charts/crypto/s"))

            # Before Drive delivery, ALL 5 events must STILL be PENDING_STUDY in SQLite!
            conn = sqlite3.connect(db_path)
            statuses_pre = dict(conn.execute("SELECT symbol, study_status FROM structure_events").fetchall())
            conn.close()
            self.assertTrue(all(v == "PENDING_STUDY" for v in statuses_pre.values()))

            # Case A: Drive upload fails -> attempted 2 marked RETRY_PENDING, 0 marked STUDIED_HANDOFF, 3 overflow stay PENDING_STUDY!
            failing_drive = _FakeDriveAdapter(fail_upload=True)
            d_fail = deliver_prescreen_batch(env1, db_path=db_path, site_data_dir=site_dir, drive_adapter=failing_drive)
            self.assertFalse(d_fail["verified"])
            self.assertEqual(d_fail["handoff_committed_count"], 0)
            self.assertEqual(d_fail["retry_marked_count"], 2)
            conn = sqlite3.connect(db_path)
            st_after_fail = dict(conn.execute("SELECT study_status, COUNT(*) FROM structure_events GROUP BY study_status").fetchall())
            conn.close()
            self.assertEqual(st_after_fail.get("STUDIED_HANDOFF", 0), 0)
            self.assertEqual(st_after_fail.get("RETRY_PENDING", 0), 2)
            self.assertEqual(st_after_fail.get("PENDING_STUDY", 0), 3)

            # Case B: Post-upload manifest read-back verification mismatch -> STILL NOT marked STUDIED_HANDOFF!
            corrupt_drive = _FakeDriveAdapter(corrupt_manifest_readback=True)
            d_corrupt = deliver_prescreen_batch(env1, db_path=db_path, site_data_dir=site_dir, drive_adapter=corrupt_drive)
            self.assertFalse(d_corrupt["verified"])
            self.assertEqual(d_corrupt["handoff_committed_count"], 0)

            # Case C: Healthy Drive upload + verification -> ONLY delivered 2 marked STUDIED_HANDOFF; 3 overflow remain PENDING_STUDY!
            ok_drive = _FakeDriveAdapter()
            d_ok1 = deliver_prescreen_batch(env1, db_path=db_path, site_data_dir=site_dir, drive_adapter=ok_drive)
            self.assertTrue(d_ok1["verified"])
            self.assertEqual(d_ok1["handoff_committed_count"], 2)

            # Round 2 picks up next 2 overflow events; Round 3 picks up final 1 -> ALL 5 delivered with zero loss!
            env2 = study_structure_events("crypto", site_data_dir=site_dir, db_path=db_path, max_candidates=2, now_utc=now_dt, bars_override=bars_map)
            self.assertEqual(env2["stats"]["emitted_count"], 2)
            self.assertEqual(env2["stats"]["overflow_deferred_count"], 1)
            self.assertTrue(deliver_prescreen_batch(env2, db_path=db_path, site_data_dir=site_dir, drive_adapter=ok_drive)["verified"])

            env3 = study_structure_events("crypto", site_data_dir=site_dir, db_path=db_path, max_candidates=2, now_utc=now_dt, bars_override=bars_map)
            self.assertEqual(env3["stats"]["emitted_count"], 1)
            self.assertEqual(env3["stats"]["overflow_deferred_count"], 0)
            self.assertTrue(deliver_prescreen_batch(env3, db_path=db_path, site_data_dir=site_dir, drive_adapter=ok_drive)["verified"])

            conn = sqlite3.connect(db_path)
            st_final = dict(conn.execute("SELECT study_status, COUNT(*) FROM structure_events GROUP BY study_status").fetchall())
            conn.close()
            self.assertEqual(st_final.get("STUDIED_HANDOFF", 0), 5)

    def test_lagged_ltf_marks_retry_pending_never_fabricates_comparison(self):
        """V2.1 Requirement: Lagged LTF relative to trigger bar -> INSUFFICIENT_DATA_PENDING (RETRY_PENDING)."""
        now_ms = int(datetime(2026, 12, 28, 8, 15, tzinfo=timezone.utc).timestamp() * 1000)
        htf = _make_bullish_breakout_series(break_close_val=121.2, now_ms=now_ms)
        # LTF lagged by 12 hours behind HTF close!
        stale_ltf = _make_clean_ltf(count=90, end_close_ms=htf[-1]["closeTime"] - 12 * 3600 * 1000)
        res = evaluate_scoring_contract_v21(
            htf_bars=htf, ltf_bars=stale_ltf, bg_1d_bars=None, broken_level=120.0,
            is_crypto=True, event_break_close_ms=htf[-1]["closeTime"],
        )
        self.assertTrue(res["insufficient_data"])
        self.assertEqual(res["comparison_mode"], "INSUFFICIENT_DATA_PENDING")
        self.assertEqual(res["provisional_grade"], "PENDING_DATA")

    @unittest.skipIf(ai_hub_sync is None, "knowledge-planet ai_hub_sync not available in standalone checkout")
    def test_ai_hub_sync_wired_cross_source_merge_and_persisted_tombstones(self):
        with tempfile.TemporaryDirectory() as tmp:
            compat_path = Path(tmp) / "event_compat_state.json"
            out_sel = Path(tmp) / "ai-selection.json"

            muse_active = {
                "schema_version": "1.0.0", "market": "CRYPTO", "instrument_id": "BINANCE:SOLUSDT.P",
                "exchange": "BINANCE", "contract_type": "USDT_PERPETUAL", "scan_time": "2026-12-28T08:05:00Z",
                "data_as_of": "2026-12-28T08:00:00Z", "source": "muse_rs_scanner", "event_id": "MUSE_ACTIVE_1",
                "candidate_reason": "Muse breakout", "pattern_type": "STRUCT_BREAKOUT",
                "chart_reference": {}, "data_quality": {"status": "OK","closed_candles_only": True}, "review_status": "APPROVED_BY_GPT", "gpt_reason":"fixture independently verified", "reviewed_at":"2026-12-28T08:10:00Z",
                "reviewer": "gpt_sol", "grade": "S",
                "trigger_evidence": {
                    "trigger_timeframe": "4H", "trigger_type": "BULLISH_BOS",
                    "broken_structure_level": 180.0, "closed_bar_time": "2026-12-28T08:00:00Z",
                },
            }
            muse_dismissed = {
                **muse_active, "instrument_id": "BINANCE:ETHUSDT.P", "event_id": "MUSE_DELETED_2",
                "trigger_evidence": {
                    "trigger_timeframe": "4H", "trigger_type": "BULLISH_CHOCH",
                    "broken_structure_level": 3200.0, "closed_bar_time": "2026-12-28T08:00:00Z",
                },
            }
            prog_same_as_active = {
                **muse_active, "source": "gemini_event_driven_p2",
                "event_id": "MR-CRYPTO-SOLUSDT-4H-BOS-20261228T0800Z-111111",
                "trigger_evidence": {
                    "trigger_timeframe": "4H", "trigger_type": "BULLISH_BOS",
                    "broken_structure_level": 180.0, "closed_bar_time": "2026-12-28T08:00:00Z",
                },
            }
            prog_same_as_dismissed = {
                **muse_dismissed, "source": "gemini_event_driven_p2",
                "event_id": "MR-CRYPTO-ETHUSDT-4H-CHOCH-20261228T0800Z-222222",
            }
            # Negative counterexample: SAME price 180.0 on SOLUSDT but 48H LATER -> MUST NOT merge!
            prog_distinct_later = {
                **muse_active, "source": "gemini_event_driven_p2",
                "event_id": "MR-CRYPTO-SOLUSDT-4H-BOS-20261230T0800Z-333333",
                "trigger_evidence": {
                    "trigger_timeframe": "4H", "trigger_type": "BULLISH_BOS",
                    "broken_structure_level": 180.0, "closed_bar_time": "2026-12-30T08:00:00Z",
                },
            }

            # Run wired publish_ai_selection with compat_state persistence
            res1 = ai_hub_sync.publish_ai_selection(
                {"items": [prog_same_as_active, prog_same_as_dismissed, prog_distinct_later]},
                out_sel,
                muse_items=[muse_active, muse_dismissed],
                compat_state_path=compat_path,
                dismissed_event_ids={"MUSE_DELETED_2"},
            )
            eids = [it["event_id"] for it in res1["selection_payload"]["items"]]
            self.assertIn("MUSE_ACTIVE_1", eids)
            self.assertIn("MR-CRYPTO-SOLUSDT-4H-BOS-20261230T0800Z-333333", eids)  # Distinct 48h later preserved!
            self.assertNotIn("MR-CRYPTO-ETHUSDT-4H-CHOCH-20261228T0800Z-222222", eids)  # Dismissed NOT resurrected!
            self.assertTrue(compat_path.exists())

            # Simulate restart: call select_for_gpt_sol_review WITHOUT passing muse_dismissed again -> persisted tombstone STILL blocks ETHUSDT!
            to_rev, skipped = ai_hub_sync.select_for_gpt_sol_review(
                [prog_same_as_dismissed], {}, compat_state_path=compat_path
            )
            self.assertEqual(len(to_rev), 0)
            self.assertTrue(any("DISMISSED" in s["skip_reason"] for s in skipped))


if __name__ == "__main__":
    unittest.main(verbosity=2)
