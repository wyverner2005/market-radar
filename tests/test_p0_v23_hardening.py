"""Market Radar P0 V2.3 — Deterministic Hardening Tests (Zero Network, CI-Portable).

Covers:
  1. TWSE OpenAPI 1-day cache lag -> official TWSE RWD MI_INDEX freshness upgrade & strict _roc_to_iso
  2. Schedule guard midnight-rollover catch-up vs active intraday block (TW, US EST/EDT DST, US early close)
  3. Per-symbol, per-timeframe (1D/1H/4H/30M) status distinctions & 7-metric coverage separation
  4. Fail-closed manifest validation (missing, corrupt, incomplete, falsely FRESH stale manifest)
  5. SQLite PRAGMA quick_check rolling backup & automatic corrupt quarantine/recovery
  6. export_health_manifest() cross-market freshness re-evaluation & corrupt recovery
  7. Isolated full update chain (SQLite -> JSON -> publish_data_live.sh -> local HTTP Pages parity)
"""

from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from etl.db import (
    SqliteRecoveryError,
    ensure_sqlite_healthy_and_backup,
    get_conn,
    record_pipeline_run,
    record_sqlite_generation_watermark,
    verify_sqlite_watermark_monotonic,
    write_sqlite_backup_checksum_manifest,
)
from etl.fetchers import _roc_to_iso, fetch_tw_official_universe, replay_tw_official_probes
from etl.market_calendar import (
    classify_market_freshness,
    expected_latest_closed_bar_utc,
    get_session_phase,
    is_trading_day,
    normalize_and_validate_bar_close_ms,
    parse_utc_iso,
    prev_trading_day,
    to_utc_iso,
    validate_manifest_entry_fail_closed,
    validate_manifest_fail_closed,
)
from etl.merge_data_snapshot import merge_snapshot
from etl.run_pipeline import (
    _build_crypto_timeframe_validation,
    _build_equity_timeframe_validation,
    _cutoff_completed_date,
    _should_run_market_now,
    export_health_manifest,
    run_equity_intraday_1h_refresh,
    run_us_pipeline,
    shard_for_code,
)
from etl.verify_update_chain import (
    _verify_isolated_data_live_and_http,
    compute_snapshot_evidence,
    run_verification,
    verify_market_snapshot_consistency,
)


def _mk_tw_daily_bars(end_date_str: str, count: int = 30, close: float = 100.0) -> list[list]:
    """Generate `count` strictly ascending valid TW trading-day OHLCV bars ending on `end_date_str`."""
    cur = date.fromisoformat(end_date_str)
    dates: list[date] = [cur]
    while len(dates) < count:
        cur = prev_trading_day("tw", cur)
        dates.append(cur)
    dates.reverse()
    return [
        [d.isoformat(), round(close - 5.0, 2), round(close + 5.0, 2), round(close - 10.0, 2), round(close, 2), 10000.0]
        for d in dates
    ]


def _mk_tw_1h_bars(end_close_utc: datetime, count: int = 55, close: float = 100.0) -> list[list]:
    """Generate `count` strictly ascending, exchange-aligned TW 1H bars ending at `end_close_utc`."""
    tz_tw = ZoneInfo("Asia/Taipei")
    local_end = end_close_utc.astimezone(tz_tw)
    # Map close time -> open time for TW 1H bars: 10:00->09:00, 11:00->10:00, 12:00->11:00, 13:00->12:00, 13:30->13:00
    slot_opens = [time(9, 0), time(10, 0), time(11, 0), time(12, 0), time(13, 0)]
    slot_closes = [time(10, 0), time(11, 0), time(12, 0), time(13, 0), time(13, 30)]
    d = local_end.date()
    while not is_trading_day("tw", d):
        d = prev_trading_day("tw", d)
    eligible_idx = [i for i, ct in enumerate(slot_closes) if datetime.combine(d, ct, tzinfo=tz_tw) <= local_end]
    if not eligible_idx:
        d = prev_trading_day("tw", d)
        idx = len(slot_opens) - 1
    else:
        idx = eligible_idx[-1]

    opens_utc: list[int] = []
    while len(opens_utc) < count:
        open_dt = datetime.combine(d, slot_opens[idx], tzinfo=tz_tw).astimezone(timezone.utc)
        opens_utc.append(int(open_dt.timestamp()))
        idx -= 1
        if idx < 0:
            d = prev_trading_day("tw", d)
            idx = len(slot_opens) - 1
    opens_utc.reverse()
    return [
        [ts, round(close - 5.0, 2), round(close + 5.0, 2), round(close - 10.0, 2), round(close, 2), 500.0]
        for ts in opens_utc
    ]


def _mk_canonical_manifest_entry(
    market: str = "tw",
    *,
    as_of_utc: str = "2026-12-30T05:30:00Z",
    generated_utc: str = "2026-12-30T05:45:00Z",
    freshness_status: str = "FRESH",
    integrity_status: str = "PASS",
    official: int = 1960,
    valid: int = 1950,
    hist: int = 1950,
    fresh: int = 1950,
    scanned: int = 1000,
    h1_close_utc: str | None = None,
    h1_valid: int | None = None,
    h1_hist: int | None = None,
    h1_fresh: int | None = None,
    d1_crypto_utc: str = "2026-12-30T00:00:00Z",
    m30_crypto_utc: str | None = None,
    m30_fresh: int | None = None,
) -> dict:
    m = market.lower()
    cov = round(100.0 * valid / official, 2)
    hcov = round(100.0 * hist / official, 2)
    fcov = round(100.0 * fresh / official, 2)
    scov = round(100.0 * scanned / official, 2)
    stale = max(0, valid - fresh)

    if m == "crypto":
        m30_ts = m30_crypto_utc or as_of_utc
        m30_f = fresh if m30_fresh is None else m30_fresh
        m30_st = max(0, valid - m30_f)
        m30_fcov = round(100.0 * m30_f / official, 2)
        by_tf = {
            "1d": {
                "expected_closed_bar_utc": d1_crypto_utc,
                "latest_closed_bar_utc": d1_crypto_utc,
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
                "expected_closed_bar_utc": as_of_utc,
                "latest_closed_bar_utc": as_of_utc,
                "tf_freshness_status": freshness_status,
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
                "expected_closed_bar_utc": as_of_utc,
                "latest_closed_bar_utc": m30_ts,
                "tf_freshness_status": "FRESH" if m30_ts == as_of_utc and m30_fcov >= 90.0 else "STALE",
                "valid_symbols": valid,
                "history_sufficient_symbols": hist,
                "fresh_symbols": m30_f,
                "stale_symbols": m30_st,
                "future_anomaly_symbols": 0,
                "coverage_pct": cov,
                "historical_coverage_pct": hcov,
                "fresh_coverage_pct": m30_fcov,
            },
        }
        return {
            "as_of_date": as_of_utc[:10],
            "as_of_4h_utc": as_of_utc,
            "freshness_status": freshness_status,
            "integrity_status": integrity_status,
            "market_data_as_of_utc": as_of_utc,
            "latest_closed_candle_utc": as_of_utc,
            "latest_closed_bar_utc": {"1d": d1_crypto_utc, "4h": as_of_utc, "30m": m30_ts},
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
                "by_timeframe": by_tf,
            },
        }

    h1_ts = h1_close_utc or as_of_utc
    gen_dt_parsed = parse_utc_iso(generated_utc)
    exp_1d_at_gen = to_utc_iso(expected_latest_closed_bar_utc(m, "1d", now_utc=gen_dt_parsed)) if gen_dt_parsed else as_of_utc
    exp_1h_at_gen = to_utc_iso(expected_latest_closed_bar_utc(m, "1h", now_utc=gen_dt_parsed)) if gen_dt_parsed else h1_ts
    h1_v = scanned if h1_valid is None else h1_valid
    h1_h = scanned if h1_hist is None else h1_hist
    h1_f = scanned if h1_fresh is None else h1_fresh
    h1_st = max(0, h1_v - h1_f)
    return {
        "as_of_date": as_of_utc[:10],
        "freshness_status": freshness_status,
        "integrity_status": integrity_status,
        "market_data_as_of_utc": as_of_utc,
        "latest_closed_candle_utc": as_of_utc,
        "latest_closed_bar_utc": {"1d": as_of_utc, "1h": h1_ts},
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
                    "expected_closed_bar_utc": exp_1d_at_gen,
                    "latest_closed_bar_utc": as_of_utc,
                    "tf_freshness_status": freshness_status,
                    "valid_symbols": valid,
                    "history_sufficient_symbols": hist,
                    "fresh_symbols": fresh,
                    "stale_symbols": stale,
                    "future_anomaly_symbols": 0,
                    "coverage_pct": cov,
                    "historical_coverage_pct": hcov,
                    "fresh_coverage_pct": fcov,
                },
                "1h": {
                    "expected_closed_bar_utc": exp_1h_at_gen,
                    "latest_closed_bar_utc": h1_ts,
                    "tf_freshness_status": "FRESH" if (h1_ts == exp_1h_at_gen and h1_f > 0) else "STALE",
                    "valid_symbols": h1_v,
                    "history_sufficient_symbols": h1_h,
                    "fresh_symbols": h1_f,
                    "stale_symbols": h1_st,
                    "future_anomaly_symbols": 0,
                    "structure_scannable_symbols": scanned,
                    "coverage_pct": round(100.0 * h1_v / official, 2),
                    "historical_coverage_pct": round(100.0 * h1_h / official, 2),
                    "fresh_coverage_pct": round(100.0 * h1_f / official, 2),
                    "structure_scan_rate_pct": scov,
                },
            },
        },
    }


class TestP0V23Hardening(unittest.TestCase):
    def test_roc_to_iso_strict_fail_closed(self) -> None:
        self.assertEqual(_roc_to_iso("1151229"), "2026-12-29")
        self.assertEqual(_roc_to_iso("115/12/29"), "2026-12-29")
        self.assertEqual(_roc_to_iso("20261229"), "2026-12-29")
        self.assertEqual(_roc_to_iso(""), "")
        self.assertEqual(_roc_to_iso("N/A"), "")
        self.assertEqual(_roc_to_iso("123"), "")

    def test_twse_openapi_lag_upgrades_to_rwd_mi_index(self) -> None:
        """When TWSE OpenAPI lags at 2026-12-28 while expected close is 2026-12-29, upgrade via official RWD MI_INDEX."""
        twse_stale_openapi = [
            {
                "Date": "1151228",
                "Code": f"{1100 + i}",
                "Name": f"Stock{i}",
                "ClosingPrice": "50.0",
                "Change": "1.0",
                "TradeVolume": "100000",
                "TradeValue": "5000000",
            }
            for i in range(850)
        ]
        mi_fresh_rows = [
            [
                f"{1100 + i}",
                f"Stock{i}",
                "120,000",
                "50",
                "6,120,000",
                "50.5",
                "51.5",
                "50.0",
                "51.0",
                "<p style= color:red>+</p>",
                "1.00",
            ]
            for i in range(850)
        ]
        mi_payload = {
            "stat": "OK",
            "date": "20261229",
            "tables": [
                {"title": "index", "fields": ["指數"], "data": [["TAIEX"]]},
                {
                    "title": "115年12月29日 每日收盤行情",
                    "fields": ["證券代號", "證券名稱", "成交股數", "成交筆數", "成交金額", "開盤價", "最高價", "最低價", "收盤價", "漲跌(+/-)", "漲跌價差"],
                    "data": mi_fresh_rows,
                },
            ],
        }
        tpex_fresh = [
            {
                "Date": "1151229",
                "SecuritiesCompanyCode": f"{3000 + i}",
                "CompanyName": f"Otc{i}",
                "Close": "40.0",
                "Change": "+0.5",
                "TradingShares": "80000",
                "TransactionAmount": "3200000",
            }
            for i in range(550)
        ]

        def fake_get(url: str, *args, **kwargs) -> bytes:
            if "t187ap03_L" in url or "mopsfin_t187ap03_O" in url or "tpex_index" in url:
                return b"[]"
            if "STOCK_DAY_ALL" in url:
                return json.dumps(twse_stale_openapi).encode("utf-8")
            if "MI_INDEX" in url:
                return json.dumps(mi_payload).encode("utf-8")
            if "tpex_mainboard_daily_close_quotes" in url:
                return json.dumps(tpex_fresh).encode("utf-8")
            if "fund/T86" in url:
                return json.dumps({"stat": "OK", "date": "20261229", "data": []}).encode("utf-8")
            raise AssertionError(f"Unexpected URL: {url}")

        fixed_exp = datetime(2026, 12, 29, 5, 30, tzinfo=timezone.utc)  # 2026-12-29 13:30 TST
        with patch("etl.fetchers.http_get_bytes", side_effect=fake_get), patch(
            "etl.market_calendar.expected_latest_closed_bar_utc", return_value=fixed_exp
        ):
            res = fetch_tw_official_universe()

        self.assertEqual(res["twse_date"], "2026-12-29")
        self.assertEqual(res["tpex_date"], "2026-12-29")
        self.assertEqual(res["twse_source"], "rwd_mi_index")
        self.assertEqual(res["twse_count"], 850)
        self.assertEqual(res["tpex_count"], 550)
        # All boards aligned on single trade_date
        self.assertEqual({r["trade_date"] for r in res["daily_rows"]}, {"2026-12-29"})

    def test_schedule_guard_midnight_rollover_catchup_and_intraday_block(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mf = Path(tmp) / "manifest.json"
            # Case 1: Delayed GH Actions TW cron at 2026-12-30 00:49 TST (= 2026-12-29T16:49Z)
            # Manifest stuck on 2026-12-24 -> MUST allow catch-up!
            mf.write_text(
                json.dumps(
                    {
                        "markets": {
                            "tw": {
                                "freshness_status": "STALE",
                                "integrity_status": "PASS",
                                "market_data_as_of_utc": "2026-12-24T05:30:00Z",
                            }
                        }
                    }
                ),
                encoding="utf-8",
            )
            midnight_tst = datetime(2026, 12, 29, 16, 49, tzinfo=timezone.utc)
            ok, reason = _should_run_market_now("tw", now_utc=midnight_tst, manifest_path=mf)
            self.assertTrue(ok, reason)
            self.assertIn("catch-up", reason)

            # Case 2: Same 00:49 TST, but manifest is ALREADY current for 2026-12-29 -> MUST skip!
            mf.write_text(
                json.dumps(
                    {
                        "schema_version": "3.1",
                        "generated_at_utc": "2026-12-29 06:30 UTC",
                        "markets": {
                            "tw": _mk_canonical_manifest_entry(
                                "tw",
                                as_of_utc="2026-12-29T05:30:00Z",
                                generated_utc="2026-12-29T06:30:00Z",
                                freshness_status="MARKET_CLOSED_EXPECTED",
                                official=1960,
                                valid=1960,
                                hist=1960,
                                fresh=1960,
                                scanned=1000,
                            )
                        }
                    }
                ),
                encoding="utf-8",
            )
            ok2, reason2 = _should_run_market_now("tw", now_utc=midnight_tst, manifest_path=mf)
            self.assertFalse(ok2, reason2)

            # Case 3: Active TW intraday session 2026-12-30 11:25 TST (= 03:25Z) -> MUST block even if stale!
            mf.unlink()
            intraday_tst = datetime(2026, 12, 30, 3, 25, tzinfo=timezone.utc)
            ok3, reason3 = _should_run_market_now("tw", now_utc=intraday_tst, manifest_path=mf)
            self.assertFalse(ok3, reason3)
            self.assertIn("INTRADAY_NOT_CLOSED", reason3)

            # Case 4: US Early Close Day (2026-12-24, closes 13:00 EST = 18:00Z)
            us_before_ec = datetime(2026, 12, 24, 17, 45, tzinfo=timezone.utc)  # 12:45 EST
            ok4, reason4 = _should_run_market_now("us", now_utc=us_before_ec, manifest_path=mf)
            self.assertFalse(ok4, reason4)
            self.assertIn("early close 13:00 ET", reason4)

            us_after_ec = datetime(2026, 12, 24, 18, 20, tzinfo=timezone.utc)  # 13:20 EST
            ok5, reason5 = _should_run_market_now("us", now_utc=us_after_ec, manifest_path=mf)
            self.assertTrue(ok5, reason5)
            self.assertIn("early close 13:00 ET", reason5)

            # Case 5: US Summer DST (EDT = UTC-4, 2026-07-06 16:20 EDT = 20:20 UTC)
            us_edt_open = datetime(2026, 7, 6, 19, 50, tzinfo=timezone.utc)  # 15:50 EDT
            us_edt_post = datetime(2026, 7, 6, 20, 20, tzinfo=timezone.utc)  # 16:20 EDT
            self.assertFalse(_should_run_market_now("us", now_utc=us_edt_open, manifest_path=mf)[0])
            self.assertTrue(_should_run_market_now("us", now_utc=us_edt_post, manifest_path=mf)[0])

            # Case 6: US delayed midnight catch-up (2026-12-30 01:15 EST = 06:15Z) with missing manifest
            us_midnight = datetime(2026, 12, 30, 6, 15, tzinfo=timezone.utc)
            ok6, reason6 = _should_run_market_now("us", now_utc=us_midnight, manifest_path=mf)
            self.assertTrue(ok6, reason6)
            self.assertIn("catch-up", reason6)

    def test_global_cutoff_blocks_unclosed_asian_session_date(self) -> None:
        # 2026-12-30 03:00 UTC = 11:00 TST (TW session still open) -> exclude '2026-12-30'
        t_open = datetime(2026, 12, 30, 3, 0, tzinfo=timezone.utc)
        self.assertEqual(_cutoff_completed_date("global", now_utc=t_open), "2026-12-30")
        # 2026-12-30 06:15 UTC = 14:15 TST (TW closed) -> allow '2026-12-30'
        t_post = datetime(2026, 12, 30, 6, 15, tzinfo=timezone.utc)
        self.assertIsNone(_cutoff_completed_date("global", now_utc=t_post))

    def test_session_phase_and_manifest_fail_closed(self) -> None:
        # Holiday check (2026-12-25 Christmas)
        hol_dt = datetime(2026, 12, 25, 15, 0, tzinfo=timezone.utc)
        ph = get_session_phase("us", now_utc=hol_dt)
        self.assertEqual(ph["session_phase"], "MARKET_CLOSED_HOLIDAY")
        self.assertFalse(ph["intraday_bar_pending"])

        # Active TW session -> intraday_bar_pending = True
        tw_open_dt = datetime(2026, 12, 30, 3, 30, tzinfo=timezone.utc)
        cls_open = classify_market_freshness("tw", "2026-12-29T05:30:00Z", primary_timeframe="1d", now_utc=tw_open_dt)
        self.assertEqual(cls_open["freshness_status"], "FRESH")
        self.assertEqual(cls_open["session_phase"], "REGULAR_SESSION_OPEN")
        self.assertTrue(cls_open["intraday_bar_pending"])

        # Fail-closed manifest checks
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "manifest.json"
            # Missing
            r_miss = validate_manifest_fail_closed(p, "crypto", now_utc=tw_open_dt)
            self.assertFalse(r_miss["manifest_valid"])
            self.assertEqual(r_miss["freshness_status"], "SOURCE_ERROR")

            # Corrupt JSON
            p.write_text("{bad json", encoding="utf-8")
            r_cor = validate_manifest_fail_closed(p, "tw", now_utc=tw_open_dt)
            self.assertFalse(r_cor["manifest_valid"])
            self.assertEqual(r_cor["freshness_status"], "SOURCE_ERROR")

            # Falsely claims FRESH on stale 6-day-old candle (complete schema, stale timestamp -> STALE)
            p.write_text(
                json.dumps(
                    {
                        "schema_version": "3.1",
                        "generated_at_utc": "2026-12-24 08:15 UTC",
                        "markets": {
                            "crypto": _mk_canonical_manifest_entry(
                                "crypto",
                                as_of_utc="2026-12-24T08:00:00Z",
                                generated_utc="2026-12-24T08:15:00Z",
                                d1_crypto_utc="2026-12-24T00:00:00Z",
                                m30_crypto_utc="2026-12-24T08:00:00Z",
                                official=100,
                                valid=100,
                                hist=100,
                                fresh=100,
                                scanned=100,
                            )
                        }
                    }
                ),
                encoding="utf-8",
            )
            r_stale = validate_manifest_fail_closed(p, "crypto", now_utc=tw_open_dt)
            self.assertFalse(r_stale["manifest_valid"])
            self.assertEqual(r_stale["freshness_status"], "STALE")

    def test_timeframe_validation_7_metrics_separation(self) -> None:
        now = datetime(2026, 12, 30, 4, 15, tzinfo=timezone.utc)  # Expected closed: 1D=Dec 30 00:00Z, 4H=04:00Z, 30M=04:00Z
        d1_close_fresh = int(datetime(2026, 12, 30, 0, 0, tzinfo=timezone.utc).timestamp() * 1000) - 1
        h4_close_fresh = int(datetime(2026, 12, 30, 4, 0, tzinfo=timezone.utc).timestamp() * 1000) - 1
        h4_close_stale = int(datetime(2026, 12, 29, 20, 0, tzinfo=timezone.utc).timestamp() * 1000) - 1
        m30_close_fresh = int(datetime(2026, 12, 30, 4, 0, tzinfo=timezone.utc).timestamp() * 1000) - 1

        def mk_bars(n: int, last_close_ms: int) -> list[dict[str, int]]:
            return [{"close_time_ms": last_close_ms - (n - 1 - i) * 14400000} for i in range(n)]

        symbols = ["BTCUSDT", "ETHUSDT", "NEWUSDT", "MISSUSDT"]
        bars_1d = {"BTCUSDT": mk_bars(60, d1_close_fresh), "ETHUSDT": mk_bars(60, d1_close_fresh), "NEWUSDT": mk_bars(10, d1_close_fresh)}
        bars_4h = {"BTCUSDT": mk_bars(60, h4_close_fresh), "ETHUSDT": mk_bars(60, h4_close_stale), "NEWUSDT": mk_bars(20, h4_close_fresh)}
        bars_30m = {"BTCUSDT": mk_bars(60, m30_close_fresh), "ETHUSDT": mk_bars(60, m30_close_fresh), "NEWUSDT": mk_bars(60, m30_close_fresh)}

        val = _build_crypto_timeframe_validation(
            symbols, bars_1d, bars_4h, bars_30m, now_dt=now, source_errors_by_tf={"1d": 0, "4h": 1, "30m": 0}
        )
        self.assertEqual(val["official_universe_count"], 4)
        self.assertEqual(val["valid_market_data_count"], 3)
        self.assertEqual(val["history_sufficient_count"], 2)  # BTC & ETH have >= 52 bars; NEW has 20
        self.assertEqual(val["latest_bar_fresh_count"], 2)    # BTC & NEW fresh; ETH stale
        self.assertEqual(val["stale_symbols"], 1)
        self.assertEqual(val["by_timeframe"]["4h"]["missing_symbols"], 1)
        self.assertEqual(val["by_timeframe"]["4h"]["source_error_symbols"], 1)
        self.assertEqual(val["by_timeframe"]["4h"]["tf_freshness_status"], "PARTIAL_COVERAGE")

        # Equity 1D/1H check
        eq_stocks = [
            {
                "code": "2330",
                "bars_1d": [["2026-12-29", 100, 102, 99, 101, 1000]] * 30,
                "bars_1h": _mk_tw_1h_bars(datetime(2026, 12, 29, 5, 30, tzinfo=timezone.utc), close=101),
            },
            {
                "code": "2317",
                "bars_1d": [["2026-12-24", 100, 102, 99, 101, 1000]] * 10,
                "bars_1h": [],
            },
        ]
        eq_val = _build_equity_timeframe_validation(
            "tw", eq_stocks, official_universe_count=3, as_of_date="2026-12-29",
            now_dt=datetime(2026, 12, 29, 6, 0, tzinfo=timezone.utc), source_error_1d_count=1,
        )
        self.assertEqual(eq_val["official_universe_count"], 3)
        self.assertEqual(eq_val["valid_market_data_count"], 2)
        self.assertEqual(eq_val["history_sufficient_count"], 1)
        self.assertEqual(eq_val["latest_bar_fresh_count"], 1)
        self.assertEqual(eq_val["stale_symbols"], 1)
        self.assertEqual(eq_val["source_error_symbols"], 1)
        self.assertEqual(eq_val["by_timeframe"]["1h"]["structure_eligible_symbols"], 1)

    def test_sqlite_quick_check_backup_and_corrupt_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test.sqlite3"
            conn = get_conn(db_path)
            conn.execute(
                "INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) "
                "VALUES ('2330.TW', '2026-12-29', 100, 102, 99, 101, 101, 1000, 101000)"
            )
            conn.commit()
            conn.close()

            # Create rolling backup
            b_res = ensure_sqlite_healthy_and_backup(db_path, create_backup=True)
            self.assertEqual(b_res["quick_check"], "ok")
            self.assertTrue(b_res["backup_updated"])

            # Corrupt the primary DB file
            db_path.write_bytes(b"NOT A VALID SQLITE DATABASE FILE CORRUPTED BYTES" * 20)

            # get_conn() must quarantine corrupt DB and recover intact row from .bak
            rec_conn = get_conn(db_path)
            try:
                cnt = rec_conn.execute("SELECT COUNT(*) FROM ohlcv_daily WHERE symbol='2330.TW'").fetchone()[0]
                self.assertEqual(cnt, 1)
            finally:
                rec_conn.close()
            quarantined = list(Path(tmp).glob("test.sqlite3.corrupt.*"))
            self.assertEqual(len(quarantined), 1)

    def test_export_health_manifest_downgrades_stale_preserved_tw_and_recovers_corrupt(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site_data = Path(tmp) / "site_data"
            site_data.mkdir()
            db_path = Path(tmp) / "mr.sqlite3"
            conn = get_conn(db_path)
            try:
                # Write a manifest where TW falsely says FRESH from 2026-12-24
                mf = site_data / "manifest.json"
                mf.write_text(
                    json.dumps(
                        {
                            "markets": {
                                "tw": {
                                    "as_of_date": "2026-12-24",
                                    "market_data_as_of_utc": "2026-12-24T05:30:00Z",
                                    "freshness_status": "FRESH",
                                    "integrity_status": "PASS",
                                    "coverage_pct": 100.0,
                                }
                            }
                        }
                    ),
                    encoding="utf-8",
                )
                with patch("etl.run_pipeline.SITE_DATA_DIR", site_data):
                    export_health_manifest(conn)
                out = json.loads(mf.read_text(encoding="utf-8"))
                self.assertEqual(out["markets"]["tw"]["freshness_status"], "STALE")

                # Corrupt manifest recovery
                mf.write_text("{corrupt", encoding="utf-8")
                with patch("etl.run_pipeline.SITE_DATA_DIR", site_data):
                    export_health_manifest(conn)
                out2 = json.loads(mf.read_text(encoding="utf-8"))
                self.assertTrue(out2.get("manifest_corrupt_recovered"))
            finally:
                conn.close()

    def test_isolated_data_live_and_http_chain_e2e(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            site_dir = Path(tmp) / "site"
            data_dir = site_dir / "data"
            (data_dir / "charts" / "crypto").mkdir(parents=True)
            (data_dir / "charts" / "tw").mkdir(parents=True)
            (data_dir / "manifest.json").write_text(
                json.dumps(
                    {
                        "schema_version": "3.1",
                        "markets": {
                            "crypto": {"freshness_status": "FRESH", "integrity_status": "PASS", "as_of_date": "2026-12-30"},
                            "tw": {"freshness_status": "FRESH", "integrity_status": "PASS", "as_of_date": "2026-12-29"},
                        },
                    }
                ),
                encoding="utf-8",
            )
            (data_dir / "latest_crypto.json").write_text(json.dumps({"stocks": [{"code": "BTCUSDT"}]}), encoding="utf-8")
            (data_dir / "crypto_chart_index.json").write_text(json.dumps({"symbols": {"BTCUSDT": 0}}), encoding="utf-8")
            (data_dir / "charts" / "crypto" / "s0.json").write_text(json.dumps({"BTCUSDT": {"d1": []}}), encoding="utf-8")
            (data_dir / "latest_tw.json").write_text(json.dumps({"stocks": [{"code": "2330"}]}), encoding="utf-8")
            (data_dir / "charts" / "tw" / "s0.json").write_text(json.dumps({"2330": {"d1": []}}), encoding="utf-8")

            res = _verify_isolated_data_live_and_http(site_dir, markets=["tw","crypto"])
            self.assertEqual(res["status"], "PASS", res)
            self.assertTrue(res["cross_market_isolation_ok"])
            self.assertEqual(res["http_endpoints"]["data/manifest.json"]["http_status"], 200)
            self.assertEqual(res["http_endpoints"]["data/latest_crypto.json"]["http_status"], 200)

    def test_v231_exact_closed_bar_equality_zero_one_bar_tolerance(self) -> None:
        """P0 Req 1: Exact closed K-line equality per symbol; zero one-bar tolerance (1D, 1H, 4H, 30M)."""
        # 1. Crypto 30M: 1 bar behind (03:30Z when expected 04:00Z) must be STALE, never FRESH
        now_crypto = datetime(2026, 12, 30, 4, 10, tzinfo=timezone.utc)
        c30_behind = classify_market_freshness(
            "crypto", "2026-12-30T03:30:00Z", primary_timeframe="30m", now_utc=now_crypto, coverage_pct=100.0
        )
        self.assertEqual(c30_behind["freshness_status"], "STALE")

        # 2. Equity 1H: 1 bar (60m) behind (12:00 TST = 04:00Z when expected 13:00 TST = 05:00Z) must NOT be fresh
        now_tw_1h = datetime(2026, 12, 30, 5, 10, tzinfo=timezone.utc)  # 13:10 TST; expected 1H = 13:00 TST (05:00Z)
        open_11_tst = int(datetime(2026, 12, 30, 3, 0, tzinfo=timezone.utc).timestamp())  # closes at 12:00 TST (1 bar behind!)
        open_12_tst = int(datetime(2026, 12, 30, 4, 0, tzinfo=timezone.utc).timestamp())  # closes at 13:00 TST (exact!)
        stocks = [
            {
                "code": "2330",
                "bars_1d": [["2026-12-29", 100, 102, 99, 101, 1000]] * 30,
                "bars_1h": _mk_tw_1h_bars(datetime.fromtimestamp(open_12_tst+3600, timezone.utc), close=101),
            },
            {
                "code": "2317",
                "bars_1d": [["2026-12-29", 100, 102, 99, 101, 1000]] * 30,
                "bars_1h": _mk_tw_1h_bars(datetime.fromtimestamp(open_11_tst+3600, timezone.utc), close=101),
            },
            {
                "code": "2454",
                "bars_1d": [["2026-12-30", 100, 102, 99, 101, 1000]] * 30,  # future unclosed 1D during active session!
                "bars_1h": [],
            },
        ]
        val = _build_equity_timeframe_validation(
            "tw", stocks, official_universe_count=3, as_of_date="2026-12-29", now_dt=now_tw_1h
        )
        # Only 2330 matches exact 13:00 TST 1H bar; 2317 (1 bar behind) is stale!
        self.assertEqual(val["by_timeframe"]["1h"]["fresh_symbols"], 1)
        self.assertEqual(val["by_timeframe"]["1h"]["stale_symbols"], 1)
        # 2454 has future 1D date -> counted as future anomaly, NOT fresh!
        self.assertEqual(val["by_timeframe"]["1d"]["fresh_symbols"], 2)
        self.assertEqual(val["by_timeframe"]["1d"]["future_anomaly_symbols"], 1)
        self.assertEqual(val["by_timeframe"]["1d"]["tf_freshness_status"], "SOURCE_ERROR")

    def test_v231_1_latest_plus_99_stale_never_fresh_and_3_rates_separated(self) -> None:
        """P0 Req 2 & Req 4: 1 latest + 99 stale must NOT be FRESH; historical/fresh/scan rates strictly separated."""
        now_tw = datetime(2026, 12, 30, 6, 0, tzinfo=timezone.utc)  # 14:00 TST after close
        open_13_tst = int(datetime(2026, 12, 30, 5, 0, tzinfo=timezone.utc).timestamp())  # closes 13:30 TST (exact)
        stocks = [
            {
                "code": "2330",
                "bars_1d": [["2026-12-30", 100, 102, 99, 101, 1000]] * 30,
                "bars_1h": _mk_tw_1h_bars(datetime.fromtimestamp(open_13_tst+1800, timezone.utc), close=101),
            }
        ]
        for i in range(99):
            stocks.append(
                {
                    "code": f"{1100 + i}",
                    "bars_1d": [["2026-12-24", 100, 102, 99, 101, 1000]] * 30,
                    "bars_1h": [],
                }
            )
        val = _build_equity_timeframe_validation(
            "tw", stocks, official_universe_count=100, as_of_date="2026-12-30", now_dt=now_tw
        )
        self.assertEqual(val["by_timeframe"]["1d"]["coverage_pct"], 100.0)
        self.assertEqual(val["historical_coverage_pct"], 100.0)
        self.assertEqual(val["fresh_coverage_pct"], 1.0)
        self.assertEqual(val["structure_scan_rate_pct"], 1.0)
        self.assertNotEqual(val["by_timeframe"]["1d"]["tf_freshness_status"], "FRESH")
        self.assertEqual(val["by_timeframe"]["1d"]["tf_freshness_status"], "PARTIAL_COVERAGE")

        # Manifest claiming FRESH with coverage_pct=100 but fresh_coverage_pct=1.0 must fail-closed as PARTIAL_COVERAGE
        with tempfile.TemporaryDirectory() as tmp:
            mf = Path(tmp) / "manifest.json"
            mf.write_text(
                json.dumps(
                    {
                        "schema_version": "3.1",
                        "generated_at_utc": "2026-12-30 05:45 UTC",
                        "markets": {
                            "tw": _mk_canonical_manifest_entry(
                                "tw",
                                as_of_utc="2026-12-30T05:30:00Z",
                                generated_utc="2026-12-30T05:45:00Z",
                                official=100,
                                valid=100,
                                hist=100,
                                fresh=1,
                                scanned=1,
                            )
                        }
                    }
                ),
                encoding="utf-8",
            )
            res = validate_manifest_fail_closed(mf, "tw", now_utc=now_tw)
            self.assertFalse(res["manifest_valid"])
            self.assertEqual(res["freshness_status"], "PARTIAL_COVERAGE")

    def test_v231_manifest_fail_closed_adversarial_inputs(self) -> None:
        """P0 Req 3: Fail-closed for missing required fields, future timestamps, wrong types, unreasonable coverage."""
        now_dt = datetime(2026, 12, 30, 6, 0, tzinfo=timezone.utc)
        base_valid = _mk_canonical_manifest_entry(
            "tw",
            as_of_utc="2026-12-30T05:30:00Z",
            generated_utc="2026-12-30T05:45:00Z",
            official=1960,
            valid=1950,
            hist=1950,
            fresh=1950,
            scanned=1000,
        )
        adversarial_cases = [
            ("missing_coverage_pct", {k: v for k, v in base_valid.items() if k != "coverage_pct"}),
            ("future_market_as_of", {**base_valid, "market_data_as_of_utc": "2026-12-31T05:30:00Z"}),
            ("future_generated_at", {**base_valid, "data_generated_at_utc": "2026-12-30T09:00:00Z"}),
            ("wrong_type_coverage_str", {**base_valid, "coverage_pct": "99.5"}),
            ("wrong_type_coverage_bool", {**base_valid, "coverage_pct": True}),
            ("wrong_type_status_int", {**base_valid, "freshness_status": 200}),
            ("wrong_type_symbols_bool", {**base_valid, "symbols_succeeded": True}),
            ("unreasonable_coverage_gt_100", {**base_valid, "coverage_pct": 150.0}),
            ("unreasonable_coverage_neg", {**base_valid, "coverage_pct": -5.0}),
            ("fresh_gt_valid_coverage", {**base_valid, "coverage_pct": 80.0, "fresh_coverage_pct": 95.0}),
            ("succeeded_gt_requested", {**base_valid, "symbols_succeeded": 2000, "symbols_requested": 1960}),
            ("unknown_freshness_state", {**base_valid, "freshness_status": "SUPER_FRESH"}),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            mf = Path(tmp) / "manifest.json"
            # Verify control baseline passes
            mf.write_text(json.dumps({"schema_version": "3.1", "generated_at_utc": "2026-12-30 05:45 UTC", "markets": {"tw": base_valid}}), encoding="utf-8")
            ctrl = validate_manifest_fail_closed(mf, "tw", now_utc=now_dt)
            self.assertTrue(ctrl["manifest_valid"], ctrl)
            self.assertEqual(ctrl["freshness_status"], "FRESH")

            for name, payload in adversarial_cases:
                mf.write_text(json.dumps({"schema_version": "3.1", "generated_at_utc": "2026-12-30 05:45 UTC", "markets": {"tw": payload}}), encoding="utf-8")
                res = validate_manifest_fail_closed(mf, "tw", now_utc=now_dt)
                self.assertFalse(res["manifest_valid"], f"Case {name} should fail-closed: {res}")
                self.assertEqual(res["freshness_status"], "SOURCE_ERROR", f"Case {name}: {res}")

        # Non-finite float coverage directly into classify_market_freshness
        nan_res = classify_market_freshness(
            "tw", "2026-12-30T05:30:00Z", primary_timeframe="1d", now_utc=now_dt, coverage_pct=float("nan")
        )
        self.assertEqual(nan_res["freshness_status"], "SOURCE_ERROR")

    def test_v231_tw_dual_board_must_both_equal_expected_trading_day(self) -> None:
        """P0 Req 5: TWSE and TPEx dates MUST BOTH equal expected_tw_date (not merely mutually equal)."""
        from etl.run_pipeline import run_tw_pipeline

        with tempfile.TemporaryDirectory() as tmp:
            site_data = Path(tmp) / "site_data"
            site_data.mkdir()
            existing_latest = site_data / "latest_tw.json"
            sentinel = '{"preserved":"sentinel_tw_v231"}'
            existing_latest.write_text(sentinel, encoding="utf-8")

            db_path = Path(tmp) / "tw_gate.sqlite3"
            conn = get_conn(db_path)
            try:
                # Both TWSE (850) and TPEx (750) mutually agree on 2026-12-29,
                # while expected_tw_date is 2026-12-30! Gate MUST fail-closed and preserve sentinel!
                twse_rows = [
                    {"trade_date": "2026-12-29", "code": f"{1100 + i}", "name": f"T{i}", "board": "TWSE", "sector": "電子", "close": 50.0, "change": 0.5, "change_pct": 1.0, "volume": 100000.0, "trade_value": 5000000.0, "market_cap": 1e9, "listing_date": "2020-01-01"}
                    for i in range(850)
                ]
                tpex_rows = [
                    {"trade_date": "2026-12-29", "code": f"{3000 + i}", "name": f"O{i}", "board": "TPEX", "sector": "電子", "close": 40.0, "change": 0.4, "change_pct": 1.0, "volume": 80000.0, "trade_value": 3200000.0, "market_cap": 5e8, "listing_date": "2020-01-01"}
                    for i in range(750)
                ]
                fake_official = {
                    "sector_map": {},
                    "shares_map": {},
                    "listing_map": {},
                    "daily_rows": twse_rows + tpex_rows,
                    "official_eligible_count": 1600,
                    "twse_count": 850,
                    "tpex_count": 750,
                    "twse_source": "openapi_stock_day_all",
                    "tpex_source": "daily_close_quotes",
                    "expected_tw_date": "2026-12-30",
                    "inst_rows": [],
                    "tpex_idx_bars": [],
                    "twse_date": "2026-12-29",
                    "tpex_date": "2026-12-29",
                    "t86_date": "2026-12-29",
                    "errors": [],
                }
                fake_stocks = [
                    {"code": r["code"], "yahoo_symbol": f"{r['code']}.{'TW' if r['board']=='TWSE' else 'TWO'}", "exchange": r["board"], "liquid": True, "rs": 85, "bars_1d": [["2026-12-29", 49, 51, 48, 50, 1000]] * 30}
                    for r in (twse_rows + tpex_rows)
                ]
                fake_analytics = {
                    "as_of_date": "2026-12-29",
                    "stocks": fake_stocks,
                    "concepts_data": {"concepts": []},
                    "replay_dates": ["2026-12-29"],
                    "replay_snapshots": {"2026-12-29": {}},
                }
                fake_integrity = {
                    "status": "PASS",
                    "coverage_3d": {"h1_coverage": {"count": 0, "pct": 0.0, "rs80_pct": 0.0}},
                    "data_health": {"concepts_total": 0, "l2_real_coverage_pct": 0.0, "l3_concept_coverage_pct": 0.0},
                }
                fake_tax = {"watchlist_priority": {"tw": []}, "concepts_master": [], "concept_members_tw": {}, "subindustry_map_tw": {}, "cross_market_pairs": []}

                with patch("etl.run_pipeline.SITE_DATA_DIR", site_data), \
                     patch("etl.run_pipeline.fetch_tw_official_universe", return_value=fake_official), \
                     patch("etl.run_pipeline._sync_yahoo_symbols_incremental", return_value=({}, [])), \
                     patch("etl.run_pipeline.build_market_analytics", return_value=fake_analytics), \
                     patch("etl.run_pipeline.run_integrity_checks", return_value=fake_integrity), \
                     patch("etl.run_pipeline.resolve_market_concepts", return_value=([], [], [])), \
                     patch("etl.run_pipeline.sync_taxonomy_to_db"), \
                     patch("etl.run_pipeline.get_external_source_freshness", return_value={"tpex_industry_chain": {}, "unified_taxonomy_updated_at": ""}):
                    out = run_tw_pipeline(conn, fake_tax, max_1h_seconds=0)

                self.assertEqual(out["integrity"]["status"], "FAIL")
                self.assertTrue(out["integrity"].get("preserved_last_valid_data"))
                self.assertFalse(out["universe_breakdown"]["twse_matches_expected"])
                self.assertFalse(out["universe_breakdown"]["tpex_matches_expected"])
                # Sentinel MUST remain completely untouched!
                self.assertEqual(existing_latest.read_text(encoding="utf-8"), sentinel)
            finally:
                conn.close()

    def test_v231_sqlite_rotating_backups_durable_across_distinct_gha_runs(self) -> None:
        """P0 Req 10: Verify multi-generation rotating SQLite backups survive across distinct GHA runs & recover."""
        import shutil

        # 1. Verify workflow YAML files cache primary + all rotating backup generations & verify-before-publish in update-tw.yml
        for wf_name, db_file in [
            ("update-tw.yml", "data/market_radar.sqlite3"),
            ("update-us.yml", "data/market_radar.sqlite3"),
            ("backfill.yml", "data/market_radar.sqlite3"),
            ("update-crypto.yml", "data/market_radar_crypto.sqlite3"),
        ]:
            text = (REPO_ROOT / ".github" / "workflows" / wf_name).read_text(encoding="utf-8")
            for suffix in ("", ".bak", ".bak.1", ".bak.2"):
                self.assertIn(f"{db_file}{suffix}", text, f"{wf_name} missing cache path {db_file}{suffix}")
        tw_wf = (REPO_ROOT / ".github" / "workflows" / "update-tw.yml").read_text(encoding="utf-8")
        self.assertLess(
            tw_wf.index("Verify data integrity before publish"),
            tw_wf.index("Publish snapshots to orphan data-live branch"),
            "update-tw.yml must verify integrity BEFORE publishing to data-live",
        )

        # 2. Simulate 3 distinct GitHub Actions runs using isolated workspaces + cache transfer of exact cached paths
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cache_store = root / "gha_cache"
            cache_store.mkdir()

            def _sim_cache_restore(run_dir: Path) -> None:
                (run_dir / "data").mkdir(parents=True, exist_ok=True)
                for fname in ("market_radar.sqlite3", "market_radar.sqlite3.bak", "market_radar.sqlite3.bak.1", "market_radar.sqlite3.bak.2"):
                    src = cache_store / fname
                    if src.exists():
                        shutil.copy2(src, run_dir / "data" / fname)

            def _sim_cache_save(run_dir: Path) -> None:
                for fname in ("market_radar.sqlite3", "market_radar.sqlite3.bak", "market_radar.sqlite3.bak.1", "market_radar.sqlite3.bak.2"):
                    src = run_dir / "data" / fname
                    if src.exists():
                        shutil.copy2(src, cache_store / fname)

            # GHA Run 1: Insert row 2026-12-28 & create backup (.bak)
            run1 = root / "run1"
            _sim_cache_restore(run1)
            db1 = run1 / "data" / "market_radar.sqlite3"
            c1 = get_conn(db1)
            c1.execute("INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) VALUES ('2330.TW', '2026-12-28', 100, 102, 99, 101, 101, 1000, 101000)")
            c1.commit()
            c1.close()
            b1 = ensure_sqlite_healthy_and_backup(db1, create_backup=True)
            self.assertTrue(b1["backup_updated"])
            self.assertEqual(len(b1["backup_generations"]), 1)
            _sim_cache_save(run1)

            # GHA Run 2 (distinct runner workspace): Restore cache, insert row 2026-12-29 & rotate (.bak + .bak.1)
            run2 = root / "run2"
            _sim_cache_restore(run2)
            db2 = run2 / "data" / "market_radar.sqlite3"
            c2 = get_conn(db2)
            c2.execute("INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) VALUES ('2330.TW', '2026-12-29', 102, 105, 101, 104, 104, 1200, 124800)")
            c2.commit()
            c2.close()
            b2 = ensure_sqlite_healthy_and_backup(db2, create_backup=True)
            self.assertTrue(b2["backup_updated"])
            self.assertEqual(len(b2["backup_generations"]), 2)
            _sim_cache_save(run2)

            # GHA Run 3 (distinct runner workspace): Corrupt BOTH primary DB AND newest .bak -> must recover from .bak.1!
            run3 = root / "run3"
            _sim_cache_restore(run3)
            db3 = run3 / "data" / "market_radar.sqlite3"
            db3.write_bytes(b"CORRUPT_PRIMARY_DB_BYTES" * 30)
            (run3 / "data" / "market_radar.sqlite3.bak").write_bytes(b"CORRUPT_NEWEST_BAK_BYTES" * 30)
            rec = ensure_sqlite_healthy_and_backup(db3, create_backup=False)
            self.assertTrue(rec["recovered_from_backup"])
            self.assertEqual(rec["recovered_from_generation"], "market_radar.sqlite3.bak.1")
            c3 = get_conn(db3)
            try:
                rows = c3.execute("SELECT trade_date FROM ohlcv_daily WHERE symbol='2330.TW' ORDER BY trade_date").fetchall()
                self.assertEqual([r[0] for r in rows], ["2026-12-28"])
            finally:
                c3.close()

    def test_v231_structure_scanner_exact_1h_equality_and_rates(self) -> None:
        """P0 Req 1 & Req 2 in P1 structure scanner: 1H one-bar-behind rejected (zero tolerance) & 3 rates separated."""
        from etl.structure_scanner import run_structure_scan

        now_tw = datetime(2026, 12, 30, 5, 10, tzinfo=timezone.utc)  # 13:10 TST -> expected 1H = 13:00 TST (05:00Z)
        exp_1h_close_ms = int(datetime(2026, 12, 30, 5, 0, tzinfo=timezone.utc).timestamp() * 1000)
        one_bar_behind_ms = exp_1h_close_ms - 3_600_000  # 12:00 TST (previously passed 90m tolerance!)

        def _mk_1h_bars(n: int, end_close_ms: int) -> list[dict[str, float]]:
            out = []
            for i in range(n):
                c_ms = end_close_ms - (n - 1 - i) * 3_600_000
                o_ms = c_ms - 3_600_000
                out.append({"time": o_ms, "closeTime": c_ms, "open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0, "volume": 500.0})
            return out

        with tempfile.TemporaryDirectory() as tmp:
            site_data = Path(tmp) / "site_data"
            site_data.mkdir()
            db_path = Path(tmp) / "p1_exact.sqlite3"
            custom = {
                "market_manifest": _mk_canonical_manifest_entry(
                    "tw",
                    as_of_utc="2026-12-29T05:30:00Z",
                    generated_utc="2026-12-30T05:05:00Z",
                    official=3,
                    valid=3,
                    hist=3,
                    fresh=3,
                    scanned=1,
                    h1_close_utc="2026-12-30T05:00:00Z",
                    h1_valid=3,
                    h1_hist=2,
                    h1_fresh=2,
                ),
                "official_universe_count": 3,
                "symbols": ["2330", "2317", "2454"],
                "bars_by_code": {
                    "2330": _mk_1h_bars(60, exp_1h_close_ms),     # history OK + exact fresh -> scanned
                    "2317": _mk_1h_bars(60, one_bar_behind_ms),   # history OK + 1 bar behind -> STALE (NOT scanned!)
                    "2454": _mk_1h_bars(20, exp_1h_close_ms),     # insufficient history + exact fresh -> NOT scanned
                },
                "stock_meta_by_code": {
                    "2330": {"exchange": "TWSE", "name": "TSMC"},
                    "2317": {"exchange": "TWSE", "name": "HonHai"},
                    "2454": {"exchange": "TWSE", "name": "MediaTek"},
                },
            }
            res = run_structure_scan("tw", db_path=db_path, site_data_dir=site_data, now_utc=now_tw, custom_inputs=custom)
            self.assertEqual(res["counts"]["history_sufficient_count"], 2)
            self.assertEqual(res["counts"]["latest_bar_fresh_count"], 2)
            self.assertEqual(res["counts"]["stale_latest_bar_count"], 1)
            self.assertEqual(res["counts"]["structure_scanned_count"], 1)
            self.assertEqual(res["rates"]["historical_coverage_pct"], 66.67)
            self.assertEqual(res["rates"]["fresh_coverage_pct"], 66.67)
            self.assertEqual(res["rates"]["structure_scan_rate_pct"], 33.33)

    # =========================================================================
    # V2.3.2 Independent GPT 6.2 Sol Medium + Dot Audit Hardening Tests
    # =========================================================================

    def test_v232_p0_1_all_14_adversarial_manifest_counterexamples_unified(self) -> None:
        """P0-1: All 14 adversarial counterexamples (10 GPT + 4 Dot) MUST fail-closed across calendar, scanner & prescreen."""
        import copy
        from etl.gemini_prescreen import _check_market_freshness_gate
        from etl.structure_scanner import _read_market_manifest_fail_closed, run_structure_scan

        now_dt = datetime(2026, 12, 30, 15, 30, 0, tzinfo=timezone.utc)
        base_tw = _mk_canonical_manifest_entry(
            "tw",
            as_of_utc="2026-12-30T05:30:00Z",
            generated_utc="2026-12-30T06:00:00Z",
            freshness_status="MARKET_CLOSED_EXPECTED",
            official=100,
            valid=100,
            hist=100,
            fresh=100,
            scanned=80,
            h1_close_utc="2026-12-30T05:30:00Z",
            h1_valid=100,
            h1_hist=80,
            h1_fresh=80,
        )

        # Control baseline MUST pass identically across all 3 consumers
        with tempfile.TemporaryDirectory() as tmp:
            site_dir = Path(tmp)
            mf_path = site_dir / "manifest.json"
            mf_path.write_text(json.dumps({"schema_version": "3.1", "generated_at_utc": "2026-12-30 15:30 UTC", "markets": {"tw": base_tw}}), encoding="utf-8")
            self.assertTrue(validate_manifest_fail_closed(mf_path, "tw", now_utc=now_dt)["manifest_valid"])
            self.assertTrue(_read_market_manifest_fail_closed(site_dir, "tw", now_utc=now_dt)["manifest_valid"])
            self.assertTrue(_check_market_freshness_gate("tw", site_dir, now_utc=now_dt)["allowed"])

            # Construct all 14 adversarial counterexamples (10 GPT + 4 Dot)
            c1 = copy.deepcopy(base_tw)
            for k in ("fresh_coverage_pct", "historical_coverage_pct", "structure_scan_rate_pct"):
                c1.pop(k, None)

            c2 = copy.deepcopy(base_tw)
            for k in ("coverage_pct", "fresh_coverage_pct", "historical_coverage_pct", "structure_scan_rate_pct"):
                c2.pop(k, None)

            c3 = copy.deepcopy(base_tw)
            c3["counts"]["latest_bar_fresh_count"] = 1
            c3["counts"]["stale_symbols"] = 99
            c3["timeframe_validation"]["latest_bar_fresh_count"] = 1
            c3["timeframe_validation"]["stale_symbols"] = 99
            c3["timeframe_validation"]["by_timeframe"]["1d"]["fresh_symbols"] = 1
            c3["timeframe_validation"]["by_timeframe"]["1d"]["stale_symbols"] = 99
            # Lies: claims 100% fresh_coverage_pct despite 1/100 fresh!
            c3["fresh_coverage_pct"] = 100.0
            c3["timeframe_validation"]["by_timeframe"]["1d"]["fresh_coverage_pct"] = 100.0

            c4 = copy.deepcopy(base_tw)
            c4["symbols_requested"] = 0
            c4["counts"]["official_universe_count"] = 0
            c4["timeframe_validation"]["official_universe_count"] = 0

            c5 = copy.deepcopy(base_tw)
            c5["data_generated_at_utc"] = "2026-12-30T15:30:59Z"  # +59s future!

            c6 = copy.deepcopy(base_tw)
            c6["timeframe_validation"]["by_timeframe"]["1d"]["fresh_symbols"] = 10
            c6["timeframe_validation"]["by_timeframe"]["1d"]["stale_symbols"] = 90
            c6["timeframe_validation"]["by_timeframe"]["1d"]["fresh_coverage_pct"] = 99.0  # nested contradiction

            c7 = copy.deepcopy(base_tw)
            c7["latest_closed_candle_utc"] = "2026-12-29T05:30:00Z"  # contradicts market_data_as_of_utc 12/30!

            c8_root = {"schema_version": "3.1", "generated_at_utc": "2099-01-01T00:00:00Z", "markets": {"tw": copy.deepcopy(base_tw)}}

            c9 = copy.deepcopy(base_tw)
            c9["counts"]["valid_market_data_count"] = True  # bool masquerading as int

            c10 = copy.deepcopy(base_tw)
            c10["counts"]["structure_scanned_count"] = 95  # exceeds trigger TF hist/fresh=80
            c10["timeframe_validation"]["structure_scanned_count"] = 95
            c10["timeframe_validation"]["by_timeframe"]["1h"]["structure_scannable_symbols"] = 95
            c10["structure_scan_rate_pct"] = 95.0
            c10["timeframe_validation"]["by_timeframe"]["1h"]["structure_scan_rate_pct"] = 95.0

            # Dot's exact 4 counterexamples (also verify against delivery_v231/DOT_ADVERSARIAL_GATE_RETEST.json if present)
            dot_cases = [
                ("dot_11_missing_fresh_and_counts", {
                    "freshness_status": "FRESH", "integrity_status": "PASS",
                    "market_data_as_of_utc": "2026-12-30T05:30:00Z", "coverage_pct": 100.0,
                }),
                ("dot_12_missing_fresh_1fresh99stale_in_counts", {
                    "freshness_status": "FRESH", "integrity_status": "PASS",
                    "market_data_as_of_utc": "2026-12-30T05:30:00Z", "coverage_pct": 100.0,
                    "counts": {"official_universe": 100, "latest_data_fresh": 1, "stale": 99},
                }),
                ("dot_13_future_generated_30s", {
                    "freshness_status": "FRESH", "integrity_status": "PASS",
                    "market_data_as_of_utc": "2026-12-30T05:30:00Z", "coverage_pct": 100.0,
                    "fresh_coverage_pct": 100, "data_generated_at_utc": "2026-12-30T15:30:30Z",
                }),
                ("dot_14_zero_requested_positive_succeeded", {
                    "freshness_status": "FRESH", "integrity_status": "PASS",
                    "market_data_as_of_utc": "2026-12-30T05:30:00Z", "coverage_pct": 100.0,
                    "fresh_coverage_pct": 100, "symbols_requested": 0, "symbols_succeeded": 1,
                }),
            ]

            root_ok_hdr = {"schema_version": "3.1", "generated_at_utc": "2026-12-30 15:30 UTC"}
            all_14: list[tuple[str, dict]] = [
                ("gpt_01_missing_3_coverages", {**root_ok_hdr, "markets": {"tw": c1}}),
                ("gpt_02_missing_all_coverages_scanner", {**root_ok_hdr, "markets": {"tw": c2}}),
                ("gpt_03_1_of_100_claims_100pct", {**root_ok_hdr, "markets": {"tw": c3}}),
                ("gpt_04_requested_zero", {**root_ok_hdr, "markets": {"tw": c4}}),
                ("gpt_05_future_59s_generated", {**root_ok_hdr, "markets": {"tw": c5}}),
                ("gpt_06_nested_tf_contradiction", {**root_ok_hdr, "markets": {"tw": c6}}),
                ("gpt_07_primary_timestamps_contradict", {**root_ok_hdr, "markets": {"tw": c7}}),
                ("gpt_08_root_generated_2099", c8_root),
                ("gpt_09_bool_count_type", {**root_ok_hdr, "markets": {"tw": c9}}),
                ("gpt_10_scanned_exceeds_trigger_eligible", {**root_ok_hdr, "markets": {"tw": c10}}),
                *[(name, {**root_ok_hdr, "markets": {"tw": payload}}) for name, payload in dot_cases],
            ]

            db_path = site_dir / "p1_adv.sqlite3"
            for label, root_obj in all_14:
                with self.subTest(counterexample=label):
                    mf_path.write_text(json.dumps(root_obj), encoding="utf-8")
                    cal_res = validate_manifest_fail_closed(mf_path, "tw", now_utc=now_dt)
                    sc_res = _read_market_manifest_fail_closed(site_dir, "tw", now_utc=now_dt)
                    p2_res = _check_market_freshness_gate("tw", site_dir, now_utc=now_dt)
                    # Also verify run_structure_scan refuses custom_inputs bypass!
                    p1_run = run_structure_scan(
                        "tw", db_path=db_path, site_data_dir=site_dir, now_utc=now_dt,
                        custom_inputs={
                            "market_manifest": root_obj["markets"]["tw"] if label != "gpt_08_root_generated_2099" else None,
                            "official_universe_count": 100, "symbols": [], "bars_by_code": {}, "stock_meta_by_code": {},
                        },
                    )
                    self.assertFalse(cal_res["manifest_valid"], f"{label} cal_res={cal_res}")
                    self.assertNotEqual(cal_res["freshness_status"], "FRESH", label)
                    self.assertFalse(sc_res["manifest_valid"], f"{label} sc_res={sc_res}")
                    self.assertNotEqual(sc_res["freshness_status"], "FRESH", label)
                    self.assertFalse(p2_res["allowed"], f"{label} p2_res={p2_res}")
                    self.assertTrue(p1_run["scan_status"].startswith("SKIPPED_"), f"{label} p1={p1_run['scan_status']}")
                    self.assertFalse(p1_run["watermark_advanced"], label)
                    if label in ("gpt_05_future_59s_generated", "gpt_08_root_generated_2099"):
                        self.assertTrue(cal_res.get("clock_anomaly"), f"{label} must flag clock_anomaly")

            # Also verify live against delivery_v231/DOT_ADVERSARIAL_GATE_RETEST.json if present
            dot_file = REPO_ROOT / "delivery_v231" / "DOT_ADVERSARIAL_GATE_RETEST.json"
            if dot_file.exists():
                dot_json = json.loads(dot_file.read_text(encoding="utf-8"))
                dot_now = datetime.fromisoformat(dot_json["now_utc"])
                for item in dot_json["cases"]:
                    mf_path.write_text(json.dumps({"markets": {"tw": item["test_input"]}}), encoding="utf-8")
                    res = validate_manifest_fail_closed(mf_path, "tw", now_utc=dot_now)
                    self.assertFalse(res["manifest_valid"], f"Dot file case {item['case']}: {res}")

    def test_v232_p0_2_calendar_boundaries_tf_separation_and_gates(self) -> None:
        """P0-2: Calendar boundaries, unaligned timestamp rejection, 1D/1H & 4H/30M separation, US daily gate, crypto no or-100."""
        # 1. TW final half-hour (13:00-13:30 TST -> 05:00Z-05:30Z) & unaligned rejection
        tw_1300_open_ms = int(datetime(2026, 12, 30, 5, 0, tzinfo=timezone.utc).timestamp() * 1000)
        tw_1330_close_ms = int(datetime(2026, 12, 30, 5, 30, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertEqual(normalize_and_validate_bar_close_ms("tw", "1h", tw_1300_open_ms), tw_1330_close_ms)
        self.assertEqual(
            expected_latest_closed_bar_utc("tw", "1h", now_utc=datetime(2026, 12, 30, 5, 30, tzinfo=timezone.utc)),
            datetime(2026, 12, 30, 5, 30, tzinfo=timezone.utc),
        )
        self.assertEqual(
            expected_latest_closed_bar_utc("tw", "1h", now_utc=datetime(2026, 12, 30, 5, 29, tzinfo=timezone.utc)),
            datetime(2026, 12, 30, 5, 0, tzinfo=timezone.utc),
        )
        # Unaligned TW 13:15 TST open MUST fail!
        with self.assertRaises(ValueError):
            normalize_and_validate_bar_close_ms("tw", "1h", tw_1300_open_ms + 15 * 60 * 1000)

        # 2. US DST (EDT vs EST) & Early Close (2026-12-24 12:30-13:00 EST -> 17:30Z-18:00Z) & unaligned rejection
        us_ec_last_open_ms = int(datetime(2026, 12, 24, 17, 30, tzinfo=timezone.utc).timestamp() * 1000)
        us_ec_close_ms = int(datetime(2026, 12, 24, 18, 0, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertEqual(normalize_and_validate_bar_close_ms("us", "1h", us_ec_last_open_ms), us_ec_close_ms)
        # 13:30 EST on early-close day MUST fail!
        with self.assertRaises(ValueError):
            normalize_and_validate_bar_close_ms("us", "1h", int(datetime(2026, 12, 24, 18, 30, tzinfo=timezone.utc).timestamp() * 1000))
        # Summer EDT regular close 15:30-16:00 EDT = 19:30Z-20:00Z
        us_edt_last_open_ms = int(datetime(2026, 7, 6, 19, 30, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertEqual(
            normalize_and_validate_bar_close_ms("us", "1h", us_edt_last_open_ms),
            int(datetime(2026, 7, 6, 20, 0, tzinfo=timezone.utc).timestamp() * 1000),
        )

        # 3. Crypto UTC midnight & Binance close_time_ms normalization (exact or -1ms ONLY; arbitrary fails!)
        c_open_ms = int(datetime(2026, 12, 30, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        c_close_exact = c_open_ms + 14_400_000
        self.assertEqual(normalize_and_validate_bar_close_ms("crypto", "4h", c_open_ms, c_close_exact - 1), c_close_exact)
        self.assertEqual(normalize_and_validate_bar_close_ms("crypto", "4h", c_open_ms, c_close_exact), c_close_exact)
        with self.assertRaises(ValueError):
            normalize_and_validate_bar_close_ms("crypto", "4h", c_open_ms + 60_000, c_close_exact - 1)
        with self.assertRaises(ValueError):
            normalize_and_validate_bar_close_ms("crypto", "4h", c_open_ms, c_close_exact - 500)

        # 4. Equities 1D FRESH + 1H STALE vs Crypto 4H FRESH + 30M STALE
        now_tw = datetime(2026, 12, 30, 6, 0, tzinfo=timezone.utc)
        tw_1d_ok_1h_stale = _mk_canonical_manifest_entry(
            "tw", as_of_utc="2026-12-30T05:30:00Z", generated_utc="2026-12-30T05:50:00Z",
            h1_close_utc="2026-12-29T05:30:00Z", official=100, valid=100, hist=100, fresh=100, scanned=0, h1_valid=100, h1_hist=100, h1_fresh=0,
        )
        r_tw_sep = validate_manifest_entry_fail_closed(tw_1d_ok_1h_stale, "tw", now_utc=now_tw)
        self.assertTrue(r_tw_sep["manifest_valid"], r_tw_sep)
        self.assertEqual(r_tw_sep["per_timeframe"]["1d"]["freshness_status"], "FRESH")
        self.assertEqual(r_tw_sep["per_timeframe"]["1h"]["freshness_status"], "STALE")

        now_cr = datetime(2026, 12, 30, 4, 15, tzinfo=timezone.utc)
        cr_4h_ok_30m_stale = _mk_canonical_manifest_entry(
            "crypto", as_of_utc="2026-12-30T04:00:00Z", generated_utc="2026-12-30T04:10:00Z",
            d1_crypto_utc="2026-12-30T00:00:00Z", m30_crypto_utc="2026-12-30T03:30:00Z",
            official=100, valid=100, hist=100, fresh=100, scanned=100, m30_fresh=0,
        )
        r_cr_sep = validate_manifest_entry_fail_closed(cr_4h_ok_30m_stale, "crypto", now_utc=now_cr)
        self.assertFalse(r_cr_sep["manifest_valid"], r_cr_sep)
        self.assertEqual(r_cr_sep["per_timeframe"]["4h"]["freshness_status"], "FRESH")
        self.assertEqual(r_cr_sep["per_timeframe"]["30m"]["freshness_status"], "STALE")
        self.assertEqual(r_cr_sep["freshness_status"], "STALE")

        # 5. US daily gate blocks stale as_of_date != expected_us_date & preserves sentinel
        with tempfile.TemporaryDirectory() as tmp:
            site_data = Path(tmp) / "site_data"
            site_data.mkdir()
            sentinel = '{"preserved":"sentinel_us_v232"}'
            (site_data / "latest_us.json").write_text(sentinel, encoding="utf-8")
            conn = get_conn(Path(tmp) / "us_gate.sqlite3", allow_fresh_init=True)
            try:
                fake_us_univ = [
                    {"code": f"SYM{i}", "yahoo_symbol": f"SYM{i}", "name": f"Sym {i}", "exchange": "NASDAQ", "sector": "Technology", "sub_industry": "Software", "market_cap": 1e10, "listing_date": "2020-01-01", "themes": []}
                    for i in range(3100)
                ]
                fake_stocks = [
                    {"code": u["code"], "yahoo_symbol": u["yahoo_symbol"], "exchange": "NASDAQ", "liquid": True, "rs": 85, "bars_1d": [["2026-12-24", 100, 102, 99, 101, 10000]] * 30}
                    for u in fake_us_univ
                ]
                fake_analytics = {"as_of_date": "2026-12-24", "stocks": fake_stocks, "concepts_data": {"concepts": []}, "replay_dates": ["2026-12-24"], "replay_snapshots": {"2026-12-24": {}}}
                fake_integrity = {"status": "PASS", "coverage_3d": {"h1_coverage": {"count": 0, "pct": 0.0, "rs80_pct": 0.0}}, "data_health": {"concepts_total": 0, "l2_real_coverage_pct": 0.0, "l3_concept_coverage_pct": 0.0}}
                fake_tax = {"watchlist_priority": {"us": []}, "concepts_master": [], "concept_members_us": {}, "cross_market_pairs": []}
                fixed_exp_us = datetime(2026, 12, 29, 21, 0, tzinfo=timezone.utc)
                with patch("etl.run_pipeline.SITE_DATA_DIR", site_data), \
                     patch("etl.run_pipeline.fetch_us_full_universe", return_value=(fake_us_univ, {"official_eligible_count": 3100, "exchange_counts": {"NASDAQ": 3100}}, [])), \
                     patch("etl.run_pipeline._sync_yahoo_symbols_incremental", return_value=({}, [])), \
                     patch("etl.run_pipeline.build_market_analytics", return_value=fake_analytics), \
                     patch("etl.run_pipeline.run_integrity_checks", return_value=fake_integrity), \
                     patch("etl.run_pipeline.resolve_market_concepts", return_value=([], [], [])), \
                     patch("etl.run_pipeline.sync_taxonomy_to_db"), \
                     patch("etl.run_pipeline.get_external_source_freshness", return_value={"us_thematic_etfs": {}, "unified_taxonomy_updated_at": ""}), \
                     patch("etl.run_pipeline.expected_latest_closed_bar_utc", return_value=fixed_exp_us):
                    out = run_us_pipeline(conn, fake_tax, max_1h_seconds=0)
                self.assertEqual(out["integrity"]["status"], "FAIL")
                self.assertTrue(out["integrity"].get("preserved_last_valid_data"))
                self.assertEqual((site_data / "latest_us.json").read_text(encoding="utf-8"), sentinel)
            finally:
                conn.close()

        # 6. export_health_manifest NEVER uses `or 100.0` for crypto coverage_pct=0.0
        with tempfile.TemporaryDirectory() as tmp:
            site_data = Path(tmp) / "site_data"
            site_data.mkdir()
            conn = get_conn(Path(tmp) / "cr_cov0.sqlite3", allow_fresh_init=True)
            try:
                mf = site_data / "manifest.json"
                now_c = datetime.now(timezone.utc)
                exp_4h = expected_latest_closed_bar_utc("crypto", "4h", now_utc=now_c)
                mf.write_text(
                    json.dumps({
                        "markets": {
                            "crypto": {
                                "freshness_status": "FRESH",
                                "integrity_status": "PASS",
                                "market_data_as_of_utc": exp_4h.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                "coverage_pct": 0.0,
                            }
                        }
                    }),
                    encoding="utf-8",
                )
                with patch("etl.run_pipeline.SITE_DATA_DIR", site_data):
                    export_health_manifest(conn)
                out_mf = json.loads(mf.read_text(encoding="utf-8"))
                self.assertNotEqual(out_mf["markets"]["crypto"]["freshness_status"], "FRESH")
            finally:
                conn.close()

    def test_v232_p0_3_snapshot_content_consistency_and_market_scoped_cli(self) -> None:
        """P0-3: GPT's exact repro (latest 12/30 vs shard 12/29, 1 of 32 shards, SQLite mismatch, manifest FAIL) & --market tw isolation."""
        now_tw = datetime(2026, 12, 30, 6, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            site_data = root / "site" / "data"
            chart_dir = site_data / "charts" / "tw"
            chart_dir.mkdir(parents=True)
            db_path = root / "equities.sqlite3"

            # Build a coherent 32-shard TW snapshot + SQLite ohlcv_daily + tw_official_daily (NO crypto DB or US files!)
            conn = get_conn(db_path, allow_fresh_init=True)
            stocks = []
            shard_objs: dict[int, dict] = {i: {} for i in range(32)}
            for idx, (code, px) in enumerate([("2330", 1080.0), ("2317", 195.5), ("2454", 1320.0)]):
                ys = f"{code}.TW"
                conn.execute(
                    "INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) "
                    "VALUES (?, '2026-12-30', ?, ?, ?, ?, ?, 10000, ?)",
                    (ys, px - 5.0, px + 5.0, px - 10.0, px, px, px * 10000),
                )
                conn.execute(
                    "INSERT INTO tw_official_daily (trade_date, code, name, board, sector, close, change, change_pct, volume, trade_value) "
                    "VALUES ('2026-12-30', ?, ?, 'TWSE', '電子', ?, 1.0, 0.5, 10000, ?)",
                    (code, f"Stock{code}", px, px * 10000),
                )
                sh = shard_for_code(code)
                stocks.append({"code": code, "yahoo_symbol": ys, "sh": sh, "price": px, "exchange": "TWSE"})
                shard_objs[sh][code] = {"d1": _mk_tw_daily_bars("2026-12-30", count=30, close=px)}
            conn.commit()
            conn.close()

            shard_bytes: dict[int, bytes] = {}
            for i in range(32):
                sp = chart_dir / f"s{i}.json"
                sp.write_text(json.dumps(shard_objs[i]), encoding="utf-8")
                shard_bytes[i] = sp.read_bytes()
            top_obj = {s["code"]: shard_objs[s["sh"]][s["code"]] for s in stocks}
            (chart_dir / "top.json").write_text(json.dumps(top_obj), encoding="utf-8")
            top_bytes = (chart_dir / "top.json").read_bytes()

            snap_ev = compute_snapshot_evidence("tw", "2026-12-30", stocks, shard_objs, shard_bytes, top_bytes)
            micro_bc = {
                "expected_tw_date": "2026-12-30",
                "official_universe_trusted": True,
                "twse_official_master_trusted": True,
                "tpex_official_master_trusted": True,
                "completeness_gate_passed": True,
                "completeness_gate_reasons": [],
                "twse": {
                    "board": "TWSE",
                    "official_master_trusted": True,
                    "official_master_source": "live_official",
                    "universe_status": "COMPLETE_VERIFIED",
                    "official_company_common_count": 3,
                    "official_universe_count": 3,
                    "valid_parsed_rows": 3,
                    "board_coverage_pct": 100.0,
                    "dates_seen": ["2026-12-30"],
                    "classification": {
                        "no_quote_or_suspended_in_feed_count": 0,
                        "absent_from_quote_feed_count": 0,
                        "newly_listed_without_quote_count": 0,
                        "missing_or_delisted_from_feed_count": 0,
                        "in_quote_but_not_company_list_count": 0,
                    },
                    "missing_codes": {
                        "no_quote_or_suspended_in_feed": [],
                        "newly_listed_without_quote": [],
                        "missing_or_delisted_from_feed": [],
                        "in_quote_but_not_company_list": [],
                    },
                },
                "tpex": {"board": "TPEX", "official_master_trusted": True, "official_universe_count": 0, "valid_parsed_rows": 0},
                "total_official_universe_count": 3,
                "total_valid_parsed_rows": 3,
                "total_board_coverage_pct": 100.0,
            }
            latest_tw = {
                "market": "tw",
                "as_of_date": "2026-12-30",
                "snapshot_id": snap_ev["snapshot_id"],
                "snapshot_evidence": snap_ev,
                "board_completeness": micro_bc,
                "stocks": stocks,
            }
            (site_data / "latest_tw.json").write_text(json.dumps(latest_tw), encoding="utf-8")

            tw_mf = _mk_canonical_manifest_entry(
                "tw", as_of_utc="2026-12-30T05:30:00Z", generated_utc="2026-12-30T05:50:00Z",
                official=3, valid=3, hist=3, fresh=3, scanned=0, h1_valid=0, h1_hist=0, h1_fresh=0, h1_close_utc=None,
            )
            tw_mf["timeframe_validation"]["by_timeframe"]["1h"]["latest_closed_bar_utc"] = None
            tw_mf["latest_closed_bar_utc"]["1h"] = None
            tw_mf["snapshot_id"] = snap_ev["snapshot_id"]
            tw_mf["snapshot_evidence"] = snap_ev
            tw_mf["integrity"] = {"status": "PASS", "board_completeness": micro_bc}
            (site_data / "manifest.json").write_text(
                json.dumps({"schema_version": "3.1", "generated_at_utc": "2026-12-30 05:50 UTC", "markets": {"tw": tw_mf}}),
                encoding="utf-8",
            )

            # 1. Coherent TW-only verification PASSES even with missing crypto DB & missing US files!
            rep_ok = run_verification(
                market="tw",
                site_data_dir=site_data,
                db_path=db_path,
                crypto_db_path=root / "nonexistent_crypto.sqlite3",
                run_git_chain=False,
                require_sqlite=True,
                now_utc=now_tw,
            )
            self.assertEqual(rep_ok["overall_status"], "PASS", rep_ok)

            # 2. GPT Repro A: latest_tw says 12/30 while shard last K says 12/29 -> MUST FAIL!
            sh_2330 = shard_for_code("2330")
            orig_sh_bytes = (chart_dir / f"s{sh_2330}.json").read_bytes()
            tampered_sh = dict(shard_objs[sh_2330])
            tampered_sh["2330"] = {"d1": _mk_tw_daily_bars("2026-12-29", count=30, close=1080.0)}
            (chart_dir / f"s{sh_2330}.json").write_text(json.dumps(tampered_sh), encoding="utf-8")
            rep_date_bad = verify_market_snapshot_consistency(site_data, "tw", db_path=db_path, now_utc=now_tw)
            self.assertEqual(rep_date_bad["status"], "FAIL")
            self.assertTrue(
                any("shard_1d_fresh_symbols_mismatch" in x or "shard_fresh_1d_count_mismatch" in x or "sqlite_shard_date_mismatch" in x for x in rep_date_bad["issues"]),
                rep_date_bad["issues"],
            )
            (chart_dir / f"s{sh_2330}.json").write_bytes(orig_sh_bytes)

            # 3. GPT Repro B: Only 1 of 32 shards exists (delete s0..s30 except populated) -> MUST FAIL!
            empty_sh_idx = next(i for i in range(32) if not shard_objs[i])
            removed_p = chart_dir / f"s{empty_sh_idx}.json"
            removed_bytes = removed_p.read_bytes()
            removed_p.unlink()
            rep_missing_sh = verify_market_snapshot_consistency(site_data, "tw", db_path=db_path, now_utc=now_tw)
            self.assertEqual(rep_missing_sh["status"], "FAIL")
            self.assertTrue(any("missing_shards:" in x for x in rep_missing_sh["issues"]), rep_missing_sh["issues"])
            removed_p.write_bytes(removed_bytes)

            # 4. GPT Repro C: Manifest invalid -> overall_status MUST be FAIL!
            bad_mf = dict(tw_mf)
            bad_mf["freshness_status"] = "STALE"
            (site_data / "manifest.json").write_text(
                json.dumps({"schema_version": "3.1", "generated_at_utc": "2026-12-30 05:50 UTC", "markets": {"tw": bad_mf}}),
                encoding="utf-8",
            )
            rep_mf_fail = run_verification(
                market="tw", site_data_dir=site_data, db_path=db_path, run_git_chain=False, now_utc=now_tw
            )
            self.assertEqual(rep_mf_fail["overall_status"], "FAIL")

    def test_v232_p0_4_tw_board_completeness_and_recorded_real_data_replay(self) -> None:
        """P0-4: Board completeness keeps full official denominator & offline replay matches real probes."""
        # 1. Board completeness: 850 valid quotes out of 860 official TWSE companies (5 suspended + 5 absent)
        twse_co = [{"公司代號": f"{1100 + i}", "產業別": "24", "上市日期": "20200101"} for i in range(860)]
        tpex_co = [{"SecuritiesCompanyCode": f"{3000 + i}", "SecuritiesIndustryCode": "24", "DateOfListing": "20200101"} for i in range(560)]
        twse_quotes = [
            {"Date": "1151230", "Code": f"{1100 + i}", "Name": f"S{i}", "ClosingPrice": "50.0" if i < 850 else "--", "Change": "0.5", "TradeVolume": "10000", "TradeValue": "500000"}
            for i in range(855)
        ]
        tpex_quotes = [
            {"Date": "1151230", "SecuritiesCompanyCode": f"{3000 + i}", "CompanyName": f"O{i}", "Close": "40.0" if i < 550 else "0", "Change": "0.2", "TradingShares": "8000", "TransactionAmount": "320000"}
            for i in range(555)
        ]

        def fake_get(url: str, *args, **kwargs) -> bytes:
            if "t187ap03_L" in url:
                return json.dumps(twse_co).encode("utf-8")
            if "mopsfin_t187ap03_O" in url:
                return json.dumps(tpex_co).encode("utf-8")
            if "STOCK_DAY_ALL" in url:
                return json.dumps(twse_quotes).encode("utf-8")
            if "tpex_mainboard_daily_close_quotes" in url:
                return json.dumps(tpex_quotes).encode("utf-8")
            if "fund/T86" in url:
                return json.dumps({"stat": "OK", "date": "20261230", "data": []}).encode("utf-8")
            return b"[]"

        fixed_exp = datetime(2026, 12, 30, 5, 30, tzinfo=timezone.utc)
        with patch("etl.fetchers.http_get_bytes", side_effect=fake_get), patch(
            "etl.market_calendar.expected_latest_closed_bar_utc", return_value=fixed_exp
        ):
            res = fetch_tw_official_universe()

        bc = res["board_completeness"]
        # Official universe denominator MUST NOT shrink to valid count (850+550=1400); stays 860+560=1420!
        self.assertEqual(bc["twse"]["official_universe_count"], 860)
        self.assertEqual(bc["twse"]["valid_parsed_rows"], 850)
        self.assertEqual(bc["twse"]["classification"]["no_quote_or_suspended_in_feed_count"], 5)
        self.assertEqual(bc["twse"]["classification"]["absent_from_quote_feed_count"], 5)
        self.assertEqual(bc["tpex"]["official_universe_count"], 560)
        self.assertEqual(bc["tpex"]["valid_parsed_rows"], 550)
        self.assertEqual(res["official_eligible_count"], 1420)
        self.assertEqual(len(bc["source_evidence"]["twse_openapi_stock_day_all"]["sha256"]), 64)

        # 2. Recorded real official probe replay (read-only ../input/dot_readonly_probes/)
        probe_dir = REPO_ROOT.parent / "input" / "dot_readonly_probes"
        if probe_dir.exists():
            rep = replay_tw_official_probes(probe_dir, expected_tw_date="2026-12-30")
            self.assertEqual(rep["evidence_mode"], "RECORDED_REAL_DATA_REPLAY")
            self.assertFalse(rep["is_full_live_pipeline_acceptance"])
            self.assertEqual(rep["dual_board_summary"]["twse_raw_rows"], 1406)
            self.assertEqual(rep["dual_board_summary"]["twse_valid_parsed_rows"], 1075)
            self.assertEqual(rep["dual_board_summary"]["tpex_raw_rows"], 1028)
            self.assertEqual(rep["dual_board_summary"]["tpex_valid_parsed_rows"], 864)
            self.assertEqual(rep["dual_board_summary"]["combined_valid_parsed_rows"], 1939)
            self.assertTrue(rep["dual_board_summary"]["dual_board_exact_expected_date"])
            self.assertEqual(rep["sources"]["twse_openapi_stock_day_all"]["status"], "STALE_REJECTED")
            self.assertEqual(rep["sources"]["tpex_daily_close_quotes_primary"]["status"], "INCOMPLETE_JSON_REJECTED")
            self.assertEqual(rep["sources"]["yahoo_2330_tw"]["status"], "RATE_LIMITED_OR_INVALID_REJECTED")
            self.assertEqual(rep["live_acceptance_verdict"], "NO_GO_INCOMPLETE_LIVE_SOURCES")

    def test_v232_p0_5_health_only_publish_and_workflow_hardening(self) -> None:
        """P0-5: Restricted health-only publish proves content hash immutability; workflows use run_attempt, shared equities key & pre-publish gate."""
        with tempfile.TemporaryDirectory() as tmp:
            base, local, remote = [Path(tmp) / n for n in ("base", "local", "remote")]
            for d in (base, local, remote):
                (d / "charts" / "crypto").mkdir(parents=True)
                (d / "manifest.json").write_text(json.dumps({"markets": {"crypto": {"freshness_status": "FRESH"}}}), encoding="utf-8")
                (d / "latest_crypto.json").write_text('{"stocks":[{"code":"BTCUSDT"}]}', encoding="utf-8")
                (d / "charts" / "crypto" / "s0.json").write_text('{"BTCUSDT":{"d1":[["2026-12-30",1,2,1,2,10]]}}', encoding="utf-8")

            # 1. Valid health-only update (only manifest status -> SOURCE_ERROR; all quote/chart files untouched) -> PASS
            (local / "manifest.json").write_text(json.dumps({"markets": {"crypto": {"freshness_status": "SOURCE_ERROR"}}}), encoding="utf-8")
            proof = merge_snapshot(base, local, remote, {"crypto"}, health_only=True)
            self.assertEqual(proof["mode"], "health_only")
            self.assertEqual(proof["verified_unchanged_files_count"], 2)
            self.assertEqual(json.loads((remote / "manifest.json").read_text())["markets"]["crypto"]["freshness_status"], "SOURCE_ERROR")

            # 2. Mutating any quote/chart file in health-only mode -> MUST FAIL!
            (local / "latest_crypto.json").write_text('{"stocks":[{"code":"TAMPERED"}]}', encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "HEALTH_ONLY_CONTENT_HASH_CHANGED"):
                merge_snapshot(base, local, remote, {"crypto"}, health_only=True)

            # 3. Attempting health-only with FRESH status -> MUST FAIL!
            (local / "latest_crypto.json").write_text('{"stocks":[{"code":"BTCUSDT"}]}', encoding="utf-8")
            (local / "manifest.json").write_text(json.dumps({"markets": {"crypto": {"freshness_status": "FRESH"}}}), encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "HEALTH_ONLY_INVALID_STATUS"):
                merge_snapshot(base, local, remote, {"crypto"}, health_only=True)

        # 4. Audit all 4 production workflows + isolated no-publish TW acceptance workflow
        for wf_name in ("update-tw.yml", "update-us.yml", "backfill.yml", "update-crypto.yml"):
            txt = (REPO_ROOT / ".github" / "workflows" / wf_name).read_text(encoding="utf-8")
            self.assertIn("github.run_attempt", txt, f"{wf_name} cache key must include github.run_attempt")
            self.assertIn("etl.verify_update_chain", txt, f"{wf_name} must run unified verify_update_chain before publish")
            self.assertLess(
                txt.index("etl.verify_update_chain"),
                txt.index("publish_data_live.sh publish"),
                f"{wf_name} must verify BEFORE publish",
            )
        for eq_wf in ("update-tw.yml", "update-us.yml", "backfill.yml"):
            txt = (REPO_ROOT / ".github" / "workflows" / eq_wf).read_text(encoding="utf-8")
            self.assertIn("market-radar-sqlite-v2-equities-${{ github.run_id }}-${{ github.run_attempt }}", txt, eq_wf)
            self.assertNotIn("market-radar-sqlite-v2-tw-", txt, f"{eq_wf} must not use old market-specific prefix")
            self.assertNotIn("market-radar-sqlite-v2-us-", txt, f"{eq_wf} must not use old market-specific prefix")

        cr_wf = (REPO_ROOT / ".github" / "workflows" / "update-crypto.yml").read_text(encoding="utf-8")
        self.assertIn("publish-health", cr_wf)
        self.assertIn("validate_manifest_fail_closed", cr_wf)
        self.assertIn("verify_market_snapshot_consistency", cr_wf)

        iso_wf = (REPO_ROOT / ".github" / "workflows" / "tw-isolated-acceptance.yml").read_text(encoding="utf-8")
        iso_non_comment = "\n".join(line for line in iso_wf.splitlines() if not line.lstrip().startswith("#"))
        self.assertNotIn("schedule:", iso_non_comment)
        self.assertNotIn("cron:", iso_non_comment)
        self.assertIn("contents: read", iso_non_comment)
        self.assertNotIn("publish_data_live.sh publish", iso_non_comment)

    def test_v232_intraday_1h_recomputes_per_symbol_tf_validation_and_rolls_back_on_anomaly(self) -> None:
        """P0-2 (run_pipeline:2122-2209): intraday 1H refresh recomputes full per-symbol timeframe_validation & rolls back on bad gate."""
        now_tw = datetime(2026, 12, 30, 5, 10, tzinfo=timezone.utc)  # 13:10 TST; expected 1H = 13:00 TST (05:00Z), 1D = 2026-12-29
        open_12_tst = int(datetime(2026, 12, 30, 4, 0, tzinfo=timezone.utc).timestamp())  # closes 13:00 TST (exact!)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            site_data = root / "site_data"
            chart_dir = site_data / "charts" / "tw"
            chart_dir.mkdir(parents=True)
            db_path = root / "eq.sqlite3"
            conn = get_conn(db_path, allow_fresh_init=True)
            try:
                stocks = [
                    {"code": "2330", "yahoo_symbol": "2330.TW", "exchange": "TWSE", "sh": shard_for_code("2330"), "price": 1080.0, "t20_avg": 1e9},
                    {"code": "2317", "yahoo_symbol": "2317.TW", "exchange": "TWSE", "sh": shard_for_code("2317"), "price": 195.0, "t20_avg": 5e8},
                ]
                shard_objs: dict[int, dict] = {i: {} for i in range(32)}
                for st in stocks:
                    shard_objs[st["sh"]][st["code"]] = {
                        "d1": _mk_tw_daily_bars("2026-12-29", count=30, close=st["price"])
                    }
                shard_bytes: dict[int, bytes] = {}
                for i in range(32):
                    sp = chart_dir / f"s{i}.json"
                    sp.write_text(json.dumps(shard_objs[i]), encoding="utf-8")
                    shard_bytes[i] = sp.read_bytes()
                (chart_dir / "top.json").write_text(
                    json.dumps({s["code"]: shard_objs[s["sh"]][s["code"]] for s in stocks}), encoding="utf-8"
                )
                top_bytes = (chart_dir / "top.json").read_bytes()
                snap_ev = compute_snapshot_evidence("tw", "2026-12-29", stocks, shard_objs, shard_bytes, top_bytes)
                (site_data / "latest_tw.json").write_text(
                    json.dumps({
                        "market": "tw", "as_of_date": "2026-12-29", "official_eligible_count": 2,
                        "latest_closed_bar_utc": {"1d": "2026-12-29T05:30:00Z", "1h": None},
                        "snapshot_id": snap_ev["snapshot_id"], "snapshot_evidence": snap_ev, "stocks": stocks,
                    }),
                    encoding="utf-8",
                )
                tw_mf = _mk_canonical_manifest_entry(
                    "tw", as_of_utc="2026-12-29T05:30:00Z", generated_utc="2026-12-30T04:05:00Z",
                    official=2, valid=2, hist=2, fresh=2, scanned=0, h1_valid=0, h1_hist=0, h1_fresh=0, h1_close_utc=None,
                )
                tw_mf["timeframe_validation"]["by_timeframe"]["1h"]["latest_closed_bar_utc"] = None
                tw_mf["latest_closed_bar_utc"]["1h"] = None
                tw_mf["snapshot_id"] = snap_ev["snapshot_id"]
                tw_mf["snapshot_evidence"] = snap_ev
                (site_data / "manifest.json").write_text(
                    json.dumps({"schema_version": "3.1", "generated_at_utc": "2026-12-30 04:05 UTC", "markets": {"tw": tw_mf}}),
                    encoding="utf-8",
                )

                # Return 55 valid exchange-aligned closed 1H bars for 2330.TW (ending 13:00 TST = 05:00Z) and empty for 2317.TW
                bars_55 = _mk_tw_1h_bars(datetime(2026, 12, 30, 5, 0, tzinfo=timezone.utc), count=55, close=1080.0)
                fake_merged = {"2330.TW": {"updated_at": "2026-12-30T05:05:00+00:00", "tier": "INTRADAY_1H", "bars": bars_55}}
                with patch("etl.run_pipeline.SITE_DATA_DIR", site_data), \
                     patch("etl.run_pipeline._sync_1h_dynamic", return_value=fake_merged), \
                     patch("etl.run_pipeline.datetime") as mock_dt:
                    mock_dt.now.return_value = now_tw
                    mock_dt.fromtimestamp.side_effect = datetime.fromtimestamp
                    mock_dt.fromisoformat.side_effect = datetime.fromisoformat
                    res = run_equity_intraday_1h_refresh(conn, "tw", max_1h_seconds=10)
                self.assertEqual(res["status"], "SUCCESS", res)
                self.assertEqual(res["timeframe_validation"]["by_timeframe"]["1h"]["fresh_symbols"], 1)
                self.assertEqual(res["timeframe_validation"]["structure_scanned_count"], 1)
                self.assertEqual(res["timeframe_validation"]["structure_scan_rate_pct"], 50.0)
                updated_mf = json.loads((site_data / "manifest.json").read_text(encoding="utf-8"))["markets"]["tw"]
                self.assertEqual(updated_mf["counts"]["structure_scanned_count"], 1)
                self.assertEqual(updated_mf["structure_scan_rate_pct"], 50.0)
            finally:
                conn.close()

    def test_v232_sqlite_recovery_fail_closed_and_monotonic_watermark(self) -> None:
        """Cross-GHA SQLite: refuse silent empty DB creation on total loss/corruption; enforce TW->US->TW monotonic watermarks."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db_path = root / "mr.sqlite3"
            site_data = root / "site_data"
            site_data.mkdir()

            # 1. Corrupt primary + NO healthy backups -> MUST raise SqliteRecoveryError (never silent empty DB!)
            db_path.write_bytes(b"CORRUPT_DB_BYTES" * 20)
            with self.assertRaises(SqliteRecoveryError):
                get_conn(db_path)

            # 2. Primary + backups missing while published manifest already exists -> MUST raise SqliteRecoveryError unless explicit allow_fresh_init!
            for p in root.glob("mr.sqlite3*"):
                p.unlink()
            (site_data / "manifest.json").write_text(
                json.dumps({"markets": {"tw": {"as_of_date": "2026-12-30", "symbols_succeeded": 2}}}),
                encoding="utf-8",
            )
            with self.assertRaises(SqliteRecoveryError):
                get_conn(db_path, site_data_dir=site_data)

            # Explicit allow_fresh_init=True permits intentional bootstrap
            conn = get_conn(db_path, allow_fresh_init=True, site_data_dir=site_data)
            try:
                # 3. Monotonic TW -> US -> TW watermark check (requires real OHLCV data, not spoofed metadata!)
                record_sqlite_generation_watermark(conn, "tw", "2026-12-29")
                conn.commit()
                reg = verify_sqlite_watermark_monotonic(conn, site_data, markets=("tw", "us"))
                self.assertFalse(reg["ok"], "Older TW watermark (12/29) vs published (12/30) must fail monotonicity")

                for sym in ("2330.TW", "2317.TW"):
                    conn.execute(
                        "INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) "
                        "VALUES (?, '2026-12-30', 100, 102, 99, 101, 101, 10000, 1010000)",
                        (sym,),
                    )
                record_sqlite_generation_watermark(conn, "tw", "2026-12-30")
                record_sqlite_generation_watermark(conn, "us", "2026-12-29")
                conn.commit()
                ok_wm = verify_sqlite_watermark_monotonic(conn, site_data, markets=("tw", "us"))
                self.assertTrue(ok_wm["ok"], ok_wm)
            finally:
                conn.close()

            # 4. Backup + SHA-256 checksum manifest generation
            ensure_sqlite_healthy_and_backup(db_path, create_backup=True)
            chk_out = root / "checksums.json"
            chk = write_sqlite_backup_checksum_manifest(db_path, chk_out)
            self.assertTrue(chk["files"]["mr.sqlite3"]["quick_check_ok"])
            self.assertTrue(chk["files"]["mr.sqlite3.bak"]["quick_check_ok"])
            self.assertEqual(len(chk["files"]["mr.sqlite3.bak"]["sha256"]), 64)

    # =========================================================================
    # V2.3.2.1 Independent GPT Re-Audit P0-A..P0-D Single-Variable Regressions
    # =========================================================================

    def test_v2321_p0_a_snapshot_verifier_all_6_gpt_counterexamples_with_positive_control(self) -> None:
        """P0-A: Positive control PASSES, then each of GPT's 6 single-variable counterexamples FAILS for exact root cause."""
        import copy
        from etl.db import upsert_1h_bars

        now_tw = datetime(2026, 12, 30, 6, 0, tzinfo=timezone.utc)  # 14:00 TST (after 13:30 close)
        h1_fresh_end = datetime(2026, 12, 30, 5, 30, tzinfo=timezone.utc)  # 13:30 TST exact close
        h1_stale_end = datetime(2026, 12, 29, 5, 30, tzinfo=timezone.utc)  # 12/29 13:30 TST (stale!)

        def _build_env(
            tmp_dir: Path,
            *,
            stocks_spec: list[dict],
            db_daily_spec: list[tuple[str, str, float]],
            db_1h_spec: dict[str, list[list]],
            shard_d1_override: dict[str, list[list]] | None = None,
            shard_h1_override: dict[str, list[list]] | None = None,
            mf_overrides: dict | None = None,
            include_snapshot_evidence: bool = True,
        ) -> tuple[Path, Path]:
            site_data = tmp_dir / "site" / "data"
            chart_dir = site_data / "charts" / "tw"
            chart_dir.mkdir(parents=True, exist_ok=True)
            db_path = tmp_dir / "equities.sqlite3"
            conn = get_conn(db_path, allow_fresh_init=True)
            for ys, td, px in db_daily_spec:
                conn.execute(
                    "INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, 10000, ?)",
                    (ys, td, px - 5.0, px + 5.0, px - 10.0, px, px, px * 10000),
                )
                code_only = ys.split(".")[0]
                board_only = "TPEX" if ys.endswith(".TWO") else "TWSE"
                conn.execute(
                    "INSERT INTO tw_official_daily (trade_date, code, name, board, sector, close, change, change_pct, volume, trade_value) "
                    "VALUES (?, ?, ?, ?, '電子', ?, 1.0, 0.5, 10000, ?)",
                    (td, code_only, f"Stock{code_only}", board_only, px, px * 10000),
                )
            for ys, bars in db_1h_spec.items():
                dict_bars = [{"t": b[0], "o": b[1], "h": b[2], "l": b[3], "c": b[4], "v": b[5]} for b in bars]
                upsert_1h_bars(conn, ys, dict_bars, tier="P1")
            conn.commit()
            conn.close()

            shard_objs: dict[int, dict] = {i: {} for i in range(32)}
            for st in stocks_spec:
                code = st["code"]
                px = float(st["price"])
                d1 = (shard_d1_override or {}).get(code) or _mk_tw_daily_bars("2026-12-30", count=30, close=px)
                h1 = (shard_h1_override or {}).get(code)
                if h1 is None:
                    h1 = _mk_tw_1h_bars(h1_fresh_end, count=55, close=px)
                entry = {"d1": d1}
                if h1:
                    entry["h1"] = h1
                shard_objs[st["sh"]][code] = entry

            shard_bytes: dict[int, bytes] = {}
            for i in range(32):
                sp = chart_dir / f"s{i}.json"
                sp.write_text(json.dumps(shard_objs[i]), encoding="utf-8")
                shard_bytes[i] = sp.read_bytes()
            top_obj = {st["code"]: shard_objs[st["sh"]][st["code"]] for st in stocks_spec}
            (chart_dir / "top.json").write_text(json.dumps(top_obj), encoding="utf-8")
            top_bytes = (chart_dir / "top.json").read_bytes()

            snap_ev = compute_snapshot_evidence("tw", "2026-12-30", stocks_spec, shard_objs, shard_bytes, top_bytes)
            n_syms = len(stocks_spec)
            micro_bc = {
                "expected_tw_date": "2026-12-30",
                "official_universe_trusted": True,
                "twse_official_master_trusted": True,
                "tpex_official_master_trusted": True,
                "completeness_gate_passed": True,
                "completeness_gate_reasons": [],
                "twse": {
                    "board": "TWSE",
                    "official_master_trusted": True,
                    "official_master_source": "live_official",
                    "universe_status": "COMPLETE_VERIFIED",
                    "official_company_common_count": n_syms,
                    "official_universe_count": n_syms,
                    "valid_parsed_rows": n_syms,
                    "board_coverage_pct": 100.0,
                    "dates_seen": ["2026-12-30"],
                    "classification": {
                        "no_quote_or_suspended_in_feed_count": 0,
                        "absent_from_quote_feed_count": 0,
                        "newly_listed_without_quote_count": 0,
                        "missing_or_delisted_from_feed_count": 0,
                        "in_quote_but_not_company_list_count": 0,
                    },
                    "missing_codes": {
                        "no_quote_or_suspended_in_feed": [],
                        "newly_listed_without_quote": [],
                        "missing_or_delisted_from_feed": [],
                        "in_quote_but_not_company_list": [],
                    },
                },
                "tpex": {"board": "TPEX", "official_master_trusted": True, "official_universe_count": 0, "valid_parsed_rows": 0},
                "total_official_universe_count": n_syms,
                "total_valid_parsed_rows": n_syms,
                "total_board_coverage_pct": 100.0,
            }
            latest_tw: dict = {"market": "tw", "as_of_date": "2026-12-30", "board_completeness": micro_bc, "stocks": stocks_spec}
            if include_snapshot_evidence:
                latest_tw["snapshot_id"] = snap_ev["snapshot_id"]
                latest_tw["snapshot_evidence"] = snap_ev
            (site_data / "latest_tw.json").write_text(json.dumps(latest_tw), encoding="utf-8")

            tw_mf = _mk_canonical_manifest_entry(
                "tw",
                as_of_utc="2026-12-30T05:30:00Z",
                generated_utc="2026-12-30T05:50:00Z",
                official=n_syms,
                valid=n_syms,
                hist=n_syms,
                fresh=n_syms,
                scanned=n_syms,
                h1_close_utc="2026-12-30T05:30:00Z",
                h1_valid=n_syms,
                h1_hist=n_syms,
                h1_fresh=n_syms,
            )
            tw_mf["integrity"] = {"status": "PASS", "board_completeness": micro_bc}
            if mf_overrides:
                tw_mf.update(mf_overrides)
            if include_snapshot_evidence:
                tw_mf["snapshot_id"] = snap_ev["snapshot_id"]
                tw_mf["snapshot_evidence"] = snap_ev
            (site_data / "manifest.json").write_text(
                json.dumps({"schema_version": "3.1", "generated_at_utc": "2026-12-30 05:50 UTC", "markets": {"tw": tw_mf}}),
                encoding="utf-8",
            )
            return site_data, db_path

        base_stocks = [
            {"code": "2330", "yahoo_symbol": "2330.TW", "exchange": "TWSE", "sh": shard_for_code("2330"), "price": 1080.0},
            {"code": "2317", "yahoo_symbol": "2317.TW", "exchange": "TWSE", "sh": shard_for_code("2317"), "price": 195.0},
        ]
        base_daily = [("2330.TW", "2026-12-30", 1080.0), ("2317.TW", "2026-12-30", 195.0)]
        base_1h = {
            "2330.TW": _mk_tw_1h_bars(h1_fresh_end, count=55, close=1080.0),
            "2317.TW": _mk_tw_1h_bars(h1_fresh_end, count=55, close=195.0),
        }

        # Positive Control: MUST PASS with require_sqlite=True (and absent crypto DB!)
        with tempfile.TemporaryDirectory() as tmp:
            sd, dbp = _build_env(Path(tmp), stocks_spec=copy.deepcopy(base_stocks), db_daily_spec=base_daily, db_1h_spec=base_1h)
            ctrl = run_verification(
                market="tw", site_data_dir=sd, db_path=dbp, crypto_db_path=Path(tmp) / "no_crypto.sqlite3",
                run_git_chain=False, require_sqlite=True, now_utc=now_tw,
            )
            self.assertEqual(ctrl["overall_status"], "PASS", ctrl)
            self.assertEqual(ctrl["file_parity"]["tw"]["sqlite_content_parity"]["symbols_checked"], 2)
            self.assertEqual(ctrl["file_parity"]["tw"]["sqlite_content_parity"]["h1_symbols_checked"], 2)

        # Counterexample A1: 1H bars stuck on 12/29 while manifest claims all 1H fresh (recomputed snapshot_evidence!)
        with tempfile.TemporaryDirectory() as tmp:
            stale_1h = {
                "2330.TW": _mk_tw_1h_bars(h1_stale_end, count=55, close=1080.0),
                "2317.TW": _mk_tw_1h_bars(h1_stale_end, count=55, close=195.0),
            }
            sd, dbp = _build_env(
                Path(tmp), stocks_spec=copy.deepcopy(base_stocks), db_daily_spec=base_daily, db_1h_spec=stale_1h,
                shard_h1_override={"2330": stale_1h["2330.TW"], "2317": stale_1h["2317.TW"]},
            )
            rep = run_verification(market="tw", site_data_dir=sd, db_path=dbp, run_git_chain=False, require_sqlite=True, now_utc=now_tw)
            self.assertEqual(rep["overall_status"], "FAIL", rep)
            issues = rep["file_parity"]["tw"]["issues"]
            self.assertTrue(any("shard_1h_fresh_symbols_mismatch" in x for x in issues), issues)
            self.assertTrue(any("shard_1h_latest_bar_mismatch" in x for x in issues), issues)

        # Counterexample A2: Symbol missing yahoo_symbol AND wrong price
        with tempfile.TemporaryDirectory() as tmp:
            bad_stocks = copy.deepcopy(base_stocks)
            bad_stocks[1].pop("yahoo_symbol")
            bad_stocks[1]["price"] = 9999.0
            sd, dbp = _build_env(Path(tmp), stocks_spec=bad_stocks, db_daily_spec=base_daily, db_1h_spec=base_1h)
            rep = run_verification(market="tw", site_data_dir=sd, db_path=dbp, run_git_chain=False, require_sqlite=True, now_utc=now_tw)
            self.assertEqual(rep["overall_status"], "FAIL", rep)
            issues = rep["file_parity"]["tw"]["issues"]
            self.assertTrue(any("missing_yahoo_symbol_in_latest" in x for x in issues), issues)
            self.assertTrue(any("sqlite_parity_missing_yahoo_symbol:2317" in x for x in issues), issues)
            self.assertTrue(any("sqlite_symbols_checked_mismatch:checked=1!=expected=2" in x for x in issues), issues)

        # Counterexample A3: Two stocks share identical yahoo_symbol
        with tempfile.TemporaryDirectory() as tmp:
            dup_stocks = copy.deepcopy(base_stocks)
            dup_stocks[1]["yahoo_symbol"] = "2330.TW"
            sd, dbp = _build_env(Path(tmp), stocks_spec=dup_stocks, db_daily_spec=base_daily, db_1h_spec=base_1h)
            rep = run_verification(market="tw", site_data_dir=sd, db_path=dbp, run_git_chain=False, require_sqlite=True, now_utc=now_tw)
            self.assertEqual(rep["overall_status"], "FAIL", rep)
            issues = rep["file_parity"]["tw"]["issues"]
            self.assertTrue(any("duplicate_yahoo_symbol_in_latest" in x for x in issues), issues)
            self.assertTrue(any("sqlite_parity_duplicate_yahoo_symbol:2330.TW" in x for x in issues), issues)
            self.assertTrue(any("sqlite_symbols_checked_mismatch:checked=1!=expected=2" in x for x in issues), issues)

        # Counterexample A4: SQLite has 2 stocks, snapshot declares only 1 stock as complete universe
        with tempfile.TemporaryDirectory() as tmp:
            one_stock = [copy.deepcopy(base_stocks[0])]
            sd, dbp = _build_env(Path(tmp), stocks_spec=one_stock, db_daily_spec=base_daily, db_1h_spec=base_1h)
            rep = run_verification(market="tw", site_data_dir=sd, db_path=dbp, run_git_chain=False, require_sqlite=True, now_utc=now_tw)
            self.assertEqual(rep["overall_status"], "FAIL", rep)
            issues = rep["file_parity"]["tw"]["issues"]
            self.assertTrue(any("sqlite_universe_exceeds_manifest_official:sqlite=2>manifest_official=1" in x for x in issues), issues)
            self.assertTrue(any("sqlite_as_of_symbols_omitted_from_snapshot:1(2317.TW)" in x for x in issues), issues)

        # Counterexample A5: Historical OHLCV bar (not last bar!) has negative price and negative volume
        with tempfile.TemporaryDirectory() as tmp:
            bad_d1 = _mk_tw_daily_bars("2026-12-30", count=30, close=1080.0)
            bad_d1[5] = [bad_d1[5][0], -10.0, 1085.0, -15.0, 1080.0, -500.0]
            sd, dbp = _build_env(
                Path(tmp), stocks_spec=copy.deepcopy(base_stocks), db_daily_spec=base_daily, db_1h_spec=base_1h,
                shard_d1_override={"2330": bad_d1},
            )
            rep = run_verification(market="tw", site_data_dir=sd, db_path=dbp, run_git_chain=False, require_sqlite=True, now_utc=now_tw)
            self.assertEqual(rep["overall_status"], "FAIL", rep)
            issues = rep["file_parity"]["tw"]["issues"]
            self.assertTrue(any("non_positive_ohlc_or_neg_vol" in x for x in issues), issues)

        # Counterexample A6: Manifest AND Latest both omit snapshot_evidence / snapshot_id
        with tempfile.TemporaryDirectory() as tmp:
            sd, dbp = _build_env(
                Path(tmp), stocks_spec=copy.deepcopy(base_stocks), db_daily_spec=base_daily, db_1h_spec=base_1h,
                include_snapshot_evidence=False,
            )
            rep = run_verification(market="tw", site_data_dir=sd, db_path=dbp, run_git_chain=False, require_sqlite=True, now_utc=now_tw)
            self.assertEqual(rep["overall_status"], "FAIL", rep)
            issues = rep["file_parity"]["tw"]["issues"]
            self.assertTrue(any("missing_snapshot_evidence_in_manifest" in x for x in issues), issues)
            self.assertTrue(any("missing_snapshot_evidence_in_latest" in x for x in issues), issues)

        # Counterexample A7: 1H shard OHLCV diverges from SQLite ohlcv_1h_cache
        with tempfile.TemporaryDirectory() as tmp:
            diverged_h1 = _mk_tw_1h_bars(h1_fresh_end, count=55, close=1250.0)
            sd, dbp = _build_env(
                Path(tmp), stocks_spec=copy.deepcopy(base_stocks), db_daily_spec=base_daily, db_1h_spec=base_1h,
                shard_h1_override={"2330": diverged_h1},
            )
            rep = run_verification(market="tw", site_data_dir=sd, db_path=dbp, run_git_chain=False, require_sqlite=True, now_utc=now_tw)
            self.assertEqual(rep["overall_status"], "FAIL", rep)
            issues = rep["file_parity"]["tw"]["issues"]
            self.assertTrue(any("sqlite_shard_1h_ohlcv_mismatch:2330" in x for x in issues), issues)

    def test_v2321_p0_b_manifest_nested_contradictions_all_4_gpt_counterexamples_with_positive_control(self) -> None:
        """P0-B: Positive control PASSES, then each of GPT's 4 single-variable manifest counterexamples FAILS across all consumers."""
        import copy
        from etl.gemini_prescreen import _check_market_freshness_gate
        from etl.structure_scanner import _read_market_manifest_fail_closed

        now_tw = datetime(2026, 12, 30, 6, 0, tzinfo=timezone.utc)
        base_tw = _mk_canonical_manifest_entry(
            "tw",
            as_of_utc="2026-12-30T05:30:00Z",
            generated_utc="2026-12-30T05:50:00Z",
            freshness_status="FRESH",
            official=100,
            valid=100,
            hist=100,
            fresh=100,
            scanned=100,
            h1_close_utc="2026-12-30T05:30:00Z",
            h1_valid=100,
            h1_hist=100,
            h1_fresh=100,
        )
        base_root = {
            "schema_version": "3.1",
            "generated_at_utc": "2026-12-30 05:50 UTC",
            "data_generated_at_utc": "2026-12-30T05:50:00Z",
            "markets": {"tw": base_tw},
        }

        with tempfile.TemporaryDirectory() as tmp:
            site_dir = Path(tmp)
            mf_path = site_dir / "manifest.json"

            # Positive Control: MUST PASS identically in calendar, scanner, and prescreen
            mf_path.write_text(json.dumps(base_root), encoding="utf-8")
            c_ok = validate_manifest_fail_closed(mf_path, "tw", now_utc=now_tw)
            s_ok = _read_market_manifest_fail_closed(site_dir, "tw", now_utc=now_tw)
            p_ok = _check_market_freshness_gate("tw", site_dir, now_utc=now_tw)
            self.assertTrue(c_ok["manifest_valid"], c_ok)
            self.assertEqual(c_ok["freshness_status"], "FRESH")
            self.assertTrue(s_ok["manifest_valid"], s_ok)
            self.assertTrue(p_ok["allowed"], p_ok)

            # B1: Nested expected_closed_bar_utc mutated to previous trading day (2026-12-29T05:30:00Z)
            b1 = copy.deepcopy(base_root)
            b1["markets"]["tw"]["timeframe_validation"]["by_timeframe"]["1d"]["expected_closed_bar_utc"] = "2026-12-29T05:30:00Z"
            mf_path.write_text(json.dumps(b1), encoding="utf-8")
            r_b1 = validate_manifest_fail_closed(mf_path, "tw", now_utc=now_tw)
            self.assertFalse(r_b1["manifest_valid"], r_b1)
            self.assertEqual(r_b1["freshness_status"], "SOURCE_ERROR")
            self.assertIn("manifest_tf_expected_close_mismatch", r_b1["reason"])
            self.assertFalse(_read_market_manifest_fail_closed(site_dir, "tw", now_utc=now_tw)["manifest_valid"])
            self.assertFalse(_check_market_freshness_gate("tw", site_dir, now_utc=now_tw)["allowed"])

            # B2: Top-level fresh_coverage_pct=100%, nested timeframe_validation.fresh_coverage_pct=1.0%
            b2 = copy.deepcopy(base_root)
            b2["markets"]["tw"]["timeframe_validation"]["fresh_coverage_pct"] = 1.0
            mf_path.write_text(json.dumps(b2), encoding="utf-8")
            r_b2 = validate_manifest_fail_closed(mf_path, "tw", now_utc=now_tw)
            self.assertFalse(r_b2["manifest_valid"], r_b2)
            self.assertEqual(r_b2["freshness_status"], "SOURCE_ERROR")
            self.assertIn("manifest_contradictory_nested_ratio", r_b2["reason"])
            self.assertFalse(_read_market_manifest_fail_closed(site_dir, "tw", now_utc=now_tw)["manifest_valid"])
            self.assertFalse(_check_market_freshness_gate("tw", site_dir, now_utc=now_tw)["allowed"])

            # B3: 1H reported tf_freshness_status explicitly set to SOURCE_ERROR -> MUST NOT be FRESH!
            b3 = copy.deepcopy(base_root)
            b3["markets"]["tw"]["timeframe_validation"]["by_timeframe"]["1h"]["tf_freshness_status"] = "SOURCE_ERROR"
            mf_path.write_text(json.dumps(b3), encoding="utf-8")
            r_b3 = validate_manifest_fail_closed(mf_path, "tw", now_utc=now_tw)
            self.assertFalse(r_b3["manifest_valid"], r_b3)
            self.assertEqual(r_b3["freshness_status"], "SOURCE_ERROR")
            self.assertEqual(r_b3["per_timeframe"]["1h"]["freshness_status"], "SOURCE_ERROR")
            self.assertTrue(r_b3["per_timeframe"]["1h"]["status_contradiction"])
            self.assertFalse(_read_market_manifest_fail_closed(site_dir, "tw", now_utc=now_tw)["manifest_valid"])
            self.assertFalse(_check_market_freshness_gate("tw", site_dir, now_utc=now_tw)["allowed"])

            # B3-independence: TW 1D FRESH + 1H STALE (non-error lag) keeps daily valid while marking 1H STALE (not healthy!)
            b3_ind = copy.deepcopy(base_root)
            b3_ind["markets"]["tw"] = _mk_canonical_manifest_entry(
                "tw", as_of_utc="2026-12-30T05:30:00Z", generated_utc="2026-12-30T05:50:00Z",
                h1_close_utc="2026-12-29T05:30:00Z", official=100, valid=100, hist=100, fresh=100,
                scanned=0, h1_valid=100, h1_hist=100, h1_fresh=0,
            )
            mf_path.write_text(json.dumps(b3_ind), encoding="utf-8")
            r_ind = validate_manifest_fail_closed(mf_path, "tw", now_utc=now_tw)
            self.assertTrue(r_ind["manifest_valid"], r_ind)
            self.assertEqual(r_ind["per_timeframe"]["1d"]["freshness_status"], "FRESH")
            self.assertEqual(r_ind["per_timeframe"]["1h"]["freshness_status"], "STALE")

            # B4: Root generation timestamps completely missing -> MUST FAIL!
            b4 = copy.deepcopy(base_root)
            b4.pop("generated_at_utc", None)
            b4.pop("data_generated_at_utc", None)
            mf_path.write_text(json.dumps(b4), encoding="utf-8")
            r_b4 = validate_manifest_fail_closed(mf_path, "tw", now_utc=now_tw)
            self.assertFalse(r_b4["manifest_valid"], r_b4)
            self.assertEqual(r_b4["freshness_status"], "SOURCE_ERROR")
            self.assertEqual(r_b4["reason"], "manifest_root_missing_generated_at_utc")
            self.assertFalse(_read_market_manifest_fail_closed(site_dir, "tw", now_utc=now_tw)["manifest_valid"])
            self.assertFalse(_check_market_freshness_gate("tw", site_dir, now_utc=now_tw)["allowed"])

            # B5: Crypto 30M reported SOURCE_ERROR cannot be hidden by healthy 4H/1D
            now_cr = datetime(2026, 12, 30, 4, 15, tzinfo=timezone.utc)
            cr_root = {
                "schema_version": "3.1",
                "generated_at_utc": "2026-12-30 04:10 UTC",
                "markets": {
                    "crypto": _mk_canonical_manifest_entry(
                        "crypto", as_of_utc="2026-12-30T04:00:00Z", generated_utc="2026-12-30T04:10:00Z",
                        d1_crypto_utc="2026-12-30T00:00:00Z", m30_crypto_utc="2026-12-30T04:00:00Z",
                        official=100, valid=100, hist=100, fresh=100, scanned=100,
                    )
                },
            }
            mf_path.write_text(json.dumps(cr_root), encoding="utf-8")
            self.assertTrue(validate_manifest_fail_closed(mf_path, "crypto", now_utc=now_cr)["manifest_valid"])
            cr_root["markets"]["crypto"]["timeframe_validation"]["by_timeframe"]["30m"]["tf_freshness_status"] = "SOURCE_ERROR"
            mf_path.write_text(json.dumps(cr_root), encoding="utf-8")
            r_cr = validate_manifest_fail_closed(mf_path, "crypto", now_utc=now_cr)
            self.assertFalse(r_cr["manifest_valid"], r_cr)
            self.assertEqual(r_cr["freshness_status"], "SOURCE_ERROR")

    def test_v2321_p0_c_tw_official_universe_completeness_gate_and_trusted_cache(self) -> None:
        """P0-C: Failed company master cannot fall back to quote-only universe; traceable SQLite cache & run_tw_pipeline gate enforced."""
        from etl.run_pipeline import run_tw_pipeline

        twse_co = [{"公司代號": f"{1100 + i}", "產業別": "24", "上市日期": "20200101"} for i in range(860)]
        tpex_co = [{"SecuritiesCompanyCode": f"{3000 + i}", "SecuritiesIndustryCode": "24", "DateOfListing": "20200101"} for i in range(760)]
        twse_quotes = [
            {"Date": "1151230", "Code": f"{1100 + i}", "Name": f"S{i}", "ClosingPrice": "50.0", "Change": "0.5", "TradeVolume": "10000", "TradeValue": "500000"}
            for i in range(850)
        ]
        tpex_quotes = [
            {"Date": "1151230", "SecuritiesCompanyCode": f"{3000 + i}", "CompanyName": f"O{i}", "Close": "40.0", "Change": "0.2", "TradingShares": "8000", "TransactionAmount": "320000"}
            for i in range(750)
        ]
        fixed_exp = datetime(2026, 12, 30, 5, 30, tzinfo=timezone.utc)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # 1. Negative C1: TWSE company master fails on empty DB (no trusted cache) -> MUST NOT declare market complete!
            empty_conn = get_conn(root / "empty.sqlite3", allow_fresh_init=True)
            try:
                def fake_fail_twse_master(url: str, *args, **kwargs) -> bytes:
                    if "t187ap03_L" in url:
                        raise OSError("HTTP 503 TWSE company master down")
                    if "mopsfin_t187ap03_O" in url:
                        return json.dumps(tpex_co).encode("utf-8")
                    if "STOCK_DAY_ALL" in url:
                        return json.dumps(twse_quotes).encode("utf-8")
                    if "tpex_mainboard_daily_close_quotes" in url:
                        return json.dumps(tpex_quotes).encode("utf-8")
                    if "fund/T86" in url:
                        return json.dumps({"stat": "OK", "date": "20261230", "data": []}).encode("utf-8")
                    return b"[]"

                with patch("etl.fetchers.http_get_bytes", side_effect=fake_fail_twse_master), patch(
                    "etl.market_calendar.expected_latest_closed_bar_utc", return_value=fixed_exp
                ):
                    res_untrusted = fetch_tw_official_universe(conn=empty_conn)

                bc_bad = res_untrusted["board_completeness"]
                self.assertFalse(bc_bad["official_universe_trusted"])
                self.assertFalse(bc_bad["completeness_gate_passed"])
                self.assertIn("twse_official_master_untrusted", bc_bad["completeness_gate_reasons"])
                self.assertIsNone(bc_bad["twse"]["official_universe_count"])
                self.assertEqual(bc_bad["twse"]["universe_status"], "UNTRUSTED_OFFICIAL_UNIVERSE_MISSING")
                self.assertEqual(bc_bad["twse"]["quote_only_universe_count"], 850)
                self.assertTrue(bc_bad["tpex"]["official_master_trusted"])
                self.assertEqual(bc_bad["tpex"]["official_universe_count"], 760)
            finally:
                empty_conn.close()

            # 2. Positive live run persists traceable TWSE/TPEx cache -> subsequent master failure uses verified cache (denominator stays 860!)
            cache_conn = get_conn(root / "cached.sqlite3", allow_fresh_init=True)
            try:
                def fake_all_ok(url: str, *args, **kwargs) -> bytes:
                    if "t187ap03_L" in url:
                        return json.dumps(twse_co).encode("utf-8")
                    if "mopsfin_t187ap03_O" in url:
                        return json.dumps(tpex_co).encode("utf-8")
                    if "STOCK_DAY_ALL" in url:
                        return json.dumps(twse_quotes).encode("utf-8")
                    if "tpex_mainboard_daily_close_quotes" in url:
                        return json.dumps(tpex_quotes).encode("utf-8")
                    if "fund/T86" in url:
                        return json.dumps({"stat": "OK", "date": "20261230", "data": []}).encode("utf-8")
                    return b"[]"

                with patch("etl.fetchers.http_get_bytes", side_effect=fake_all_ok), patch(
                    "etl.market_calendar.expected_latest_closed_bar_utc", return_value=fixed_exp
                ):
                    res_live = fetch_tw_official_universe(conn=cache_conn)
                    cache_conn.commit()
                self.assertTrue(res_live["board_completeness"]["official_universe_trusted"])
                self.assertTrue(res_live["board_completeness"]["completeness_gate_passed"])
                self.assertEqual(res_live["board_completeness"]["total_official_universe_count"], 1620)

                # Now TWSE master fails -> MUST fall back to verified SQLite cache with traceable SHA/date/version!
                with patch("etl.fetchers.http_get_bytes", side_effect=fake_fail_twse_master), patch(
                    "etl.market_calendar.expected_latest_closed_bar_utc", return_value=fixed_exp
                ):
                    res_cached = fetch_tw_official_universe(conn=cache_conn)
                bc_c = res_cached["board_completeness"]
                self.assertTrue(bc_c["official_universe_trusted"])
                self.assertTrue(bc_c["completeness_gate_passed"])
                self.assertEqual(bc_c["twse"]["official_master_source"], "verified_cache")
                self.assertEqual(bc_c["twse"]["official_universe_count"], 860)
                self.assertEqual(len(bc_c["twse"]["official_master_meta"]["payload_sha256"]), 64)
                self.assertEqual(bc_c["twse"]["official_master_meta"]["as_of_date"], "2026-12-30")

                # Expire cached master to >14 days old -> MUST reject expired cache!
                cache_conn.execute("UPDATE tw_official_universe_cache SET as_of_date = '2026-11-01' WHERE board = 'TWSE'")
                cache_conn.commit()
                with patch("etl.fetchers.http_get_bytes", side_effect=fake_fail_twse_master), patch(
                    "etl.market_calendar.expected_latest_closed_bar_utc", return_value=fixed_exp
                ):
                    res_exp = fetch_tw_official_universe(conn=cache_conn)
                self.assertFalse(res_exp["board_completeness"]["official_universe_trusted"])
                self.assertFalse(res_exp["board_completeness"]["completeness_gate_passed"])
            finally:
                cache_conn.close()

            # 3. run_tw_pipeline gate: positive control PASSES, single-variable untrusted board_completeness BLOCKS overwrite!
            site_data = root / "site_data"
            site_data.mkdir()
            sentinel = '{"preserved":"sentinel_tw_p0c"}'
            (site_data / "latest_tw.json").write_text(sentinel, encoding="utf-8")
            p_conn = get_conn(root / "pipe_p0c.sqlite3", allow_fresh_init=True)
            try:
                daily_rows = [
                    {"trade_date": "2026-12-30", "code": f"{1100 + i}", "name": f"T{i}", "board": "TWSE", "sector": "電子", "close": 50.0, "change": 0.5, "change_pct": 1.0, "volume": 100000.0, "trade_value": 5000000.0, "market_cap": 1e9, "listing_date": "2020-01-01"}
                    for i in range(850)
                ] + [
                    {"trade_date": "2026-12-30", "code": f"{3000 + i}", "name": f"O{i}", "board": "TPEX", "sector": "電子", "close": 40.0, "change": 0.4, "change_pct": 1.0, "volume": 80000.0, "trade_value": 3200000.0, "market_cap": 5e8, "listing_date": "2020-01-01"}
                    for i in range(750)
                ]
                d1_30 = _mk_tw_daily_bars("2026-12-30", count=30, close=50.0)
                fake_stocks = [
                    {"code": r["code"], "yahoo_symbol": f"{r['code']}.{'TW' if r['board']=='TWSE' else 'TWO'}", "exchange": r["board"], "liquid": True, "rs": 85, "bars_1d": d1_30}
                    for r in daily_rows
                ]
                fake_tax = {"watchlist_priority": {"tw": []}, "concepts_master": [], "concept_members_tw": {}, "subindustry_map_tw": {}, "cross_market_pairs": []}

                def _run_with_bc(bc_obj: dict) -> dict:
                    fake_official = {
                        "sector_map": {}, "shares_map": {}, "listing_map": {},
                        "daily_rows": daily_rows, "official_eligible_count": 1620, "official_raw_count": 1620,
                        "board_completeness": bc_obj, "twse_count": 850, "tpex_count": 750,
                        "twse_source": "openapi_stock_day_all", "tpex_source": "daily_close_quotes",
                        "expected_tw_date": "2026-12-30", "inst_rows": [], "tpex_idx_bars": [],
                        "twse_date": "2026-12-30", "tpex_date": "2026-12-30", "t86_date": "2026-12-30", "errors": [],
                    }
                    fake_analytics = {
                        "as_of_date": "2026-12-30", "stocks": list(fake_stocks),
                        "concepts_data": {"concepts": []}, "replay_dates": ["2026-12-30"], "replay_snapshots": {"2026-12-30": {}},
                    }
                    fake_integrity = {
                        "status": "PASS",
                        "coverage_3d": {"h1_coverage": {"count": 0, "pct": 0.0, "rs80_pct": 0.0}},
                        "data_health": {"concepts_total": 0, "l2_real_coverage_pct": 0.0, "l3_concept_coverage_pct": 0.0},
                    }
                    with patch("etl.run_pipeline.SITE_DATA_DIR", site_data), \
                         patch("etl.run_pipeline.fetch_tw_official_universe", return_value=fake_official), \
                         patch("etl.run_pipeline._sync_yahoo_symbols_incremental", return_value=({}, [])), \
                         patch("etl.run_pipeline.build_market_analytics", return_value=fake_analytics), \
                         patch("etl.run_pipeline.run_integrity_checks", return_value=fake_integrity), \
                         patch("etl.run_pipeline.resolve_market_concepts", return_value=([], [], [])), \
                         patch("etl.run_pipeline.sync_taxonomy_to_db"), \
                         patch("etl.run_pipeline.get_external_source_freshness", return_value={"tpex_industry_chain": {}, "unified_taxonomy_updated_at": ""}), \
                         patch("etl.run_pipeline._export_market_sharded_staged", return_value=(True, "OK")), \
                         patch("etl.run_pipeline.ensure_sqlite_healthy_and_backup"), \
                         patch("etl.run_pipeline.expected_latest_closed_bar_utc", return_value=fixed_exp), \
                         patch("etl.market_calendar.expected_latest_closed_bar_utc", return_value=fixed_exp):
                        return run_tw_pipeline(p_conn, fake_tax, max_1h_seconds=0)

                trusted_bc = {
                    "expected_tw_date": "2026-12-30",
                    "official_universe_trusted": True,
                    "completeness_gate_passed": True,
                    "completeness_gate_reasons": [],
                    "total_official_universe_count": 1620,
                    "twse": {"official_master_trusted": True, "official_master_source": "live_official", "official_universe_count": 860, "board_coverage_pct": 98.84},
                    "tpex": {"official_master_trusted": True, "official_master_source": "live_official", "official_universe_count": 760, "board_coverage_pct": 98.68},
                }
                # Positive control: trusted board_completeness passes TW publish gate!
                out_ok = _run_with_bc(trusted_bc)
                self.assertEqual(out_ok["integrity"]["status"], "PASS", out_ok["integrity"])
                self.assertTrue(out_ok["universe_breakdown"]["board_completeness_ok"])

                # Single-variable flip: untrusted TWSE company master -> MUST block overwrite and preserve sentinel!
                untrusted_bc = {
                    **trusted_bc,
                    "official_universe_trusted": False,
                    "completeness_gate_passed": False,
                    "completeness_gate_reasons": ["twse_official_master_untrusted"],
                    "total_official_universe_count": None,
                    "twse": {"official_master_trusted": False, "official_master_source": "unavailable", "official_universe_count": None, "board_coverage_pct": None},
                }
                out_blocked = _run_with_bc(untrusted_bc)
                self.assertEqual(out_blocked["integrity"]["status"], "FAIL")
                self.assertTrue(out_blocked["integrity"].get("preserved_last_valid_data"))
                self.assertFalse(out_blocked["universe_breakdown"]["board_completeness_ok"])
                self.assertIn("twse_official_master_untrusted", out_blocked["universe_breakdown"]["board_completeness_reasons"])
                self.assertEqual((site_data / "latest_tw.json").read_text(encoding="utf-8"), sentinel)
            finally:
                p_conn.close()

    def test_v2321_p0_d_sqlite_watermark_recovery_strict_and_runner_gate(self) -> None:
        """P0-D: Empty SQLite, corrupt manifest, spoofed watermark, partial rows MUST fail closed; explicit bootstrap isolated; runner uses --publish-gate."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            site_data = root / "site_data"
            site_data.mkdir()

            manifest_obj = {
                "schema_version": "3.1",
                "generated_at_utc": "2026-12-30 06:00 UTC",
                "markets": {
                    "tw": {"as_of_date": "2026-12-30", "symbols_succeeded": 2, "counts": {"latest_bar_fresh_count": 2}},
                    "us": {"as_of_date": "2026-12-29", "symbols_succeeded": 2, "counts": {"latest_bar_fresh_count": 2}},
                },
            }
            (site_data / "manifest.json").write_text(json.dumps(manifest_obj), encoding="utf-8")
            (site_data / "latest_tw.json").write_text(
                json.dumps({"as_of_date": "2026-12-30", "stocks": [{"code": "2330", "yahoo_symbol": "2330.TW"}, {"code": "2317", "yahoo_symbol": "2317.TW"}]}),
                encoding="utf-8",
            )
            (site_data / "latest_us.json").write_text(
                json.dumps({"as_of_date": "2026-12-29", "stocks": [{"code": "AAPL", "yahoo_symbol": "AAPL"}, {"code": "NVDA", "yahoo_symbol": "NVDA"}]}),
                encoding="utf-8",
            )

            # Positive Control: Real OHLCV rows + required symbols + matching watermarks -> PASS
            conn_ok = get_conn(root / "ok.sqlite3", allow_fresh_init=True)
            try:
                for sym, dt in [("2330.TW", "2026-12-30"), ("2317.TW", "2026-12-30"), ("AAPL", "2026-12-29"), ("NVDA", "2026-12-29")]:
                    conn_ok.execute(
                        "INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) "
                        "VALUES (?, ?, 100, 102, 99, 101, 101, 10000, 1010000)",
                        (sym, dt),
                    )
                record_sqlite_generation_watermark(conn_ok, "tw", "2026-12-30")
                record_sqlite_generation_watermark(conn_ok, "us", "2026-12-29")
                conn_ok.commit()
                res_ok = verify_sqlite_watermark_monotonic(conn_ok, site_data, markets=("tw", "us"))
                self.assertTrue(res_ok["ok"], res_ok)
                self.assertFalse(res_ok["bootstrap_mode"])
                self.assertEqual(res_ok["regressions"], [])
            finally:
                conn_ok.close()

            # Counterexample D1 (GPT exact repro): Brand-new empty SQLite + existing manifest -> MUST FAIL!
            conn_empty = get_conn(root / "empty.sqlite3", allow_fresh_init=True)
            try:
                res_empty = verify_sqlite_watermark_monotonic(conn_empty, site_data, markets=("tw", "us"))
                self.assertFalse(res_empty["ok"], res_empty)
                self.assertTrue(any("tw:sqlite_watermark_missing" in x for x in res_empty["regressions"]), res_empty["regressions"])
                self.assertTrue(any("us:sqlite_watermark_missing" in x for x in res_empty["regressions"]), res_empty["regressions"])

                # Explicit isolated bootstrap ONLY passes when explicitly opted in, and flags bootstrap_mode=True
                res_boot = verify_sqlite_watermark_monotonic(conn_empty, site_data, markets=("tw", "us"), allow_fresh_bootstrap=True)
                self.assertTrue(res_boot["ok"], res_boot)
                self.assertTrue(res_boot["bootstrap_mode"])
                self.assertEqual(res_boot["bootstrap_bypassed_markets"], ["tw", "us"])

                # Counterexample D3 (Anti-spoofing): Artificially bump watermark WITHOUT real OHLCV rows -> MUST FAIL!
                record_sqlite_generation_watermark(conn_empty, "tw", "2026-12-30")
                record_sqlite_generation_watermark(conn_empty, "us", "2026-12-29")
                conn_empty.commit()
                res_spoof = verify_sqlite_watermark_monotonic(conn_empty, site_data, markets=("tw", "us"))
                self.assertFalse(res_spoof["ok"], res_spoof)
                self.assertTrue(any("tw:sqlite_missing_ohlcv_data" in x for x in res_spoof["regressions"]), res_spoof["regressions"])
                self.assertTrue(any("us:sqlite_missing_ohlcv_data" in x for x in res_spoof["regressions"]), res_spoof["regressions"])

                # Counterexample D4 (Partial symbol recovery): Only 1 of 2 required symbols restored -> MUST FAIL!
                conn_empty.execute(
                    "INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) "
                    "VALUES ('2330.TW', '2026-12-30', 100, 102, 99, 101, 101, 10000, 1010000)"
                )
                conn_empty.execute(
                    "INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) "
                    "VALUES ('AAPL', '2026-12-29', 100, 102, 99, 101, 101, 10000, 1010000)"
                )
                conn_empty.commit()
                res_partial = verify_sqlite_watermark_monotonic(conn_empty, site_data, markets=("tw", "us"))
                self.assertFalse(res_partial["ok"], res_partial)
                self.assertTrue(any("tw:sqlite_missing_required_symbols:1(2317.TW)" in x for x in res_partial["regressions"]), res_partial["regressions"])
                self.assertTrue(any("us:sqlite_missing_required_symbols:1(NVDA)" in x for x in res_partial["regressions"]), res_partial["regressions"])
            finally:
                conn_empty.close()

            # Counterexample D2 (GPT exact repro): Corrupt manifest.json -> MUST FAIL (even with allow_fresh_bootstrap=True!)
            (site_data / "manifest.json").write_text("{corrupt json!!!", encoding="utf-8")
            conn_ok2 = get_conn(root / "ok.sqlite3")
            try:
                res_cor = verify_sqlite_watermark_monotonic(conn_ok2, site_data, markets=("tw", "us"), allow_fresh_bootstrap=True)
                self.assertFalse(res_cor["ok"], res_cor)
                self.assertTrue(any("manifest_corrupt:" in x for x in res_cor["regressions"]), res_cor["regressions"])
            finally:
                conn_ok2.close()
            with self.assertRaisesRegex(SqliteRecoveryError, "SQLITE_MANIFEST_CORRUPT"):
                get_conn(root / "brand_new.sqlite3", site_data_dir=site_data)

        # Isolated TW acceptance runner & workflow MUST invoke --publish-gate and output evidence while staying NO-PUBLISH
        runner_sh = (REPO_ROOT / "scripts" / "run_tw_isolated_acceptance.sh").read_text(encoding="utf-8")
        self.assertIn("--market tw --publish-gate --output", runner_sh)
        self.assertIn("tw_evidence_manifest.json", runner_sh)
        self.assertNotIn("publish_data_live.sh publish", runner_sh)

        iso_wf = (REPO_ROOT / ".github" / "workflows" / "tw-isolated-acceptance.yml").read_text(encoding="utf-8")
        iso_non_comment = "\n".join(line for line in iso_wf.splitlines() if not line.lstrip().startswith("#"))
        self.assertIn("--market tw --publish-gate --output tw_publish_gate_report.json", iso_non_comment)
        self.assertIn("tw_publish_gate_report.json", iso_non_comment)
        self.assertNotIn("schedule:", iso_non_comment)
        self.assertNotIn("cron:", iso_non_comment)
        self.assertIn("contents: read", iso_non_comment)
        self.assertNotIn("publish_data_live.sh publish", iso_non_comment)

    # =========================================================================
    # V2.3.2.2 Strict TW Official Daily & board_completeness Publish Gate
    # =========================================================================

    def test_v2322_tw_official_daily_publish_gate_positive_control_and_mutations(self) -> None:
        """V2.3.2.2: Strict --market tw --publish-gate catches 6488 raw close mutation, TPEx wipe,
        board/date/symbol/evidence tampering via real CLI (non-zero exit), while legal 1500-symbol
        positive control (with adj_close!=close and classified no-trade/suspended/newly-listed) PASSES."""
        import copy
        import hashlib
        import subprocess
        from etl.db import save_tw_official_universe_cache, upsert_1h_bars

        now_utc = datetime.now(timezone.utc)
        exp_1d_utc = expected_latest_closed_bar_utc("tw", "1d", now_utc=now_utc)
        exp_1h_utc = expected_latest_closed_bar_utc("tw", "1h", now_utc=now_utc)
        as_of_date = exp_1d_utc.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat()
        prev_td = prev_trading_day("tw", date.fromisoformat(as_of_date)).isoformat()
        as_of_1d_iso = to_utc_iso(exp_1d_utc)
        as_of_1h_iso = to_utc_iso(exp_1h_utc)
        gen_dt = max(exp_1d_utc, exp_1h_utc) + timedelta(minutes=10)
        if gen_dt > now_utc:
            gen_dt = now_utc - timedelta(seconds=5)
        gen_iso = to_utc_iso(gen_dt)
        gen_str = gen_dt.strftime("%Y-%m-%d %H:%M UTC")

        # Build 1500 valid symbols (TWSE 800 incl. 2330, TPEx 700 incl. 6488 @ 195.0 raw / 156.0 adj)
        # plus 6 legitimate classified exceptions (3 TWSE: 2 no-trade/suspended + 1 newly listed;
        # 3 TPEx: 2 no-trade/suspended + 1 newly listed) => official universe = 1506 (803 TWSE + 703 TPEx)
        twse_valid_codes = ["2330"] + [f"{1100 + i}" for i in range(799)]
        tpex_valid_codes = ["6488"] + [f"{3000 + i}" for i in range(699)]
        twse_no_trade = ["1991", "1992"]
        twse_newly_listed = ["1993"]
        tpex_no_trade = ["3991", "3992"]
        tpex_newly_listed = ["3993"]
        twse_master_codes = sorted(set(twse_valid_codes) | set(twse_no_trade) | set(twse_newly_listed))
        tpex_master_codes = sorted(set(tpex_valid_codes) | set(tpex_no_trade) | set(tpex_newly_listed))

        base_d1_template = _mk_tw_daily_bars(as_of_date, count=30, close=50.0)
        base_h1_template = _mk_tw_1h_bars(exp_1h_utc, count=55, close=50.0)
        base_h1_dicts = [{"t": b[0], "o": b[1], "h": b[2], "l": b[3], "c": b[4], "v": b[5]} for b in base_h1_template]

        # 6488 split/div adjusted series (raw close 195.0, adj_close 156.0 -> ratio 0.8)
        d1_6488_raw_close = 195.0
        d1_6488_adj_close = 156.0
        d1_6488_ratio = d1_6488_adj_close / d1_6488_raw_close
        d1_6488_bars = [
            [
                b[0],
                round((d1_6488_raw_close - 5.0) * d1_6488_ratio, 2),
                round((d1_6488_raw_close + 5.0) * d1_6488_ratio, 2),
                round((d1_6488_raw_close - 10.0) * d1_6488_ratio, 2),
                round(d1_6488_adj_close, 2),
                10000.0,
            ]
            for b in base_d1_template
        ]
        h1_6488_bars = _mk_tw_1h_bars(exp_1h_utc, count=55, close=d1_6488_raw_close)
        h1_6488_dicts = [{"t": b[0], "o": b[1], "h": b[2], "l": b[3], "c": b[4], "v": b[5]} for b in h1_6488_bars]

        d1_2330_bars = _mk_tw_daily_bars(as_of_date, count=30, close=1080.0)
        h1_2330_bars = _mk_tw_1h_bars(exp_1h_utc, count=55, close=1080.0)
        h1_2330_dicts = [{"t": b[0], "o": b[1], "h": b[2], "l": b[3], "c": b[4], "v": b[5]} for b in h1_2330_bars]

        twse_sha = hashlib.sha256("\n".join(twse_master_codes).encode("utf-8")).hexdigest()
        tpex_sha = hashlib.sha256("\n".join(tpex_master_codes).encode("utf-8")).hexdigest()

        base_bc = {
            "expected_tw_date": as_of_date,
            "official_universe_trusted": True,
            "twse_official_master_trusted": True,
            "tpex_official_master_trusted": True,
            "completeness_gate_passed": True,
            "completeness_gate_reasons": [],
            "twse": {
                "board": "TWSE",
                "official_master_trusted": True,
                "official_master_source": "live_official",
                "universe_status": "COMPLETE_VERIFIED",
                "official_company_common_count": len(twse_master_codes),
                "official_company_codes_sha256": twse_sha,
                "quote_raw_rows": len(twse_valid_codes) + len(twse_no_trade),
                "quote_common_code_rows": len(twse_valid_codes) + len(twse_no_trade),
                "quote_only_universe_count": len(twse_valid_codes) + len(twse_no_trade),
                "official_universe_count": len(twse_master_codes),
                "valid_parsed_rows": len(twse_valid_codes),
                "board_coverage_pct": round(100.0 * len(twse_valid_codes) / len(twse_master_codes), 2),
                "dates_seen": [as_of_date],
                "classification": {
                    "no_quote_or_suspended_in_feed_count": len(twse_no_trade),
                    "absent_from_quote_feed_count": len(twse_newly_listed),
                    "newly_listed_without_quote_count": len(twse_newly_listed),
                    "missing_or_delisted_from_feed_count": 0,
                    "in_quote_but_not_company_list_count": 0,
                },
                "missing_codes": {
                    "no_quote_or_suspended_in_feed": list(twse_no_trade),
                    "newly_listed_without_quote": list(twse_newly_listed),
                    "missing_or_delisted_from_feed": [],
                    "in_quote_but_not_company_list": [],
                },
            },
            "tpex": {
                "board": "TPEX",
                "official_master_trusted": True,
                "official_master_source": "live_official",
                "universe_status": "COMPLETE_VERIFIED",
                "official_company_common_count": len(tpex_master_codes),
                "official_company_codes_sha256": tpex_sha,
                "quote_raw_rows": len(tpex_valid_codes) + len(tpex_no_trade),
                "quote_common_code_rows": len(tpex_valid_codes) + len(tpex_no_trade),
                "quote_only_universe_count": len(tpex_valid_codes) + len(tpex_no_trade),
                "official_universe_count": len(tpex_master_codes),
                "valid_parsed_rows": len(tpex_valid_codes),
                "board_coverage_pct": round(100.0 * len(tpex_valid_codes) / len(tpex_master_codes), 2),
                "dates_seen": [as_of_date],
                "classification": {
                    "no_quote_or_suspended_in_feed_count": len(tpex_no_trade),
                    "absent_from_quote_feed_count": len(tpex_newly_listed),
                    "newly_listed_without_quote_count": len(tpex_newly_listed),
                    "missing_or_delisted_from_feed_count": 0,
                    "in_quote_but_not_company_list_count": 0,
                },
                "missing_codes": {
                    "no_quote_or_suspended_in_feed": list(tpex_no_trade),
                    "newly_listed_without_quote": list(tpex_newly_listed),
                    "missing_or_delisted_from_feed": [],
                    "in_quote_but_not_company_list": [],
                },
            },
            "total_official_universe_count": len(twse_master_codes) + len(tpex_master_codes),
            "total_valid_parsed_rows": len(twse_valid_codes) + len(tpex_valid_codes),
            "total_board_coverage_pct": round(
                100.0 * (len(twse_valid_codes) + len(tpex_valid_codes)) / (len(twse_master_codes) + len(tpex_master_codes)),
                2,
            ),
        }

        def _build_full_tw_fixture(root: Path) -> tuple[Path, Path]:
            site_data = root / "site" / "data"
            chart_dir = site_data / "charts" / "tw"
            chart_dir.mkdir(parents=True, exist_ok=True)
            db_path = root / "equities.sqlite3"
            conn = get_conn(db_path, allow_fresh_init=True)

            stocks: list[dict] = []
            shard_objs: dict[int, dict] = {i: {} for i in range(32)}
            ohlcv_rows = []
            off_rows = []
            h1_rows_to_insert = []

            for board, code_list in (("TWSE", twse_valid_codes), ("TPEX", tpex_valid_codes)):
                suffix = ".TW" if board == "TWSE" else ".TWO"
                for code in code_list:
                    ys = f"{code}{suffix}"
                    sh = shard_for_code(code)
                    if code == "6488":
                        raw_px, adj_px = d1_6488_raw_close, d1_6488_adj_close
                        d1_series, h1_series, h1_d = d1_6488_bars, h1_6488_bars, h1_6488_dicts
                    elif code == "2330":
                        raw_px, adj_px = 1080.0, 1080.0
                        d1_series, h1_series, h1_d = d1_2330_bars, h1_2330_bars, h1_2330_dicts
                    else:
                        raw_px, adj_px = 50.0, 50.0
                        d1_series, h1_series, h1_d = base_d1_template, base_h1_template, base_h1_dicts
                    ohlcv_rows.append(
                        (ys, as_of_date, raw_px - 5.0, raw_px + 5.0, raw_px - 10.0, raw_px, adj_px, 10000.0, raw_px * 10000.0)
                    )
                    off_rows.append(
                        (as_of_date, code, f"S{code}", board, "電子", raw_px, 0.5, 1.0, 10000.0, raw_px * 10000.0)
                    )
                    h1_rows_to_insert.append((ys, json.dumps(h1_d, separators=(",", ":"))))
                    stocks.append({"code": code, "yahoo_symbol": ys, "exchange": board, "sh": sh, "price": raw_px})
                    shard_objs[sh][code] = {"d1": d1_series, "h1": h1_series}

            # Include 1 legitimately suspended TWSE stock (1991) with prior-day bar to verify reasonable no-trade classification!
            susp_ys = "1991.TW"
            susp_sh = shard_for_code("1991")
            susp_d1 = _mk_tw_daily_bars(prev_td, count=30, close=30.0)
            ohlcv_rows.append((susp_ys, prev_td, 25.0, 35.0, 20.0, 30.0, 30.0, 10000.0, 300000.0))
            stocks.append({"code": "1991", "yahoo_symbol": susp_ys, "exchange": "TWSE", "sh": susp_sh, "price": 30.0})
            shard_objs[susp_sh]["1991"] = {"d1": susp_d1}

            conn.executemany(
                "INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ohlcv_rows,
            )
            conn.executemany(
                "INSERT INTO tw_official_daily (trade_date, code, name, board, sector, close, change, change_pct, volume, trade_value) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                off_rows,
            )
            conn.executemany(
                "INSERT INTO ohlcv_1h_cache (symbol, updated_at, tier, bars_json) VALUES (?, ?, 'P1', ?)",
                [(ys, gen_iso, bj) for ys, bj in h1_rows_to_insert],
            )
            save_tw_official_universe_cache(
                conn, "TWSE", as_of_date=as_of_date, source_url="https://openapi.twse.com.tw/v1/opendata/t187ap03_L",
                payload_sha256=twse_sha, codes=twse_master_codes, version_tag=f"twse_live_{as_of_date}",
            )
            save_tw_official_universe_cache(
                conn, "TPEX", as_of_date=as_of_date, source_url="https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O",
                payload_sha256=tpex_sha, codes=tpex_master_codes, version_tag=f"tpex_live_{as_of_date}",
            )
            record_pipeline_run(
                conn, market="tw", started_at=gen_iso, status="SUCCESS", as_of_date=as_of_date,
                symbols_requested=len(twse_master_codes) + len(tpex_master_codes),
                symbols_succeeded=len(stocks),
                integrity={"status": "PASS", "board_completeness": base_bc},
                errors=[],
            )
            conn.commit()
            conn.close()

            shard_bytes: dict[int, bytes] = {}
            for i in range(32):
                sp = chart_dir / f"s{i}.json"
                sp.write_text(json.dumps(shard_objs[i], separators=(",", ":")), encoding="utf-8")
                shard_bytes[i] = sp.read_bytes()
            top_obj = {st["code"]: shard_objs[st["sh"]][st["code"]] for st in stocks[:50]}
            (chart_dir / "top.json").write_text(json.dumps(top_obj, separators=(",", ":")), encoding="utf-8")
            top_bytes = (chart_dir / "top.json").read_bytes()

            snap_ev = compute_snapshot_evidence("tw", as_of_date, stocks, shard_objs, shard_bytes, top_bytes)
            latest_tw = {
                "market": "tw",
                "as_of_date": as_of_date,
                "snapshot_id": snap_ev["snapshot_id"],
                "snapshot_evidence": snap_ev,
                "board_completeness": copy.deepcopy(base_bc),
                "stocks": stocks,
            }
            (site_data / "latest_tw.json").write_text(json.dumps(latest_tw, separators=(",", ":")), encoding="utf-8")

            total_off = len(twse_master_codes) + len(tpex_master_codes)
            tw_mf = _mk_canonical_manifest_entry(
                "tw",
                as_of_utc=as_of_1d_iso,
                generated_utc=gen_iso,
                official=total_off,
                valid=len(stocks),
                hist=len(stocks),
                fresh=1500,
                scanned=1500,
                h1_close_utc=as_of_1h_iso,
                h1_valid=1500,
                h1_hist=1500,
                h1_fresh=1500,
            )
            tw_mf["snapshot_id"] = snap_ev["snapshot_id"]
            tw_mf["snapshot_evidence"] = snap_ev
            tw_mf["integrity"] = {"status": "PASS", "board_completeness": copy.deepcopy(base_bc)}
            (site_data / "manifest.json").write_text(
                json.dumps({"schema_version": "3.1", "generated_at_utc": gen_str, "markets": {"tw": tw_mf}}),
                encoding="utf-8",
            )
            return site_data, db_path

        def _run_cli_publish_gate(site_data: Path, db_path: Path) -> tuple[int, dict]:
            proc = subprocess.run(
                [
                    sys.executable, "-m", "etl.verify_update_chain",
                    "--market", "tw", "--publish-gate",
                    "--site-data-dir", str(site_data),
                    "--db-path", str(db_path),
                ],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                check=False,
            )
            rep = json.loads(proc.stdout)
            return proc.returncode, rep

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sd, dbp = _build_full_tw_fixture(root)
            orig_db_bytes = dbp.read_bytes()
            orig_mf_bytes = (sd / "manifest.json").read_bytes()
            orig_lat_bytes = (sd / "latest_tw.json").read_bytes()

            def _restore() -> None:
                dbp.write_bytes(orig_db_bytes)
                (sd / "manifest.json").write_bytes(orig_mf_bytes)
                (sd / "latest_tw.json").write_bytes(orig_lat_bytes)

            # 0. Positive Control (1500 valid quotes TWSE800/TPEx700 + 6488 adj_close!=close + 1 suspended stock 1991) -> PASS (CLI rc=0)
            rc0, rep0 = _run_cli_publish_gate(sd, dbp)
            self.assertEqual(rc0, 0, rep0)
            self.assertEqual(rep0["overall_status"], "PASS", rep0)
            tw_par0 = rep0["file_parity"]["tw"]["sqlite_content_parity"]["tw_official_daily_parity"]
            self.assertEqual(tw_par0["tw_official_daily_counts"], {"TWSE": 800, "TPEX": 700, "total": 1500})
            self.assertEqual(tw_par0["price_symbols_checked"], 1500)
            self.assertTrue(tw_par0["board_completeness_verified"])
            self.assertTrue(tw_par0["universe_cache_verified"])

            # M1 (GPT Repro #1): Mutate 6488 official raw close 195 -> 999 -> MUST FAIL (CLI rc!=0)
            conn = sqlite3.connect(str(dbp))
            conn.execute("UPDATE tw_official_daily SET close = 999.0 WHERE code = '6488' AND trade_date = ?", (as_of_date,))
            conn.commit()
            conn.close()
            rc1, rep1 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc1, 0)
            self.assertEqual(rep1["overall_status"], "FAIL")
            iss1 = rep1["file_parity"]["tw"]["issues"]
            self.assertTrue(any("tw_official_close_mismatch:6488:official_raw=999.0!=sqlite_raw=195.0" in x for x in iss1), iss1)
            self.assertTrue(any("tw_official_adjusted_shard_close_mismatch:6488:" in x for x in iss1), iss1)
            _restore()

            # M2 (GPT Repro #2): Delete ALL same-day TPEx official rows -> MUST FAIL (CLI rc!=0)
            conn = sqlite3.connect(str(dbp))
            conn.execute("DELETE FROM tw_official_daily WHERE board = 'TPEX' AND trade_date = ?", (as_of_date,))
            conn.commit()
            conn.close()
            rc2, rep2 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc2, 0)
            self.assertEqual(rep2["overall_status"], "FAIL")
            iss2 = rep2["file_parity"]["tw"]["issues"]
            self.assertTrue(any("tw_official_board_count_mismatch:TPEX:sqlite=0!=board_completeness=700" in x for x in iss2), iss2)
            self.assertTrue(any("tw_official_board_coverage_below_85pct:TPEX:" in x for x in iss2), iss2)
            self.assertTrue(any("tw_official_board_count_below_min:TPEX:actual=0<min=700" in x for x in iss2), iss2)
            self.assertTrue(any("tw_official_missing_snapshot_symbols:TPEX:700(" in x for x in iss2), iss2)
            _restore()

            # M3: Delete single symbol 6488 from tw_official_daily -> MUST FAIL (CLI rc!=0)
            conn = sqlite3.connect(str(dbp))
            conn.execute("DELETE FROM tw_official_daily WHERE code = '6488' AND trade_date = ?", (as_of_date,))
            conn.commit()
            conn.close()
            rc3, rep3 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc3, 0)
            iss3 = rep3["file_parity"]["tw"]["issues"]
            self.assertTrue(any("tw_official_board_count_mismatch:TPEX:sqlite=699!=board_completeness=700" in x for x in iss3), iss3)
            self.assertTrue(any("tw_official_missing_snapshot_symbols:TPEX:1(6488)" in x for x in iss3), iss3)
            self.assertTrue(any("tw_official_unaccounted_missing_from_universe_cache:TPEX:1(6488)" in x for x in iss3), iss3)
            _restore()

            # M4: Adjusted close (156.0) erroneously placed into official raw close (expected 195.0) -> MUST FAIL (CLI rc!=0)
            conn = sqlite3.connect(str(dbp))
            conn.execute("UPDATE tw_official_daily SET close = 156.0 WHERE code = '6488' AND trade_date = ?", (as_of_date,))
            conn.commit()
            conn.close()
            rc4, rep4 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc4, 0)
            iss4 = rep4["file_parity"]["tw"]["issues"]
            self.assertTrue(any("tw_official_close_mismatch:6488:official_raw=156.0!=sqlite_raw=195.0" in x for x in iss4), iss4)
            _restore()

            # M5: Mutate 6488 board from TPEX -> TWSE -> MUST FAIL (CLI rc!=0)
            conn = sqlite3.connect(str(dbp))
            conn.execute("UPDATE tw_official_daily SET board = 'TWSE' WHERE code = '6488' AND trade_date = ?", (as_of_date,))
            conn.commit()
            conn.close()
            rc5, rep5 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc5, 0)
            iss5 = rep5["file_parity"]["tw"]["issues"]
            self.assertTrue(any("tw_official_exchange_mismatch:6488:official=TWSE!=snapshot=TPEX" in x for x in iss5), iss5)
            _restore()

            # M6: Shift TPEX official rows to prior trading day -> MUST FAIL (CLI rc!=0)
            conn = sqlite3.connect(str(dbp))
            conn.execute("UPDATE tw_official_daily SET trade_date = ? WHERE board = 'TPEX' AND trade_date = ?", (prev_td, as_of_date))
            conn.commit()
            conn.close()
            rc6, rep6 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc6, 0)
            iss6 = rep6["file_parity"]["tw"]["issues"]
            self.assertTrue(any("tw_official_board_count_mismatch:TPEX:sqlite=0!=board_completeness=700" in x for x in iss6), iss6)
            self.assertTrue(any("tw_official_board_count_below_min:TPEX:actual=0<min=700" in x for x in iss6), iss6)
            _restore()

            # M7: Strip persisted board_completeness from manifest, latest, and pipeline_runs -> MUST FAIL (fail-closed)
            mf_no_bc = json.loads(orig_mf_bytes.decode("utf-8"))
            mf_no_bc["markets"]["tw"]["integrity"].pop("board_completeness", None)
            (sd / "manifest.json").write_text(json.dumps(mf_no_bc), encoding="utf-8")
            lat_no_bc = json.loads(orig_lat_bytes.decode("utf-8"))
            lat_no_bc.pop("board_completeness", None)
            (sd / "latest_tw.json").write_text(json.dumps(lat_no_bc), encoding="utf-8")
            conn = sqlite3.connect(str(dbp))
            conn.execute("DELETE FROM pipeline_runs")
            conn.commit()
            conn.close()
            rc7, rep7 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc7, 0)
            iss7 = rep7["file_parity"]["tw"]["issues"]
            self.assertTrue(any("missing_tw_board_completeness_evidence" in x for x in iss7), iss7)
            _restore()

            # M8: Untrusted board_completeness (TPEx master untrusted) -> MUST FAIL (fail-closed)
            bad_bc = copy.deepcopy(base_bc)
            bad_bc["official_universe_trusted"] = False
            bad_bc["completeness_gate_passed"] = False
            bad_bc["tpex"]["official_master_trusted"] = False
            mf_bad_bc = json.loads(orig_mf_bytes.decode("utf-8"))
            mf_bad_bc["markets"]["tw"]["integrity"]["board_completeness"] = bad_bc
            (sd / "manifest.json").write_text(json.dumps(mf_bad_bc), encoding="utf-8")
            lat_bad_bc = json.loads(orig_lat_bytes.decode("utf-8"))
            lat_bad_bc["board_completeness"] = bad_bc
            (sd / "latest_tw.json").write_text(json.dumps(lat_bad_bc), encoding="utf-8")
            conn = sqlite3.connect(str(dbp))
            conn.execute("DELETE FROM pipeline_runs")
            conn.commit()
            conn.close()
            rc8, rep8 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc8, 0)
            iss8 = rep8["file_parity"]["tw"]["issues"]
            self.assertTrue(any("tw_board_completeness_untrusted" in x for x in iss8), iss8)
            self.assertTrue(any("tw_board_master_untrusted:TPEX" in x for x in iss8), iss8)
            _restore()

            # M9: Attempt to mask deleting active traded 6488 by adding it to no_quote_or_suspended_in_feed -> MUST FAIL!
            mask_bc = copy.deepcopy(base_bc)
            mask_bc["tpex"]["valid_parsed_rows"] = 699
            mask_bc["tpex"]["board_coverage_pct"] = round(100.0 * 699 / len(tpex_master_codes), 2)
            mask_bc["tpex"]["classification"]["no_quote_or_suspended_in_feed_count"] += 1
            mask_bc["tpex"]["missing_codes"]["no_quote_or_suspended_in_feed"].append("6488")
            mask_bc["total_valid_parsed_rows"] = 1499
            mf_mask = json.loads(orig_mf_bytes.decode("utf-8"))
            mf_mask["markets"]["tw"]["integrity"]["board_completeness"] = mask_bc
            (sd / "manifest.json").write_text(json.dumps(mf_mask), encoding="utf-8")
            lat_mask = json.loads(orig_lat_bytes.decode("utf-8"))
            lat_mask["board_completeness"] = mask_bc
            (sd / "latest_tw.json").write_text(json.dumps(lat_mask), encoding="utf-8")
            conn = sqlite3.connect(str(dbp))
            conn.execute("DELETE FROM tw_official_daily WHERE code = '6488' AND trade_date = ?", (as_of_date,))
            conn.execute("DELETE FROM pipeline_runs")
            conn.commit()
            conn.close()
            rc9, rep9 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc9, 0)
            iss9 = rep9["file_parity"]["tw"]["issues"]
            self.assertTrue(any("tw_official_missing_active_symbol:1(6488(TPEX)):classified_missing_but_traded_in_ohlcv" in x for x in iss9), iss9)
            self.assertTrue(any("tw_official_board_count_below_min:TPEX:actual=699<min=700" in x for x in iss9), iss9)
            _restore()

            # M10: Missing tw_official_universe_cache for TPEX -> MUST FAIL (fail-closed)
            conn = sqlite3.connect(str(dbp))
            conn.execute("DELETE FROM tw_official_universe_cache WHERE board = 'TPEX'")
            conn.commit()
            conn.close()
            rc10, rep10 = _run_cli_publish_gate(sd, dbp)
            self.assertNotEqual(rc10, 0)
            iss10 = rep10["file_parity"]["tw"]["issues"]
            self.assertTrue(any("tw_official_universe_cache_missing_or_invalid:TPEX" in x for x in iss10), iss10)
            _restore()

    def test_v2322_real_tw_pipeline_producer_passes_strict_publish_gate_e2e(self) -> None:
        """V2.3.2.2 Producer Parity E2E: Actual run_tw_pipeline() -> _export_market_sharded_staged() ->
        export_health_manifest() persists all required evidence and PASSES CLI --market tw --publish-gate."""
        import subprocess
        from etl.db import upsert_daily_bars
        from etl.run_pipeline import run_tw_pipeline

        now_utc = datetime.now(timezone.utc)
        exp_1d_utc = expected_latest_closed_bar_utc("tw", "1d", now_utc=now_utc)
        exp_1h_utc = expected_latest_closed_bar_utc("tw", "1h", now_utc=now_utc)
        as_of_date = exp_1d_utc.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat()
        roc_year = int(as_of_date[:4]) - 1911
        roc_date = f"{roc_year:03d}{as_of_date[5:7]}{as_of_date[8:10]}"

        twse_valid_codes = ["2330"] + [f"{1100 + i}" for i in range(799)]
        tpex_valid_codes = ["6488"] + [f"{3000 + i}" for i in range(699)]
        twse_suspended = ["1991", "1992"]
        tpex_suspended = ["3991", "3992"]
        twse_co = [{"公司代號": c, "產業別": "24", "上市日期": "20200101"} for c in twse_valid_codes + twse_suspended]
        tpex_co = [{"SecuritiesCompanyCode": c, "SecuritiesIndustryCode": "24", "DateOfListing": "20200101"} for c in tpex_valid_codes + tpex_suspended]
        twse_quotes = [
            {
                "Date": roc_date, "Code": c, "Name": f"T{c}",
                "ClosingPrice": "1080.0" if c == "2330" else "50.0",
                "Change": "0.5", "TradeVolume": "10000", "TradeValue": "500000",
            }
            for c in twse_valid_codes
        ] + [
            {"Date": roc_date, "Code": c, "Name": f"T{c}", "ClosingPrice": "--", "Change": "0.0", "TradeVolume": "0", "TradeValue": "0"}
            for c in twse_suspended
        ]
        tpex_quotes = [
            {
                "Date": roc_date, "SecuritiesCompanyCode": c, "CompanyName": f"O{c}",
                "Close": "195.0" if c == "6488" else "40.0",
                "Change": "0.2", "TradingShares": "8000", "TransactionAmount": "320000",
            }
            for c in tpex_valid_codes
        ] + [
            {"Date": roc_date, "SecuritiesCompanyCode": c, "CompanyName": f"O{c}", "Close": "--", "Change": "0.0", "TradingShares": "0", "TransactionAmount": "0"}
            for c in tpex_suspended
        ]

        def fake_http(url: str, *args, **kwargs) -> bytes:
            if "t187ap03_L" in url:
                return json.dumps(twse_co).encode("utf-8")
            if "mopsfin_t187ap03_O" in url:
                return json.dumps(tpex_co).encode("utf-8")
            if "STOCK_DAY_ALL" in url:
                return json.dumps(twse_quotes).encode("utf-8")
            if "tpex_mainboard_daily_close_quotes" in url:
                return json.dumps(tpex_quotes).encode("utf-8")
            if "fund/T86" in url:
                return json.dumps({"stat": "OK", "date": as_of_date.replace("-", ""), "data": []}).encode("utf-8")
            if "tpex_index" in url:
                return b"[]"
            raise AssertionError(f"Unexpected URL: {url}")

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            site_data = root / "site" / "data"
            site_data.mkdir(parents=True)
            db_path = root / "equities.sqlite3"
            conn = get_conn(db_path, allow_fresh_init=True)
            try:
                base_d1 = _mk_tw_daily_bars(as_of_date, count=30, close=50.0)
                base_h1 = _mk_tw_1h_bars(exp_1h_utc, count=55, close=50.0)
                d1_dates = [b[0] for b in base_d1]

                # Populate ohlcv_daily directly for fast deterministic sync (6488 uses adj_close != close!)
                ohlcv_batch = []
                bars_by_sym: dict[str, list[dict]] = {}
                for sym, raw_px, adj_px in [("^TWII", 22000.0, 22000.0)]:
                    b_list = [
                        {"trade_date": d, "open": raw_px - 5, "high": raw_px + 5, "low": raw_px - 10, "close": raw_px, "adj_close": adj_px, "volume": 10000.0, "turnover": raw_px * 10000.0}
                        for d in d1_dates
                    ]
                    bars_by_sym[sym] = b_list
                    for b in b_list:
                        ohlcv_batch.append((sym, b["trade_date"], b["open"], b["high"], b["low"], b["close"], b["adj_close"], b["volume"], b["turnover"]))

                for board, codes in (("TWSE", twse_valid_codes), ("TPEX", tpex_valid_codes)):
                    suf = ".TW" if board == "TWSE" else ".TWO"
                    for c in codes:
                        sym = f"{c}{suf}"
                        if c == "2330":
                            raw_px, adj_px = 1080.0, 1080.0
                        elif c == "6488":
                            raw_px, adj_px = 195.0, 156.0
                        elif board == "TPEX":
                            raw_px, adj_px = 40.0, 40.0
                        else:
                            raw_px, adj_px = 50.0, 50.0
                        b_list = [
                            {"trade_date": d, "open": raw_px - 5, "high": raw_px + 5, "low": raw_px - 10, "close": raw_px, "adj_close": adj_px, "volume": 10000.0, "turnover": raw_px * 10000.0}
                            for d in d1_dates
                        ]
                        bars_by_sym[sym] = b_list
                        ohlcv_batch.append((sym, as_of_date, raw_px - 5, raw_px + 5, raw_px - 10, raw_px, adj_px, 10000.0, raw_px * 10000.0))

                conn.executemany(
                    "INSERT INTO ohlcv_daily (symbol, trade_date, open, high, low, close, adj_close, volume, turnover) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ohlcv_batch,
                )
                # Populate realistic 55-bar closed 1H cache matching a normal TW pipeline run
                now_iso_1h = to_utc_iso(now_utc)
                h1_50 = _mk_tw_1h_bars(exp_1h_utc, count=55, close=50.0)
                h1_40 = _mk_tw_1h_bars(exp_1h_utc, count=55, close=40.0)
                h1_2330 = _mk_tw_1h_bars(exp_1h_utc, count=55, close=1080.0)
                h1_6488 = _mk_tw_1h_bars(exp_1h_utc, count=55, close=195.0)
                h1_json_by_key = {
                    "50": json.dumps([{"t": b[0], "o": b[1], "h": b[2], "l": b[3], "c": b[4], "v": b[5]} for b in h1_50], separators=(",", ":")),
                    "40": json.dumps([{"t": b[0], "o": b[1], "h": b[2], "l": b[3], "c": b[4], "v": b[5]} for b in h1_40], separators=(",", ":")),
                    "2330": json.dumps([{"t": b[0], "o": b[1], "h": b[2], "l": b[3], "c": b[4], "v": b[5]} for b in h1_2330], separators=(",", ":")),
                    "6488": json.dumps([{"t": b[0], "o": b[1], "h": b[2], "l": b[3], "c": b[4], "v": b[5]} for b in h1_6488], separators=(",", ":")),
                }
                merged_1h: dict[str, dict] = {}
                h1_cache_rows = []
                for board, codes in (("TWSE", twse_valid_codes), ("TPEX", tpex_valid_codes)):
                    suf = ".TW" if board == "TWSE" else ".TWO"
                    for c in codes:
                        sym = f"{c}{suf}"
                        if c == "2330":
                            b1h, bj = h1_2330, h1_json_by_key["2330"]
                        elif c == "6488":
                            b1h, bj = h1_6488, h1_json_by_key["6488"]
                        elif board == "TPEX":
                            b1h, bj = h1_40, h1_json_by_key["40"]
                        else:
                            b1h, bj = h1_50, h1_json_by_key["50"]
                        merged_1h[sym] = {"updated_at": now_iso_1h, "tier": "P1", "bars": b1h}
                        h1_cache_rows.append((sym, now_iso_1h, "P1", bj))
                conn.executemany(
                    "INSERT INTO ohlcv_1h_cache (symbol, updated_at, tier, bars_json) VALUES (?, ?, ?, ?)",
                    h1_cache_rows,
                )
                conn.commit()

                fake_stocks = []
                for board, codes in (("TWSE", twse_valid_codes), ("TPEX", tpex_valid_codes)):
                    suf = ".TW" if board == "TWSE" else ".TWO"
                    for c in codes:
                        sym = f"{c}{suf}"
                        if c == "2330":
                            raw_px, adj_px = 1080.0, 1080.0
                        elif c == "6488":
                            raw_px, adj_px = 195.0, 156.0
                        elif board == "TPEX":
                            raw_px, adj_px = 40.0, 40.0
                        else:
                            raw_px, adj_px = 50.0, 50.0
                        ratio = adj_px / raw_px
                        d1_adj = [
                            [d, round((raw_px - 5) * ratio, 2), round((raw_px + 5) * ratio, 2), round((raw_px - 10) * ratio, 2), round(adj_px, 2), 10000.0]
                            for d in d1_dates
                        ]
                        fake_stocks.append({
                            "code": c, "yahoo_symbol": sym, "exchange": board, "price": raw_px,
                            "liquid": True, "rs": 85, "bars_1d": d1_adj,
                        })

                fake_analytics = {
                    "market": "tw", "as_of_date": as_of_date, "stocks": fake_stocks,
                    "concepts_data": {"concepts": []}, "replay_dates": [as_of_date], "replay_snapshots": {as_of_date: {}},
                }
                fake_integrity = {
                    "status": "PASS",
                    "coverage_3d": {"h1_coverage": {"count": 1500, "pct": 100.0, "rs80_pct": 100.0}},
                    "data_health": {"concepts_total": 0, "l2_real_coverage_pct": 0.0, "l3_concept_coverage_pct": 0.0},
                }
                fake_tax = {"watchlist_priority": {"tw": []}, "concepts_master": [], "concept_members_tw": {}, "subindustry_map_tw": {}, "cross_market_pairs": []}

                with patch("etl.run_pipeline.SITE_DATA_DIR", site_data), \
                     patch("etl.fetchers.http_get_bytes", side_effect=fake_http), \
                     patch("etl.run_pipeline.TW_CORE_STOCKS", []), \
                     patch("etl.run_pipeline._sync_yahoo_symbols_incremental", return_value=(bars_by_sym, [])), \
                     patch("etl.run_pipeline._sync_1h_dynamic", return_value=merged_1h), \
                     patch("etl.run_pipeline.build_market_analytics", return_value=fake_analytics), \
                     patch("etl.run_pipeline.run_integrity_checks", return_value=fake_integrity), \
                     patch("etl.run_pipeline.resolve_market_concepts", return_value=([], [], [])), \
                     patch("etl.run_pipeline.sync_taxonomy_to_db"), \
                     patch("etl.run_pipeline.get_external_source_freshness", return_value={"tpex_industry_chain": {}, "unified_taxonomy_updated_at": ""}), \
                     patch("etl.run_pipeline.ensure_sqlite_healthy_and_backup"):
                    out = run_tw_pipeline(conn, fake_tax, max_1h_seconds=0)
                self.assertEqual(out["integrity"]["status"], "PASS", out["integrity"])
            finally:
                conn.close()

            # Now run ACTUAL CLI `--market tw --publish-gate` on the unmodified producer outputs!
            proc = subprocess.run(
                [
                    sys.executable, "-m", "etl.verify_update_chain",
                    "--market", "tw", "--publish-gate",
                    "--site-data-dir", str(site_data),
                    "--db-path", str(db_path),
                ],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                check=False,
            )
            rep = json.loads(proc.stdout)
            self.assertEqual(proc.returncode, 0, rep)
            self.assertEqual(rep["overall_status"], "PASS", rep)
            tw_par = rep["file_parity"]["tw"]["sqlite_content_parity"]["tw_official_daily_parity"]
            self.assertEqual(tw_par["tw_official_daily_counts"], {"TWSE": 800, "TPEX": 700, "total": 1500})
            self.assertEqual(tw_par["price_symbols_checked"], 1500)
            self.assertTrue(tw_par["board_completeness_verified"])
            self.assertTrue(tw_par["universe_cache_verified"])


if __name__ == "__main__":
    unittest.main()
