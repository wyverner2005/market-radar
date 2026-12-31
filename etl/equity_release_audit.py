"""Read-only pre-release evidence. Existing public snapshots are not live pipeline runs.
Never authorize deployment, adjust a historical price, or change any market head.
"""
from __future__ import annotations
import argparse
import json
import sqlite3
from collections import Counter
from datetime import date, datetime
from pathlib import Path
from .market_calendar import (
    TZ_NY, TZ_TAIPEI, expected_latest_closed_bar_utc, prev_trading_day,
    normalize_and_validate_bar_close_ms, is_trading_day,
)
from .verify_update_chain import _validate_ohlcv_series
from .equity_hourly import contiguous_hourly_tail
from . import official_nightly as n


def daily_depth(market, bars):
    """Count the contiguous exchange sessions ending at the last actual bar."""
    if not bars:
        return 0
    days = [date.fromisoformat(b[0]) for b in bars]
    if not all(is_trading_day(market, d) for d in days):
        return 0
    count = 1
    for i in range(len(days)-1, 0, -1):
        if days[i-1] != prev_trading_day(market, days[i]):
            break
        count += 1
    return count


def audit_market(root, market, now):
    zone = TZ_TAIPEI if market == "tw" else TZ_NY
    expected_d = expected_latest_closed_bar_utc(market, "1d", now).astimezone(zone).date().isoformat()
    expected_h = expected_latest_closed_bar_utc(market, "1h", now)
    max_h = int(expected_h.timestamp()*1000)
    latest = json.loads((root/f"latest_{market}.json").read_bytes())
    manifest = json.loads((root/"manifest.json").read_bytes())["markets"][market]
    stocks = latest["stocks"]
    codes = [str(s["code"]) for s in stocks]
    shards = {}
    for i in range(32):
        part = json.loads((root/"charts"/market/f"s{i}.json").read_bytes())
        n.require(not shards.keys() & part.keys(), f"{market}:duplicate_shard_symbol")
        shards.update(part)
    counts = Counter()
    depth = Counter()
    invalid_reasons = Counter()
    h1_required = {str(s["code"]) for s in stocks if s.get("has_1h")}
    for code in set(codes):
        obj = shards.get(code, {})
        for tf, key in (("1d","d1"),("1h","h1")):
            bars = obj.get(key, [])
            if not bars:
                counts[f"{tf}_missing"] += 1
                continue
            try:
                good,reason = _validate_ohlcv_series(bars, market=market, tf=tf,
                    expect_date_str=tf=="1d", max_date_str=expected_d if tf=="1d" else None,
                    max_close_ms=max_h if tf=="1h" else None)
                if not good:
                    raise ValueError(reason)
                if tf=="1d":
                    length = daily_depth(market,bars)
                    if not length:
                        raise ValueError("invalid_exchange_date")
                    for threshold in (25,52,220):
                        if length>=threshold:
                            depth[str(threshold)] += 1
                    fresh = bars[-1][0]==expected_d
                else:
                    fresh = normalize_and_validate_bar_close_ms(market,"1h",int(bars[-1][0])*1000)==max_h
                    if contiguous_hourly_tail(market,bars)>=52:
                        counts["1h_contiguous52"]+=1
                        if fresh:
                            counts["1h_fresh_contiguous52"]+=1
                counts[f"{tf}_fresh" if fresh else f"{tf}_stale"] += 1
                if tf=="1h" and code in h1_required and fresh:
                    counts["declared_1h_fresh"] += 1
                if tf=="1d" and fresh and length>=220:
                    counts["1d_fresh_220"] += 1
            except (ValueError, TypeError, IndexError, OverflowError) as e:
                counts[f"{tf}_invalid"] += 1
                # Keep categories, not one entry per timestamp/security.
                reason = str(e)
                if reason.startswith("bar[") and "]:" in reason:
                    reason=reason.split("]:",1)[1]
                invalid_reasons[f"{tf}:{reason.split(':',1)[0]}"] += 1
    return {"expected_daily_date":expected_d,"expected_hourly_close_utc":expected_h.isoformat(),
        "manifest_date":manifest.get("as_of_date"),"latest_date":latest.get("as_of_date"),
        "manifest_symbols_succeeded":manifest.get("symbols_succeeded"),
        "latest_symbols":len(codes),"unique_symbols":len(set(codes)),
        "manifest_count_match":manifest.get("symbols_succeeded")==len(codes),
        "declared_1h_symbols":len(h1_required),"series":dict(counts),"invalid_series_reasons":dict(invalid_reasons),
        "contiguous_daily_depth_at_own_watermark":dict(depth),
        "source":"EXISTING_PUBLISHED_SNAPSHOT_NOT_NEW_LIVE_RUN",
        "adjustment_provenance_verified":False}


def audit_candidate(db, snapshot):
    with sqlite3.connect(db.resolve().as_uri()+"?mode=ro",uri=True) as con:
        heads = dict(con.execute("SELECT lane,watermark FROM head"))
        m = n.verify_export(con,snapshot)
        n.require(m["lane"]=="tw1d" and con.execute("SELECT watermark,generation FROM head WHERE lane=?",("tw1d",)).fetchone()==(m["watermark"],m["generation"]),"CANDIDATE_HEAD_MISMATCH")
        rows = [json.loads(r[0]) for r in con.execute("SELECT payload FROM raw_bar WHERE generation=?", (m["generation"],))]
        n.contiguous_history(con,rows,m["watermark"])
        coverage = {str(i):sum(r["contiguous_raw_sessions"]>=i for r in rows if r["board"]!="TAIEX") for i in (4,25,52,220)}
        return {"heads":heads,"sqlite_integrity":con.execute("PRAGMA quick_check").fetchone()[0],
                "sqlite_shard_verified":True,"raw_coverage":coverage,
                "adjustment_provenance_verified":False,
                "signal_eligible":sum(r.get("signal_eligible") is True for r in rows),
                "raw_intake":m.get("metadata",{}).get("raw_intake"),
                "source_mode":m.get("metadata",{}).get("mode"),
                "raw_watermark":m["watermark"]}


LANE_REQUIREMENTS = {
    "tw1d": ("official_receipts", "expected_watermark", "adjusted_history", "eligible_coverage", "sqlite_snapshot_parity"),
    "tw1h": ("authorized_live_source", "expected_watermark", "contiguous_history_coverage", "sqlite_snapshot_parity"),
    "us": ("authorized_live_source", "expected_daily_watermark", "expected_hourly_watermark", "adjusted_history", "eligible_coverage", "sqlite_snapshot_parity"),
}
RELEASE_REQUIREMENTS=("independent_publication","rollback","mobile_visual","ag_conflict_clear")

def evaluate_release(lanes, release_checks):
    """Pure decision from verified checks; unknown, missing or non-bool evidence fails.
    The caller's verifier must establish each fact. It is not a deployment command.
    """
    lane_results={}
    for lane,keys in LANE_REQUIREMENTS.items():
        missing=[k for k in keys if lanes.get(lane,{}).get(k) is not True]
        lane_results[lane]={"decision":"PASS" if not missing else "BLOCKED","missing_checks":missing}
    missing=[k for k in RELEASE_REQUIREMENTS if release_checks.get(k) is not True]
    go=all(r["decision"]=="PASS" for r in lane_results.values()) and not missing
    return {"decision":"GO" if go else "NO_GO","lanes":lane_results,"release_missing_checks":missing}


def snapshot_gate(report):
    """This audit reads archived snapshots only. New live source and visual
    evidence must be established by their actual adapters/verifiers before GO.
    """
    c=report.get("candidate",{})
    tw=report.get("markets",{}).get("tw",{})
    raw_count=c.get("raw_coverage",{}).get("220",0)
    denom=tw.get("latest_symbols",0)
    lanes={
        "tw1d":{
            "official_receipts":c.get("raw_intake")=="PASS" and c.get("sqlite_shard_verified") is True,
            "expected_watermark":bool(c.get("raw_watermark")) and c.get("raw_watermark")==tw.get("expected_daily_date"),
            "adjusted_history":c.get("adjustment_provenance_verified") is True,
            "eligible_coverage":bool(denom) and c.get("signal_eligible",0)>=.85*denom and raw_count>=.85*denom,
            "sqlite_snapshot_parity":c.get("sqlite_shard_verified") is True and c.get("sqlite_integrity")=="ok",
        },
        # Archived shard freshness is diagnostic evidence, not an authorized live
        # source. No implicit trust in a manifest status or a stale lane head.
        "tw1h":{}, "us":{},
    }
    return evaluate_release(lanes,{})

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data",required=True,type=Path)
    p.add_argument("--as-of",required=True)
    p.add_argument("--candidate-db",required=True,type=Path)
    p.add_argument("--candidate-snapshot",required=True,type=Path)
    p.add_argument("--output",required=True,type=Path)
    a=p.parse_args(argv)
    now=datetime.fromisoformat(a.as_of)
    n.require(now.tzinfo is not None,"timezone_required")
    report={"as_of":now.isoformat(),"markets":{},"read_only":True}
    for market in ("tw","us"):
        try:
            report["markets"][market]=audit_market(a.data,market,now)
        except Exception as e:
            report["markets"][market]={"error":str(e)}
    try:
        report["candidate"]=audit_candidate(a.candidate_db,a.candidate_snapshot)
    except Exception as e:
        report["candidate"]={"error":str(e)}
    report.update(snapshot_gate(report))
    a.output.write_bytes(n.canonical(report))
    print(json.dumps(report,indent=2,ensure_ascii=False))
    return 0 if report["decision"]=="GO" else 2

if __name__=="__main__":
    raise SystemExit(main())
