"""Daily-only private Market Radar acceptance, using official raw TW and archived US.
No 1H/crypto reads, Yahoo requests, production writes or strategy recomputation.
Archive evidence can never authorize signals or new public data.
"""
from __future__ import annotations
import argparse
import json
from collections import Counter
from datetime import datetime
from pathlib import Path
from . import equity_lane_store as lanes, official_nightly as n
from .equity_release_audit import daily_depth, audit_candidate
from .market_calendar import expected_latest_closed_bar_utc, TZ_TAIPEI, TZ_NY
from .verify_update_chain import _validate_ohlcv_series

REQUIRED = {
    "tw1d": ("official_receipts","expected_daily_watermark","complete_boards","adjusted_history",
             "volume_basis","eligible_coverage","sqlite_snapshot_parity"),
    "us1d": ("authorized_live_source","expected_daily_watermark","adjusted_history",
             "volume_basis","eligible_coverage","sqlite_snapshot_parity"),
}
RELEASE = ("independent_publication","rollback","mobile_visual","ag_conflict_clear")

# Date-scoped official lifecycle receipts, NOT a permanent symbol exclusion.
# The raw universe and missing IDs are retained. A future session needs new evidence.
LIFECYCLE_RECEIPTS = {
    ("2026-12-31","TWSE","6674"): {
        "reason":"delisted 2026-12-31; trading stopped 2026-12-23",
        "document":"臺證上一字第1151804703號",
        "url":"https://www.twse.com.tw/zh/announcement/announcement/detail.html?CE1581EEEC6D11F19A80005056BE3760="},
    ("2026-12-31","TPEX","4804"): {
        "reason":"capital reduction trading suspension 2026-12-30 through 2027-01-08",
        "document":"11500074381",
        "url":"https://dsp.tpex.org.tw/web/announcement/announcement_detail.php?content_file=MTE1MDAwNzQzODEuaHRtbA%3D%3D&content_number=MTE1MDAwNzQzODE%3D"},
    ("2026-12-31","TPEX","8084"): {
        "reason":"trading suspended effective 2026-11-18; no resumption receipt for this session",
        "document":"證櫃監字第11502031681號",
        "url":"https://dsp.tpex.org.tw/web/announcement/announcement_detail.php?content_file=MTE1MDIwMzE2ODEuaHRtbA%3D%3D&content_number=MTE1MDIwMzE2ODE%3D"},
}

def reconcile_board_coverage(boards, expected):
    complete=set(boards)=={"TWSE","TPEX"}
    result={}
    for name,b in boards.items():
        missing=b.get("missing_from_feed")
        justified={code:LIFECYCLE_RECEIPTS[(expected,name,code)]
                   for code in (missing or []) if (expected,name,code) in LIFECYCLE_RECEIPTS}
        unresolved=[code for code in (missing or []) if code not in justified]
        result[name]={"date":b.get("quote_date"),"valid_count":b.get("valid_count"),
                      "missing_from_feed":missing,"not_in_master":b.get("not_in_master"),
                      "justified_missing":justified,"unresolved_missing":unresolved}
        complete=complete and b.get("quote_date")==expected and isinstance(missing,list) and not unresolved and b.get("not_in_master")==[]
    return bool(complete),result

def decision(evidence, release):
    result={lane:{"missing":[k for k in keys if evidence.get(lane,{}).get(k) is not True]}
            for lane,keys in REQUIRED.items()}
    for v in result.values(): v["decision"]="BLOCKED" if v["missing"] else "PASS"
    missing=[k for k in RELEASE if release.get(k) is not True]
    return {"decision":"GO" if not missing and all(v["decision"]=="PASS" for v in result.values()) else "NO_GO",
            "lanes":result,"release_missing":missing}

def archived_daily(root,market,now):
    zone=TZ_TAIPEI if market=="tw" else TZ_NY
    expected=expected_latest_closed_bar_utc(market,"1d",now).astimezone(zone).date().isoformat()
    latest=json.loads((root/f"latest_{market}.json").read_bytes())
    manifest=json.loads((root/"manifest.json").read_bytes())["markets"][market]
    wanted={str(s["code"]):s for s in latest["stocks"]}
    n.require(len(wanted)==len(latest["stocks"]),"duplicate_universe")
    rows=[];seen=set();counts=Counter();reasons=Counter();watermark=""
    for i in range(32):
        part=json.loads((root/"charts"/market/f"s{i}.json").read_bytes())
        for code,chart in part.items():
            if code not in wanted:continue
            n.require(code not in seen,"duplicate_shard_symbol")
            seen.add(code)
            bars=chart.get("d1") or []
            ok,err=_validate_ohlcv_series(bars,market=market,tf="1d",expect_date_str=True,max_date_str=expected)
            depth=0
            if ok and bars:
                try:depth=daily_depth(market,bars)
                except (ValueError,TypeError,IndexError):depth=0
                if not depth:ok=False;err="invalid_session_date"
            if not ok or not bars:
                reasons[err or "missing_daily"]+=1
                counts["invalid_or_missing"]+=1
                good=[]
            else:
                good=bars
                counts["valid"]+=1
                stamp=bars[-1][0];watermark=max(watermark,stamp)
                counts["expected_day"]+=stamp==expected
                counts["contiguous_220"]+=depth>=220
                counts["expected_day_and_220"]+=stamp==expected and depth>=220
            rows.append({"symbol":code,"d1":good,"actual_last_date":good[-1][0] if good else None,
                         "contiguous_sessions":depth if good else 0,"input_sha256":n.digest(n.canonical(bars)),
                         "signal_eligible":False})
    n.require(seen==set(wanted),"missing_shard_symbol")
    n.require(watermark!="","no_valid_daily_series")
    denom=int(manifest.get("symbols_requested") or latest.get("official_eligible_count") or len(wanted))
    return rows,{"1d":watermark},{"source":"PUBLISHED_SNAPSHOT_REPLAY","expected_date":expected,
        "snapshot_date":latest.get("as_of_date"),"observed_max_date":watermark,
        "universe_requested":denom,"snapshot_symbols":len(wanted),
        "manifest_count_match":manifest.get("symbols_succeeded")==len(wanted),
        "counts":dict(counts),"invalid_reasons":dict(reasons),"eligible_coverage_pct":0,
        "verified":False,"source_authorized":False,"adjusted_history_verified":False,
        "volume_basis_verified":False,"signal_eligible":False,"schema":"daily-radar-v1"}

def stage(con,root,lane,rows,clocks,source):
    old=lanes.heads(con).get(lane)
    key=lanes.prepare(con,lane,rows,clocks,source)
    dest=lanes.export(con,root,key)
    lanes.activate(con,root,lane,key,old)
    return {"generation":key,"snapshot_parity":lanes.verify(con,dest,key)["lane"]==lane,
            "source":source,"actual_watermarks":clocks,"live_verified":False}

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data",type=Path,required=True)
    p.add_argument("--as-of",required=True)
    p.add_argument("--official-db",type=Path,required=True)
    p.add_argument("--official-snapshot",type=Path,required=True)
    p.add_argument("--out",type=Path,required=True)
    a=p.parse_args(argv)
    now=datetime.fromisoformat(a.as_of);n.require(now.tzinfo is not None,"timezone_required")
    a.out.mkdir(parents=True,exist_ok=True);db=a.out/"daily.sqlite3";root=a.out/"snapshots"
    result={"as_of":now.isoformat(),"scope":["tw1d","us1d"],"archive_only":True,"markets":{}}
    checks={}
    for market,lane in (("tw","tw1d"),("us","us1d")):
        try:
            rows,clocks,report=archived_daily(a.data,market,now)
            if market=="tw":
                raw=audit_candidate(a.official_db,a.official_snapshot)
                report["official_raw"]=raw
                rows,clocks,source=lanes.official_input(a.official_db,a.official_snapshot)
                official_manifest=json.loads((a.official_snapshot/"manifest.json").read_bytes())
                boards=official_manifest.get("metadata",{}).get("boards",{})
                complete,report["board_completeness"]=reconcile_board_coverage(boards,report["expected_date"])
                checks[lane]={"official_receipts":raw.get("raw_intake")=="PASS",
                              "expected_daily_watermark":clocks["1d"]==report["expected_date"],
                              "complete_boards":complete and raw.get("raw_intake")=="PASS" and raw.get("sqlite_shard_verified") is True}
            else:
                source="PUBLISHED_SNAPSHOT_REPLAY"
                checks[lane]={"expected_daily_watermark":clocks["1d"]==report["expected_date"]}
            con=lanes.open_db(db)
            try:report["private_snapshot"]=stage(con,root,lane,rows,clocks,source)
            finally:con.close()
            checks[lane]["sqlite_snapshot_parity"]=report["private_snapshot"]["snapshot_parity"]
            result["markets"][market]=report
        except Exception as e:result["markets"][market]={"error":str(e),"verified":False}
    result.update(decision(checks,{}))
    result["verified_checks"]=checks
    (a.out/"acceptance.json").write_bytes(n.canonical(result))
    print(json.dumps(result,indent=2,ensure_ascii=False))
    return 0 if result["decision"]=="GO" else 2

if __name__=="__main__":
    raise SystemExit(main())
