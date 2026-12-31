"""Repair archived equity chart inputs into an isolated SQLite replay store.
The stored observations are real archived payloads, never a fresh live run.
Neither existing files nor official-nightly heads nor production are changed.
"""
from __future__ import annotations
import argparse
import json
import sqlite3
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from . import official_nightly as n, official_history as history
from .equity_hourly import reconcile, boundary
from .market_calendar import expected_latest_closed_bar_utc
from .verify_update_chain import _validate_ohlcv_series


def repair_market(root, market, now, db, official_closes=None):
    latest=json.loads((root/f"latest_{market}.json").read_bytes())
    codes={str(s["code"]) for s in latest["stocks"]}
    expected=int(expected_latest_closed_bar_utc(market,"1h",now).timestamp())
    counts=Counter()
    reasons=Counter()
    digest_parts=[]
    con=sqlite3.connect(db)
    try:
        con.execute("PRAGMA synchronous=FULL")
        con.execute("CREATE TABLE IF NOT EXISTS replay(market TEXT,code TEXT,input_hash TEXT,raw TEXT,clean TEXT,evidence TEXT,PRIMARY KEY(market,code))")
        con.execute("BEGIN IMMEDIATE")
        for i in range(32):
            p=root/"charts"/market/f"s{i}.json"
            data=p.read_bytes()
            digest_parts.append(n.digest(data))
            for code,obj in json.loads(data).items():
                if code not in codes:
                    continue
                original=obj.get("h1") or []
                clean,ev=reconcile(market,original,now,daily_closes=(official_closes or {}).get(code))
                counts["symbols"]+=1
                counts["input_bars"]+=len(original)
                counts["clean_bars"]+=len(clean)
                counts["pending_bars"]+=len(ev["pending"])
                counts["rejected_bars"]+=len(ev["rejected"])
                if ev["unresolved_sessions"] or ev["fatal"]:
                    counts["symbols_with_unresolved_session"]+=1
                counts["official_close_conflicts"]+=len(ev["official_close_conflicts"])
                for e in ev["rejected"]:
                    reasons[e["reason"]]+=1
                assert len(original)==len(clean)+len(ev["rejected"])+len(ev["pending"])
                if clean:
                    ok,err=_validate_ohlcv_series(clean,market=market,tf="1h",max_close_ms=expected*1000)
                    n.require(ok,err)
                    counts["valid_nonempty"]+=1
                    if ev["contiguous_tail"]>=52:
                        counts["contiguous_52"]+=1
                    if boundary(market,clean[-1][0])==expected:
                        counts["boundary_fresh"]+=1
                        if ev["contiguous_tail"]>=52:
                            counts["boundary_fresh_contiguous_52"]+=1
                else:
                    counts["empty"]+=1
                raw=n.canonical(original).decode()
                row=(market,code,n.digest(raw.encode()),raw,n.canonical(clean).decode(),n.canonical(ev).decode())
                con.execute("INSERT INTO replay VALUES(?,?,?,?,?,?)",row)
        n.require(counts["symbols"]==len(codes),"missing_shard_symbols")
        con.commit()
        n.require(con.execute("PRAGMA quick_check").fetchone()[0]=="ok","sqlite_quick_check")
        for ih,raw,clean,evidence in con.execute("SELECT input_hash,raw,clean,evidence FROM replay WHERE market=?",(market,)):
            n.require(n.digest(raw.encode())==ih,"input_hash_mismatch")
            e=json.loads(evidence)
            n.require(len(json.loads(raw))==len(json.loads(clean))+len(e["rejected"])+len(e["pending"]),"replay_count_mismatch")
    except BaseException:
        con.rollback()
        raise
    finally:
        con.close()
    return {"market":market,"counts":dict(counts),"rejection_reasons":dict(reasons),
            "expected_close_utc":datetime.fromtimestamp(expected,timezone.utc).isoformat(),
            "input_shards_sha256":digest_parts,"official_close_crosscheck":bool(official_closes),
            "source":"ARCHIVED_SNAPSHOT_REPLAY","signal_eligible":False,"live_verified":False}


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data",type=Path,required=True)
    p.add_argument("--as-of",required=True)
    p.add_argument("--market",choices=("tw","us","all"),default="all")
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--tw-official-receipts",type=Path)
    p.add_argument("--tw-anchor",type=Path)
    p.add_argument("--tw-anchor-date")
    p.add_argument("--tw-close-date")
    a=p.parse_args(argv)
    now=datetime.fromisoformat(a.as_of)
    n.require(now.tzinfo is not None,"timezone_required")
    a.out.mkdir(exist_ok=False,parents=True)
    closes=None
    if any((a.tw_official_receipts,a.tw_anchor,a.tw_anchor_date,a.tw_close_date)):
        n.require(all((a.tw_official_receipts,a.tw_anchor,a.tw_anchor_date,a.tw_close_date)), "all_official_receipt_args_required")
        anchor,ae=n.read_evidence(a.tw_anchor,a.tw_anchor_date)
        raw,ev=history.read_day(a.tw_official_receipts,a.tw_close_date)
        rows,_=history.parse_history(raw,anchor,a.tw_close_date,a.tw_anchor_date)
        closes={r["code"]:{a.tw_close_date:r["close"]} for r in rows if r["board"]!="TAIEX"}
    report={}
    for m in ("tw","us") if a.market=="all" else (a.market,):
        try:
            report[m]=repair_market(a.data,m,now,a.out/f"{m}-hourly.sqlite3",closes if m=="tw" else None)
            if m=="tw" and closes is not None:
                report[m]["official_close_receipts"]=ev
        except Exception as e:
            report[m]={"error":str(e),"live_verified":False,"signal_eligible":False}
    (a.out/"report.json").write_bytes(n.canonical(report))
    print(json.dumps(report,indent=2))
    return 2 if any("error" in v for v in report.values()) else 0

if __name__=="__main__":
    raise SystemExit(main())
