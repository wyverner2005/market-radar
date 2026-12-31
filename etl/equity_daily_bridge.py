"""Verify the seam between archived TW daily charts and official raw sessions.
A clean reference-price chain is diagnostic proof of price continuity only.
No adjusted factors, adjusted histories, volume equivalence or RS are invented.
"""
from __future__ import annotations
import argparse
from collections import Counter
from datetime import date
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import re
import sqlite3
from . import official_history as history, official_nightly as n
from .equity_release_audit import daily_depth
from .market_calendar import prev_trading_day
from .verify_update_chain import _validate_ohlcv_series


def decimal(x):
    return Decimal(str(x).strip().replace(",",""))


def references(raw):
    out={}
    for board,key in (("TWSE","twse"),("TPEX","tpex")):
        table=next(t for t in raw[key]["tables"] if ("證券代號" in t.get("fields",[]) if board=="TWSE" else t.get("title")=="上櫃股票行情"))
        for values in table["data"]:
            row=dict(zip(table["fields"],values))
            code=str(row["證券代號" if board=="TWSE" else "代號"]).strip()
            if not n._is_tw_common_stock(code):
                continue
            # An ex-right/unknown sign, missing change or nonzero blank sign
            # is unresolved. Never assume zero change on missing data.
            try:
                if board=="TWSE":
                    sign=re.sub(r"<[^>]+>","",str(row["漲跌(+/-)"])).strip()
                    diff=decimal(row["漲跌價差"])
                    if not diff.is_finite() or diff<0 or sign not in ("+","-","") or (sign=="" and diff!=0):
                        raise ValueError("unknown_change")
                    change=-diff if sign=="-" else diff
                    close=decimal(row["收盤價"])
                    next_ref=None
                else:
                    change=decimal(row["漲跌"])
                    close=decimal(row["收盤"])
                    next_ref=decimal(row["次日 參考價"])
                if not close.is_finite() or not change.is_finite() or close-change<=0:
                    raise ValueError("unknown_reference")
                out[(board,code)]={"reference":str(close-change),
                    "next_reference":str(next_ref) if next_ref is not None and next_ref.is_finite() and next_ref>0 else None}
            except (InvalidOperation, ValueError, KeyError):
                out[(board,code)]={"reference":None,"next_reference":None}
    return out


def compare_seam(legacy, official):
    last=legacy[-1] if legacy else None
    if last is None or last[0]!=official["trade_date"]:
        return False,False
    # Both sources expose prices rounded to cents; exact rounding equivalence.
    price_match=all(decimal(last[i+1]).quantize(Decimal(".01"))==decimal(official[k]).quantize(Decimal(".01")) for i,k in enumerate(("open","high","low","close")))
    return price_match,decimal(last[5])==decimal(official["volume"])


def reference_chain(seq, refs):
    for prior,current in zip(seq,seq[1:]):
        if current["board"]!=prior["board"] or current["symbol"]!=prior["symbol"]:
            return False,"board_or_symbol_changed"
        if prev_trading_day("tw",date.fromisoformat(current["trade_date"])).isoformat()!=prior["trade_date"]:
            return False,"missing_session"
        key=(current["board"],current["code"])
        today=refs[current["trade_date"]].get(key,{})
        yesterday=refs[prior["trade_date"]].get(key,{})
        ref=today.get("reference")
        if ref is None or decimal(ref)!=decimal(prior["close"]):
            return False,"changed_or_unknown_reference"
        if current["board"]=="TPEX":
            nxt=yesterday.get("next_reference")
            if nxt is None or decimal(nxt)!=decimal(prior["close"]):
                return False,"changed_or_unknown_next_reference"
    return True,None


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data",type=Path,required=True)
    p.add_argument("--anchor",type=Path,required=True)
    p.add_argument("--anchor-date",required=True)
    p.add_argument("--base-date",required=True)
    p.add_argument("--base-receipts",type=Path,required=True)
    p.add_argument("--history-receipts",type=Path,required=True)
    p.add_argument("--out",type=Path,required=True)
    a=p.parse_args(argv)
    a.out.mkdir(parents=True,exist_ok=False)
    anchor,anchor_ev=n.read_evidence(a.anchor,a.anchor_date)
    current,boards=n.parse_bundle(anchor,a.anchor_date)
    byday={a.anchor_date:{(r["board"],r["code"]):r for r in current if r["board"]!="TAIEX"}}
    refs={a.anchor_date:references(anchor)}
    receipts={a.anchor_date:anchor_ev}
    d=date.fromisoformat(a.anchor_date)
    base=date.fromisoformat(a.base_date)
    n.require(base<d,"invalid_range")
    while d>base:
        d=prev_trading_day("tw",d)
        n.require(d>=base,"base_not_a_session")
        day=d.isoformat()
        raw,ev=history.read_day(a.base_receipts if d==base else a.history_receipts/day,day)
        rows,boards=history.parse_history(raw,anchor,day,a.anchor_date)
        byday[day]={(r["board"],r["code"]):r for r in rows if r["board"]!="TAIEX"}
        refs[day]=references(raw)
        receipts[day]=ev
    days=sorted(byday)
    latest=json.loads((a.data/"latest_tw.json").read_bytes())
    universe={str(s["code"]):s for s in latest["stocks"]}
    counts=Counter()
    reasons=Counter()
    con=sqlite3.connect(a.out/"bridge.sqlite3")
    try:
        con.execute("CREATE TABLE bridge(code TEXT PRIMARY KEY,board TEXT,legacy_json TEXT,official_json TEXT,evidence_json TEXT)")
        for i in range(32):
            charts=json.loads((a.data/"charts"/"tw"/f"s{i}.json").read_bytes())
            for code,obj in charts.items():
                st=universe.get(code)
                if st is None:continue
                board=str(st.get("exchange")).upper()
                key=(board,code)
                legacy=obj.get("d1") or []
                seq=[byday[day][key] for day in days if key in byday[day]]
                seam,volume=compare_seam(legacy,seq[0]) if seq and seq[0]["trade_date"]==a.base_date else (False,False)
                chain,reason=reference_chain(seq,refs) if len(seq)==len(days) and seam else (False,"missing_session_or_seam")
                valid,_=_validate_ohlcv_series(legacy,market="tw",tf="1d",expect_date_str=True,max_date_str=a.base_date)
                depth=daily_depth("tw",legacy) if valid else 0
                counts["symbols"]+=1
                counts["price_seam_exact_cent"]+=seam
                counts["volume_seam_exact"]+=volume
                counts["five_raw_sessions"]+=(len(seq)==len(days))
                counts["reference_chain_unchanged"]+=chain
                counts["seam_and_chain_and_legacy_220"]+=chain and depth>=220
                if reason:reasons[reason]+=1
                ev={"price_seam":seam,"volume_seam":volume,"reference_chain_unchanged":chain,
                    "legacy_history_valid":valid,"legacy_contiguous_sessions":depth,"reason":reason,"adjusted_provenance_verified":False,
                    "volume_basis_verified":False,"signal_eligible":False}
                con.execute("INSERT INTO bridge VALUES(?,?,?,?,?)",(code,board,n.canonical(legacy).decode(),n.canonical(seq).decode(),n.canonical(ev).decode()))
        n.require(counts["symbols"]==len(universe),"missing_legacy_symbol")
        con.commit()
        n.require(con.execute("PRAGMA quick_check").fetchone()[0]=="ok","sqlite_integrity")
    finally:con.close()
    report={"sessions":days,"counts":dict(counts),"blocked_reasons":dict(reasons),"receipts":receipts,
            "source":"LEGACY_CHART_AND_OFFICIAL_RAW","price_adjustment_verified":False,"signal_eligible":False,
            "note":"Price seam and unchanged reference-price evidence only; legacy rounded adjusted prices and official raw data kept separately."}
    (a.out/"report.json").write_bytes(n.canonical(report))
    print(json.dumps(report["counts"],indent=2))
    print(json.dumps(report["blocked_reasons"],indent=2))
    return 0

if __name__=="__main__":
    raise SystemExit(main())
