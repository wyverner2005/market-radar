"""Archive dated exchange raw observations, never mutate a market head or publish.
A later official master is only a coverage reference (not point-in-time membership).
The later monthly TAIEX receipt is allowed only for same-month, dated observations
whose close agrees with the independent MI_INDEX report.
"""
from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path
from urllib.request import Request, urlopen
from . import official_nightly as n


def validate_date(day, anchor_day):
    n.require(date.fromisoformat(day).isoformat() == day and date.fromisoformat(anchor_day).isoformat() == anchor_day and day < anchor_day and day[:7] == anchor_day[:7], "historical_date_out_of_range")


def parse_history(raw, anchor, day, anchor_day):
    validate_date(day, anchor_day)
    rows, boards, masters = [], {}, []
    for board,key in (("TWSE","twse"),("TPEX","tpex")):
        master, md = n.master_rows(anchor[key+"_master"], board, anchor_day)
        rr, report = n.table_rows(raw[key], board, day, master)
        report.update(master_reference_date=md, historical_membership_verified=False)
        boards[board] = report
        rows.extend(rr)
        masters.append(master)
    n.require(not masters[0] & masters[1], "overlapping_reference_masters")
    n.require(len({r["code"] for r in rows}) == len(rows), "overlapping_board_quotes")
    rows.append(n.index_rows(anchor["taiex"], raw["twse"], day, as_of=anchor_day))
    return rows, boards


def fetch_day(path, day):
    """One request per dated board. Never overwrite evidence or retry."""
    path.mkdir(parents=True, exist_ok=False)
    for key in ("twse", "tpex"):
        url = n.urls(day)[key]
        try:
            with urlopen(Request(url, headers={"User-Agent":"MarketRadar/2.3.3","Accept":"application/json"}), timeout=25) as response:
                data = response.read(12_000_001)
                size = response.headers.get("Content-Length")
                n.require(response.status == 200 and len(data) <= 12_000_000 and (size is None or int(size) == len(data)), "bad_http_or_size")
            (path/(key+".json")).write_bytes(data)
            receipt = {"url":url,"http":200,"exit":0,"bytes":len(data),"sha256":n.digest(data)}
        except Exception as e:
            receipt = {"url":url,"http":getattr(e,"code",None),"exit":1,"error":str(e)}
        (path/(key+".receipt.json")).write_bytes(n.canonical(receipt))


def read_day(path, day):
    raw, evidence = {}, {}
    for key in ("twse","tpex"):
        receipt = json.loads((path/(key+".receipt.json")).read_bytes())
        data = (path/(key+".json")).read_bytes()
        n.require(receipt.get("url") == n.urls(day)[key] and receipt.get("http") == 200 and receipt.get("exit") == 0, key+":transport")
        n.require(receipt.get("bytes") == len(data) and receipt.get("sha256") == n.digest(data), key+":receipt_mismatch")
        raw[key] = json.loads(data)
        evidence[key] = receipt
    return raw, evidence


def verify_session(con, day):
    stored = con.execute("SELECT hash,metadata FROM historical_session WHERE trade_date=?", (day,)).fetchone()
    n.require(stored is not None, "ARCHIVE_MISSING")
    rows = []
    for symbol,payload in con.execute("SELECT symbol,payload FROM historical_bar WHERE trade_date=? ORDER BY symbol", (day,)):
        row = json.loads(payload)
        n.require(row.get("symbol") == symbol and row.get("trade_date") == day, "ARCHIVE_HASH_MISMATCH")
        rows.append(row)
    n.require(n.digest(n.canonical([day, rows, json.loads(stored[1])])) == stored[0], "ARCHIVE_HASH_MISMATCH")
    return stored[0]


def archive_session(con, day, rows, metadata):
    rows = sorted(rows, key=lambda r:r["symbol"])
    n.require(bool(rows) and len({r["symbol"] for r in rows}) == len(rows), "empty_or_duplicate_archive")
    n.require(all(r["trade_date"] == day and r["price_basis"] in ("RAW_UNADJUSTED","RAW_INDEX") for r in rows), "archive_basis_or_date")
    h = n.digest(n.canonical([day,rows,metadata]))
    con.execute("BEGIN IMMEDIATE")
    try:
        old = con.execute("SELECT hash FROM historical_session WHERE trade_date=?", (day,)).fetchone()
        if old:
            n.require(old[0] == h, "ARCHIVE_CONFLICT")
        else:
            con.execute("INSERT INTO historical_session VALUES(?,?,?)", (day,h,n.canonical(metadata).decode()))
            con.executemany("INSERT INTO historical_bar VALUES(?,?,?)", ((day,r["symbol"],n.canonical(r).decode()) for r in rows))
        n.require(verify_session(con,day) == h, "archive_parity")
        con.commit()
    except BaseException:
        con.rollback()
        raise
    return h


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--anchor",required=True,type=Path)
    p.add_argument("--anchor-date",required=True)
    p.add_argument("--receipts",required=True,type=Path)
    p.add_argument("--fetch",action="store_true",help="Fetch only requested dated equity quotes once into new receipt directories")
    p.add_argument("--db",required=True,type=Path)
    p.add_argument("--dates",required=True,nargs="+")
    p.add_argument("--report",required=True,type=Path)
    a=p.parse_args(argv)
    anchor, ae=n.read_evidence(a.anchor,a.anchor_date)
    n.parse_bundle(anchor,a.anchor_date)
    report={"anchor_date":a.anchor_date,"price_basis":"RAW_UNADJUSTED","publish":"NO_GO","historical_membership_verified":False,"adjusted_history_verified":False,"signal_eligible":False,"sessions":{}}
    con=n.open_store(a.db)
    try:
        for day in sorted(set(a.dates)):
            try:
                validate_date(day, a.anchor_date)
                if a.fetch:
                    fetch_day(a.receipts/day,day)
                raw, evidence=read_day(a.receipts/day,day)
                rows,boards=parse_history(raw,anchor,day,a.anchor_date)
                metadata={"boards":boards,"evidence":evidence,"anchor_date":a.anchor_date,"anchor_evidence":{k:ae[k] for k in ("taiex","twse_master","tpex_master")},"signal_eligible":False}
                h=archive_session(con,day,rows,metadata)
                report["sessions"][day]={"status":"RAW_ARCHIVED","count":len(rows)-1,"boards":boards,"taiex":rows[-1]["close"],"hash":h}
            except Exception as e:
                report["sessions"][day]={"status":"REJECTED","error":str(e)}
        for day, in con.execute("SELECT trade_date FROM historical_session"):
            verify_session(con,day)
        current=[json.loads(r[0]) for r in con.execute("SELECT payload FROM raw_bar WHERE generation=(SELECT generation FROM head WHERE lane='tw1d')")]
        if current:
            n.contiguous_history(con,current,current[0]["trade_date"])
            report["current_raw_coverage"]={str(i):sum(r["contiguous_raw_sessions"]>=i for r in current if r["board"]!="TAIEX") for i in (2,3,4,25,52,220)}
        report["sqlite_integrity"]=con.execute("PRAGMA quick_check").fetchone()[0]
    finally:
        con.close()
    a.report.write_bytes(n.canonical(report))
    print(json.dumps(report,ensure_ascii=False,indent=2))
    return 2  # historical raw archival is not a publish GO


if __name__ == "__main__":
    raise SystemExit(main())
