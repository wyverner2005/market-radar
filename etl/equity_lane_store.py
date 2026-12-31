"""Private three-lane snapshot publisher. Never writes site/data or Git refs.

A preparation is durable but not visible through the lane head. Only a
SQLite-vs-shards verified generation can advance its own pointer with CAS.
This staging store does not establish market-data entitlement or live status.
"""
from __future__ import annotations
import argparse
import json
import os
import sqlite3
import tempfile
from datetime import date, datetime, timezone
from collections import Counter
from pathlib import Path
from . import official_nightly as n
from .equity_hourly import boundary, contiguous_hourly_tail
from .verify_update_chain import _validate_ohlcv_series

CLOCKS = {"tw1d": {"1d"}, "tw1h": {"1h"}, "us": {"1d","1h"}, "us1d": {"1d"}}
SCHEMA = "private-equity-lanes-v1"

def read_db(path):
    return sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True)

def open_db(path):
    con=sqlite3.connect(path,timeout=10,isolation_level=None)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=FULL")
    con.executescript("""
      CREATE TABLE IF NOT EXISTS lane_generation(
        generation TEXT PRIMARY KEY,lane TEXT NOT NULL,metadata TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS lane_row(
        generation TEXT NOT NULL, symbol TEXT NOT NULL,payload TEXT NOT NULL,
        PRIMARY KEY(generation,symbol));
      CREATE TABLE IF NOT EXISTS lane_head(
        lane TEXT PRIMARY KEY,generation TEXT NOT NULL);
    """)
    return con

def clocks_valid(lane, clocks):
    n.require(lane in CLOCKS and set(clocks)==CLOCKS[lane],"invalid_lane_clocks")
    for tf,value in clocks.items():
        n.require(isinstance(value,str),"missing_actual_watermark")
        if tf=="1d":
            n.require(date.fromisoformat(value).isoformat()==value,"invalid_daily_watermark")
        else:
            dt=datetime.fromisoformat(value)
            n.require(dt.tzinfo is not None and dt.utcoffset().total_seconds()==0
                      and dt.isoformat(timespec="seconds")==value,"invalid_hourly_watermark")

def prepare(con,lane,rows,clocks,source):
    clocks_valid(lane,clocks)
    rows=sorted(rows,key=lambda r:r["symbol"])
    n.require(bool(rows) and len({r["symbol"] for r in rows})==len(rows),"empty_or_duplicate_rows")
    # This adapter accepts only verified private archival inputs; a boolean in
    # a supplied file cannot upgrade it into an authorized live source.
    n.require(source==("OFFICIAL_RAW_ARCHIVE" if lane=="tw1d" else "PUBLISHED_SNAPSHOT_REPLAY"),"invalid_archive_source")
    n.require(all(r.get("signal_eligible") is False for r in rows),"archive_signal_forbidden")
    meta={"schema":SCHEMA,"lane":lane,"actual_watermarks":clocks,"source":source,
          "live_verified":False,"signal_eligible":False}
    key=n.digest(n.canonical([meta,rows]))
    con.execute("BEGIN IMMEDIATE")
    try:
        con.execute("INSERT OR IGNORE INTO lane_generation VALUES(?,?,?)",(key,lane,n.canonical(meta).decode()))
        con.executemany("INSERT OR IGNORE INTO lane_row VALUES(?,?,?)",
                        ((key,r["symbol"],n.canonical(r).decode()) for r in rows))
        n.require(load(con,key)==(meta,rows),"generation_storage_mismatch")
        con.commit()
    except BaseException:
        con.rollback()
        raise
    return key

def load(con,key):
    found=con.execute("SELECT lane,metadata FROM lane_generation WHERE generation=?",(key,)).fetchone()
    n.require(found is not None,"unknown_generation")
    meta=json.loads(found[1])
    n.require(meta["lane"]==found[0],"generation_lane_mismatch")
    rows=[json.loads(r[0]) for r in con.execute("SELECT payload FROM lane_row WHERE generation=? ORDER BY symbol",(key,))]
    n.require(n.digest(n.canonical([meta,rows]))==key,"generation_hash_mismatch")
    return meta,rows

def export(con,root,key):
    meta,rows=load(con,key)
    dest=Path(root)/meta["lane"]/key
    dest.parent.mkdir(parents=True,exist_ok=True)
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=dest.parent) as work:
            p=Path(work)/"prepared";p.mkdir()
            shards=[[] for _ in range(32)]
            for row in rows:
                shards[int(n.digest(row["symbol"].encode())[:8],16)%32].append(row)
            entries={}
            for i,shard in enumerate(shards):
                name=f"s{i}.json";raw=n.canonical(shard);(p/name).write_bytes(raw)
                entries[name]={"sha256":n.digest(raw),"count":len(shard)}
            (p/"manifest.json").write_bytes(n.canonical({"generation":key,"metadata":meta,"count":len(rows),"shards":entries}))
            try:os.rename(p,dest)
            except OSError:
                if not dest.is_dir():raise
    verify(con,dest,key)
    return dest

def verify(con,dest,key):
    m=json.loads((Path(dest)/"manifest.json").read_bytes())
    meta,rows=load(con,key)
    n.require(m["generation"]==key and m["metadata"]==meta and m["count"]==len(rows),"manifest_metadata_mismatch")
    n.require(set(m["shards"])=={f"s{i}.json" for i in range(32)},"missing_shards")
    actual=[]
    for name,info in m["shards"].items():
        raw=(Path(dest)/name).read_bytes()
        n.require(n.digest(raw)==info["sha256"],"shard_hash_mismatch")
        part=json.loads(raw)
        n.require(len(part)==info["count"],"shard_count_mismatch")
        actual.extend(part)
    n.require(sorted(actual,key=lambda r:r["symbol"])==rows,"sqlite_shard_mismatch")
    return meta

def heads(con):
    return dict(con.execute("SELECT lane,generation FROM lane_head"))

def activate(con,root,lane,key,expected):
    # No network and no long source/replay I/O while holding the write lock.
    dest=Path(root)/lane/key
    meta=verify(con,dest,key)
    n.require(meta["lane"]==lane,"wrong_lane")
    con.execute("BEGIN IMMEDIATE")
    try:
        old=heads(con).get(lane)
        n.require(old==expected,"CAS_CONFLICT")
        if old:
            old_metadata=con.execute("SELECT metadata FROM lane_generation WHERE generation=? AND lane=?",(old,lane)).fetchone()
            n.require(old_metadata is not None,"previous_head_missing")
            prior=json.loads(old_metadata[0])
            for tf,clock in prior["actual_watermarks"].items():
                n.require(meta["actual_watermarks"][tf]>=clock,"WATERMARK_REGRESSION")
        con.execute("INSERT INTO lane_head VALUES(?,?) ON CONFLICT(lane) DO UPDATE SET generation=excluded.generation",(lane,key))
        con.commit()
    except BaseException:
        con.rollback()
        raise

def official_input(db,snapshot):
    with read_db(db) as con:
        m=n.verify_export(con,snapshot)
        n.require(m["lane"]=="tw1d","wrong_official_lane")
        n.require(con.execute("SELECT watermark,generation FROM head WHERE lane='tw1d'").fetchone()==(m["watermark"],m["generation"]),"OFFICIAL_HEAD_MISMATCH")
        rows=[json.loads(r[0]) for r in con.execute("SELECT payload FROM raw_bar WHERE generation=? ORDER BY symbol",(m["generation"],))]
    return [{**r,"signal_eligible":False} for r in rows],{"1d":m["watermark"]},"OFFICIAL_RAW_ARCHIVE"

def replay_input(lane,db,source):
    market="tw" if lane=="tw1h" else "us"
    latest=json.loads((source/f"latest_{market}.json").read_bytes())
    codes=[str(s["code"]) for s in latest["stocks"]]
    n.require(len(codes)==len(set(codes)),"duplicate_universe")
    wanted=set(codes);charts={}
    for i in range(32):
        for code,chart in json.loads((source/"charts"/market/f"s{i}.json").read_bytes()).items():
            if code in wanted:
                n.require(code not in charts,"duplicate_chart")
                charts[code]=chart
    rows=[];latest_h=0;latest_d=""
    with read_db(db) as con:
        n.require(con.execute("PRAGMA quick_check").fetchone()[0]=="ok","replay_integrity")
        for code,digest,raw,clean,evidence in con.execute(
                "SELECT code,input_hash,raw,clean,evidence FROM replay WHERE market=? ORDER BY code",(market,)):
            n.require(code in wanted and code in charts,"unexpected_replay_symbol")
            original=json.loads(raw);bars=json.loads(clean);e=json.loads(evidence)
            n.require(n.digest(raw.encode())==digest and original==(charts[code].get("h1") or []),"replay_source_mismatch")
            n.require(len(original)==len(bars)+len(e["rejected"])+len(e["pending"]),"replay_count_mismatch")
            # Every clean observation must exist verbatim in the bound input,
            # rather than merely sharing a row count with it.
            # Archive compact list rows are the actual chart format.
            n.require(not (Counter(n.canonical(b) for b in bars)-Counter(n.canonical(b) for b in original)),"invented_replay_bar")
            ok,err=_validate_ohlcv_series(bars,market=market,tf="1h")
            n.require(ok,err)
            tail=contiguous_hourly_tail(market,bars)
            n.require(tail==e["contiguous_tail"],"replay_tail_mismatch")
            if bars:latest_h=max(latest_h,boundary(market,bars[-1][0]))
            row={"symbol":code,"h1":bars[-min(tail,180):] if tail else [],"input_sha256":digest,"signal_eligible":False}
            if market=="us":
                daily=charts[code].get("d1") or []
                ok,err=_validate_ohlcv_series(daily,market="us",tf="1d",expect_date_str=True,max_date_str=latest.get("as_of_date"))
                row["d1"]=daily if ok else []
                row["daily_error"]=None if ok else err
                if row["d1"]:latest_d=max(latest_d,row["d1"][-1][0])
            rows.append(row)
    n.require({r["symbol"] for r in rows}==wanted and latest_h>0,"missing_replay_inputs")
    clocks={"1h":datetime.fromtimestamp(latest_h,timezone.utc).isoformat(timespec="seconds")}
    if market=="us":clocks["1d"]=latest_d
    return rows,clocks,"PUBLISHED_SNAPSHOT_REPLAY"

def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--store",type=Path,required=True)
    p.add_argument("--snapshots",type=Path,required=True)
    p.add_argument("--lane",choices=("tw1d","tw1h","us"))
    p.add_argument("--input-db",type=Path)
    p.add_argument("--input-snapshot",type=Path)
    a=p.parse_args(argv)
    if a.lane:
        n.require(a.input_db and a.input_snapshot,"inputs_required")
        rows,clocks,source=official_input(a.input_db,a.input_snapshot) if a.lane=="tw1d" else replay_input(a.lane,a.input_db,a.input_snapshot)
        with open_db(a.store) as con:
            expected=heads(con).get(a.lane)
            key=prepare(con,a.lane,rows,clocks,source)
            export(con,a.snapshots,key)
            activate(con,a.snapshots,a.lane,key,expected)
            result={"lane":a.lane,"generation":key,"actual_watermarks":clocks,"rows":len(rows),"source":source,"live_verified":False,"signal_eligible":False}
    else:
        with read_db(a.store) as con:
            n.require(con.execute("PRAGMA quick_check").fetchone()[0]=="ok","store_integrity")
            result={lane:{"generation":key,"metadata":verify(con,a.snapshots/lane/key,key)} for lane,key in heads(con).items()}
    print(json.dumps(result,ensure_ascii=False,indent=2))
    return 0

if __name__=="__main__":
    raise SystemExit(main())
