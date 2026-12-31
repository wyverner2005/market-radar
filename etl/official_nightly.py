"""V2.3.3 candidate: official raw TW 1D intake, no Yahoo/1H/network fallback.
Private staging only. Never writes site/data or production SQLite. A complete
generation is committed together with its per-lane pointer in SQLite; exported
files are immutable and can be regenerated after interruption.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sqlite3
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from .market_calendar import expected_latest_closed_bar_utc, daily_close_utc_iso, prev_trading_day
from .fetchers import _roc_to_iso, _is_tw_common_stock

LANES = ("tw1d", "tw1h", "us")
SCHEMA = "official-nightly-candidate-v1"
MIN_COUNTS = {"TWSE": 800, "TPEX": 700}
MISSING = {"", "--", "---", "----"}
TW_FIELDS = dict(code="證券代號", name="證券名稱", open="開盤價", high="最高價", low="最低價", close="收盤價", volume="成交股數", turnover="成交金額")
TP_FIELDS = dict(code="代號", name="名稱", open="開盤", high="最高", low="最低", close="收盤", volume="成交股數", turnover="成交金額(元)")


def canonical(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def digest(x):
    return hashlib.sha256(x).hexdigest()


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def number(x):
    s = str(x).strip().replace(",", "")
    require(s not in MISSING, "missing_numeric")
    n = float(s)
    require(math.isfinite(n), "nonfinite_numeric")
    return n


def price_valid(bar):
    o, h, l, c = (bar[k] for k in ("open", "high", "low", "close"))
    require(0 < l <= min(o, c) <= max(o, c) <= h, "invalid_ohlc")


def urls(day):
    compact = day.replace("-", "")
    slash = quote(day.replace("-", "/"), safe="")
    return {
        "twse": f"https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?date={compact}&type=ALLBUT0999&response=json",
        "tpex": f"https://www.tpex.org.tw/www/zh-tw/afterTrading/dailyQuotes?date={slash}&id=&response=json",
        "taiex": f"https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_HIST?date={compact}&response=json",
        "twse_master": "https://openapi.twse.com.tw/v1/opendata/t187ap03_L",
        "tpex_master": "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O",
    }


def fetch_once(day, dest):
    dest.mkdir(parents=True, exist_ok=False)
    evidence = {}
    for key, url in urls(day).items():
        try:
            with urlopen(Request(url, headers={"User-Agent": "MarketRadar/2.3.3", "Accept": "application/json"}), timeout=25) as res:
                raw = res.read(12_000_001)
                require(res.status == 200 and len(raw) <= 12_000_000, "bad_http_or_size")
                length = res.headers.get("Content-Length")
                require(length is None or int(length) == len(raw), "truncated_response")
            (dest / f"{key}.json").write_bytes(raw)
            evidence[key] = {"url": url, "http": 200, "exit": 0, "sha256": digest(raw), "bytes": len(raw)}
        except Exception as ex:
            evidence[key] = {"url": url, "http": getattr(ex, "code", None), "exit": 1, "error": str(ex)}
    (dest / "probes.json").write_bytes(canonical(evidence))


def read_evidence(path, day):
    evidence = json.loads((path / "probes.json").read_bytes())
    raw = {}
    for key, url in urls(day).items():
        e = evidence.get(key, {})
        require(e.get("url") == url and str(e.get("http")) == "200" and e.get("exit") == 0, f"{key}:HTTP_OR_TRANSPORT_FAILED")
        data = (path / f"{key}.json").read_bytes()
        require(not e.get("sha256") or digest(data) == e["sha256"], f"{key}:HASH_MISMATCH")
        e.update(sha256=digest(data), bytes=len(data))
        raw[key] = json.loads(data)
    return raw, evidence


def master_rows(payload, board, day):
    require(isinstance(payload, list), f"{board}:master_schema")
    codekey, datekey = ("公司代號", "出表日期") if board == "TWSE" else ("SecuritiesCompanyCode", "Date")
    codes, dates = set(), set()
    for row in payload:
        code = str(row[codekey]).strip()
        if not _is_tw_common_stock(code):
            continue
        require(code not in codes, f"{board}:duplicate_master:{code}")
        codes.add(code)
        dates.add(_roc_to_iso(row[datekey]))
    prior = prev_trading_day("tw", date.fromisoformat(day)).isoformat()
    require(len(dates) == 1 and dates <= {day, prior}, f"{board}:master_date:{sorted(dates)}")
    require(len(codes) >= MIN_COUNTS[board], f"{board}:master_too_small")
    return codes, next(iter(dates))


def table_rows(payload, board, day, master):
    require(str(payload.get("stat")).lower() == "ok" and _roc_to_iso(payload.get("date")) == day, f"{board}:quote_date_or_stat")
    names = TW_FIELDS if board == "TWSE" else TP_FIELDS
    tables = [t for t in payload["tables"] if set(names.values()) <= set(t.get("fields") or []) and (board == "TWSE" or t.get("title") == "上櫃股票行情")]
    require(len(tables) == 1, f"{board}:ambiguous_quote_table")
    t = tables[0]
    fields = t["fields"]
    require(len(fields) == len(set(fields)), f"{board}:duplicate_fields")
    rows, no_quote, seen = [], [], set()
    for row in t["data"]:
        require(len(row) == len(fields), f"{board}:row_width")
        r = dict(zip(fields, row))
        code = str(r[names["code"]]).strip()
        if not _is_tw_common_stock(code):
            continue
        require(code not in seen, f"{board}:duplicate_quote:{code}")
        seen.add(code)
        ohlc = [str(r[names[k]]).strip() for k in ("open", "high", "low", "close")]
        volume = number(r[names["volume"]])
        turnover = number(r[names["turnover"]])
        require(volume >= 0 and volume.is_integer() and turnover >= 0, f"{board}:invalid_volume:{code}")
        if all(x in MISSING for x in ohlc):
            no_quote.append(code)
            continue
        b = {k: number(r[names[k]]) for k in ("open", "high", "low", "close")}
        price_valid(b)
        require(volume > 0 and turnover > 0, f"{board}:zero_traded_bar:{code}")
        rows.append(dict(b, code=code, board=board, name=str(r[names["name"]]).strip(), trade_date=day, volume=int(volume), turnover=turnover, symbol=code+(".TW" if board=="TWSE" else ".TWO"), price_basis="RAW_UNADJUSTED"))
    missing = sorted(master - seen)
    unknown = sorted(seen - master)
    denominator = len(master | seen)
    coverage = len(rows) / denominator
    require(len(rows) >= MIN_COUNTS[board] and coverage >= .85, f"{board}:coverage_below_gate")
    return rows, {"quote_date": day, "raw_count": len(t["data"]), "master_count": len(master), "common_count": len(seen), "valid_count": len(rows), "coverage_pct": round(100*coverage, 4), "no_quote": sorted(no_quote), "missing_from_feed": missing, "not_in_master": unknown}


def index_rows(payload, twse, day, *, as_of=None):
    as_of = as_of or day
    require(day <= as_of, "TAIEX:requested_after_as_of")
    require(str(payload.get("stat")).lower() == "ok" and _roc_to_iso(payload.get("date")) == as_of, "TAIEX:date_or_stat")
    require(payload.get("fields") == ["日期", "開盤指數", "最高指數", "最低指數", "收盤指數"], "TAIEX:fields")
    result = {}
    for d, o, h, l, c in payload["data"]:
        d = _roc_to_iso(d)
        require(bool(d) and d not in result, "TAIEX:invalid_duplicate_date")
        if d > as_of:
            raise ValueError("TAIEX:future_row")
        b = dict(zip(("open", "high", "low", "close"), map(number, (o,h,l,c))))
        price_valid(b)
        result[d] = dict(b, symbol="^TWII", code="^TWII", board="TAIEX", name="TAIEX", trade_date=d, volume=None, turnover=None, price_basis="RAW_INDEX")
    require(day in result, "TAIEX:missing_expected")
    checks = [number(r[1]) for t in twse["tables"] if t.get("fields", [])[:2] == ["指數", "收盤指數"] for r in t["data"] if r[0] == "發行量加權股價指數"]
    require(checks == [result[day]["close"]], "TAIEX:MI_INDEX_close_mismatch")
    return result[day]


def parse_bundle(raw, day):
    rows, boards, master_sets = [], {}, {}
    for board, key in (("TWSE","twse"), ("TPEX","tpex")):
        master, md = master_rows(raw[key+"_master"], board, day)
        rr, report = table_rows(raw[key], board, day, master)
        report["master_date"] = md
        boards[board] = report
        master_sets[board] = master
        rows.extend(rr)
    require(not (master_sets["TWSE"] & master_sets["TPEX"]), "overlapping_board_masters")
    require(len({r["code"] for r in rows}) == len(rows), "overlapping_board_quotes")
    rows.append(index_rows(raw["taiex"], raw["twse"], day))
    return rows, boards


def open_store(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path, timeout=10, isolation_level=None)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=FULL")
    con.executescript("""
    CREATE TABLE IF NOT EXISTS generation(lane TEXT,watermark TEXT,generation TEXT PRIMARY KEY,metadata TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS raw_bar(generation TEXT, symbol TEXT, payload TEXT NOT NULL,PRIMARY KEY(generation,symbol));
    CREATE TABLE IF NOT EXISTS head(lane TEXT PRIMARY KEY,watermark TEXT NOT NULL,generation TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS historical_session(trade_date TEXT PRIMARY KEY,hash TEXT NOT NULL,metadata TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS historical_bar(trade_date TEXT,symbol TEXT,payload TEXT NOT NULL,PRIMARY KEY(trade_date,symbol));
    """)
    return con


def commit_generation(con, lane, watermark, rows, metadata, expected_head):
    require(lane in LANES, "invalid_lane")
    require(bool(rows) and len({r["symbol"] for r in rows}) == len(rows), "empty_or_duplicate_generation")
    require(all(r.get("trade_date") == watermark for r in rows), "mixed_generation_dates")
    rows = sorted(rows, key=lambda r:r["symbol"])
    generation = digest(canonical([lane, watermark, rows, metadata]))
    con.execute("BEGIN IMMEDIATE")
    try:
        old = con.execute("SELECT watermark,generation FROM head WHERE lane=?", (lane,)).fetchone()
        require((old[1] if old else None) == expected_head, "CAS_CONFLICT")
        require(not old or watermark >= old[0], "WATERMARK_REGRESSION")
        con.execute("INSERT OR IGNORE INTO generation VALUES(?,?,?,?)", (lane,watermark,generation,canonical(metadata).decode()))
        con.executemany("INSERT OR IGNORE INTO raw_bar VALUES(?,?,?)", ((generation,r["symbol"],canonical(r).decode()) for r in rows))
        con.execute("INSERT INTO head VALUES(?,?,?) ON CONFLICT(lane) DO UPDATE SET watermark=excluded.watermark,generation=excluded.generation",(lane,watermark,generation))
        con.commit()
    except BaseException:
        con.rollback()
        raise
    return generation


def export_generation(con, root, lane):
    # SQLite is source of truth; read the lane pointer and immutable generation in one read transaction.
    con.execute("BEGIN")
    try:
        watermark, generation = con.execute("SELECT watermark,generation FROM head WHERE lane=?", (lane,)).fetchone()
        metadata = json.loads(con.execute("SELECT metadata FROM generation WHERE generation=?", (generation,)).fetchone()[0])
        rows = [json.loads(r[0]) for r in con.execute("SELECT payload FROM raw_bar WHERE generation=? ORDER BY symbol", (generation,))]
        require(digest(canonical([lane,watermark,rows,metadata])) == generation, "SQLITE_GENERATION_HASH_MISMATCH")
        con.commit()
    except BaseException:
        con.rollback()
        raise
    directory = root / lane / generation
    directory.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=directory.parent) as tmp:
        stage = Path(tmp) / "snapshot"
        stage.mkdir()
        shards = [[] for _ in range(32)]
        for r in rows:
            shards[int(digest(r["symbol"].encode())[:8],16)%32].append(r)
        files = {}
        for i, values in enumerate(shards):
            name = f"s{i}.json"
            data = canonical(values)
            (stage/name).write_bytes(data)
            files[name] = {"sha256":digest(data),"count":len(values)}
        manifest = dict(schema=SCHEMA,lane=lane,watermark=watermark,generation=generation,count=len(rows),shards=files,metadata=metadata)
        (stage/"manifest.json").write_bytes(canonical(manifest))
        if not directory.exists():
            os.rename(stage,directory)
        verify_export(con, directory)
    return directory


def verify_export(con, directory):
    m = json.loads((directory/"manifest.json").read_bytes())
    require(m["schema"] == SCHEMA and set(m["shards"]) == {f"s{i}.json" for i in range(32)}, "manifest_invalid")
    rows = []
    for name, expected in m["shards"].items():
        raw = (directory/name).read_bytes()
        require(digest(raw)==expected["sha256"],"shard_hash_mismatch")
        part = json.loads(raw)
        require(len(part)==expected["count"],"shard_count_mismatch")
        rows.extend(part)
    rows.sort(key=lambda r:r["symbol"])
    require(len(rows)==m["count"] and digest(canonical([m["lane"],m["watermark"],rows,m["metadata"]]))==m["generation"],"manifest_generation_mismatch")
    dbrows = [json.loads(r[0]) for r in con.execute("SELECT payload FROM raw_bar WHERE generation=? ORDER BY symbol",(m["generation"],))]
    dbgen = con.execute("SELECT lane,watermark,metadata FROM generation WHERE generation=?",(m["generation"],)).fetchone()
    require(dbrows==rows and dbgen==(m["lane"],m["watermark"],canonical(m["metadata"]).decode()),"sqlite_shard_mismatch")
    return m


def contiguous_history(con, rows, day, limit=220):
    """Per-symbol raw coverage only. Historical adjustment is intentionally not inferred."""
    prior = {}
    for symbol, watermark in con.execute(
        "SELECT DISTINCT r.symbol,g.watermark FROM raw_bar r JOIN generation g ON g.generation=r.generation WHERE lane='tw1d' AND watermark < ?", (day,)
    ):
        prior.setdefault(symbol,set()).add(watermark)
    # Fail closed if an archived session was corrupted, before counting it as coverage.
    from .official_history import verify_session
    for watermark, in con.execute("SELECT trade_date FROM historical_session WHERE trade_date < ?", (day,)):
        verify_session(con, watermark)
    for symbol, watermark in con.execute("SELECT b.symbol,b.trade_date FROM historical_bar b JOIN historical_session s ON b.trade_date=s.trade_date WHERE b.trade_date < ?", (day,)):
        prior.setdefault(symbol,set()).add(watermark)
    sessions = []
    d = date.fromisoformat(day)
    for _ in range(limit-1):
        d = prev_trading_day("tw",d)
        sessions.append(d.isoformat())
    for row in rows:
        count = 1
        for d in sessions:
            if d not in prior.get(row["symbol"],set()):
                break
            count += 1
        row["contiguous_raw_sessions"] = count
        row["fresh_as_of"] = day
        row["adjusted_history_verified"] = False
        row["signal_eligible"] = False
    return {str(n):sum(r["contiguous_raw_sessions"]>=n for r in rows if r["board"]!="TAIEX") for n in (25,52,220)}


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date", required=True)
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--replay", type=Path, help="Existing raw response files; not a new live request")
    p.add_argument("--daily-radar", action="store_true", help="Daily-only website candidate; legacy hourly gates not required")
    args=p.parse_args(argv)
    expected=expected_latest_closed_bar_utc("tw","1d").astimezone(ZoneInfo("Asia/Taipei")).date().isoformat()
    args.root.mkdir(parents=True,exist_ok=True)
    report={"expected_closed_trade_date":expected,"requested":args.date,"mode":"REPLAY" if args.replay else "LIVE","publish":"NO_GO","production_mutation":False}
    try:
        require(args.date==expected,"requested_not_expected_closed_session")
        source=args.replay or args.root/("raw-"+datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f"))
        if not args.replay:
            fetch_once(args.date,source)
        raw,evidence=read_evidence(source,args.date)
        rows,boards=parse_bundle(raw,args.date)
        report.update(boards=boards,taiex=rows[-1],evidence=evidence,raw_rows=len(rows)-1,
                      raw_intake="PASS",tw1d_watermark=daily_close_utc_iso("tw",args.date),
                      # No fabricated adjusted OHLC or synthetic history; independent 1H source not authorised.
                      adjusted_history="UNVERIFIED",history_sufficient_symbols=0,signal_eligible_symbols=0,
                      tw1h_status="SOURCE_ERROR",tw1h_watermark=None,
                      blockers=["adjusted_history_and_contiguous_coverage_unverified","missing_1h_authorized_source"])
        if args.daily_radar:
            report.pop("tw1h_status",None)
            report.pop("tw1h_watermark",None)
            report["blockers"]=[b for b in report["blockers"] if b!="missing_1h_authorized_source"]
            report["scope"]="equity_daily_only"
        if any(b["missing_from_feed"] or b["not_in_master"] for b in boards.values()):
            report["blockers"].append("master_quote_differences_unreconciled")
        with open_store(args.root/"candidate.sqlite3") as con:
            report["contiguous_raw_history_counts"] = contiguous_history(con, rows, args.date)
            old=con.execute("SELECT generation FROM head WHERE lane='tw1d'").fetchone()
            gen=commit_generation(con,"tw1d",args.date,rows,report,old[0] if old else None)
            out=export_generation(con,args.root/"snapshots","tw1d")
            report.update(generation=gen,verified_snapshot=str(out),sqlite_shard_parity="PASS")
    except Exception as ex:
        report.update(raw_intake="FAIL",error=str(ex))
    (args.root/"acceptance.json").write_bytes(canonical(report))
    print(json.dumps(report,ensure_ascii=False,indent=2))
    return 2  # always no production GO for this candidate until history/publish gates integrated


if __name__=="__main__":
    raise SystemExit(main())
