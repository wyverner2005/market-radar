"""Synthetic counterexamples for candidate repair, no network."""
import json
import sqlite3
import threading
import unittest
from datetime import date, datetime, timezone
from unittest.mock import patch
from etl.equity_hourly import reconcile, contiguous_hourly_tail, session_opens
from etl.equity_daily_bridge import reference_chain, compare_seam
from etl.market_calendar import is_trading_day, prev_trading_day
from etl import fetchers
from etl.run_pipeline import _sync_1h_dynamic, _build_equity_timeframe_validation
from etl.equity_release_audit import evaluate_release, LANE_REQUIREMENTS, RELEASE_REQUIREMENTS

def epoch(s):
    return int(datetime.fromisoformat(s).timestamp())

def bar(t, price=100, volume=100):
    return [t,price,price,price,price,volume]

class HourlyRepair(unittest.TestCase):
    def test_tw_redundant_quote_no_fake_bar(self):
        a=epoch("2026-12-24T13:00:00+08:00")
        b=epoch("2026-12-24T13:30:00+08:00")
        source=[bar(a),bar(b,volume=0)]
        result,ev=reconcile("tw",source,datetime.fromisoformat("2026-12-24T14:00:00+08:00"),daily_closes={"2026-12-24":100})
        self.assertEqual(result,[bar(a)])
        self.assertEqual(ev["rejected"][0]["reason"],"redundant_close_observation")
        self.assertEqual(len(source),2)
    def test_conflicting_quote_and_nonzero_early_close(self):
        for market,day,opens,close in (
            ("tw","2026-12-24","13:00:00+08:00","13:30:00+08:00"),
            ("us","2026-12-24","12:30:00-05:00","13:00:00-05:00")):
            a=epoch(day+"T"+opens);b=epoch(day+"T"+close)
            for q in (bar(b,101,0),bar(b,100,100)):
                result,ev=reconcile(market,[bar(a),q],datetime.fromtimestamp(b+60,timezone.utc))
                self.assertEqual(result,[])
                self.assertEqual(ev["unresolved_sessions"],[day])
                self.assertEqual(len(ev["rejected"]),2)
    def test_duplicate_conflict_invalid_geometry_and_pending(self):
        a=epoch("2026-12-24T12:00:00+08:00")
        b=a+3600
        now=datetime.fromtimestamp(b+30,timezone.utc)
        clean,ev=reconcile("tw",[bar(a),bar(a),bar(b)],now)
        self.assertEqual(clean,[bar(a)])
        self.assertEqual(len(ev["pending"]),1)
        self.assertEqual(len(ev["rejected"]),1)
        clean,ev=reconcile("tw",[bar(a),bar(a,101)],now)
        self.assertEqual(clean,[])
        clean,ev=reconcile("tw",[[a,100,99,100,100,50]],now)
        self.assertEqual(clean,[])
    def test_missing_interval_not_history_and_july_closure(self):
        self.assertFalse(is_trading_day("tw",date(2026,7,10)))
        self.assertEqual(prev_trading_day("tw",date(2026,7,13)),date(2026,7,9))
        d=date(2026,12,24)
        opens=session_opens("us",d)
        self.assertEqual(len(opens),4)
        p=session_opens("us",prev_trading_day("us",d))
        self.assertEqual(contiguous_hourly_tail("us",[bar(p[-1]),bar(opens[0]),bar(opens[2]),bar(opens[3])]),2)
    def test_cache_reconciliation_retains_raw_does_not_refresh_timestamp(self):
        c=sqlite3.connect(":memory:")
        c.execute("CREATE TABLE ohlcv_1h_cache(symbol TEXT PRIMARY KEY,updated_at TEXT,tier TEXT,bars_json TEXT)")
        a=epoch("2026-12-24T13:00:00+08:00");b=a+1800
        raw=[bar(a),bar(b,volume=0)]
        c.execute("INSERT INTO ohlcv_1h_cache VALUES(?,?,?,?)",("2330.TW","old","P2",json.dumps(raw)))
        data={"2330.TW":{"bars":raw,"updated_at":"old","tier":"P2"}}
        result=_sync_1h_dynamic(c,[],{},data,max_seconds=0,market="tw")
        self.assertEqual(result["2330.TW"]["bars"],[bar(a)])
        self.assertEqual(result["2330.TW"]["updated_at"],"old")
        self.assertEqual(json.loads(c.execute("SELECT raw_json FROM equity_hourly_receipt").fetchone()[0]),raw)
        self.assertEqual(c.execute("SELECT updated_at FROM ohlcv_1h_cache").fetchone()[0],"old")
    def test_provider_denial_stops_same_and_next_batch(self):
        class Connection:
            def __init__(self,*args,**kwargs):pass
            def request(self,*args,**kwargs):calls.append(args)
            def getresponse(self):return self
            def read(self):return b"rate limit"
            def close(self):pass
            status=429
        calls=[]
        with patch.object(fetchers,"_YAHOO_ACCESS_STOP",threading.Event()),patch("etl.fetchers.http.client.HTTPSConnection",Connection):
            result,errors=fetchers.fetch_yahoo_batch(["A","B"],max_workers=1)
            self.assertFalse(result)
            self.assertEqual(errors["A"],"HTTP_429")
            self.assertEqual(errors["B"],"YAHOO_ACCESS_STOPPED")
            result,errors=fetchers.fetch_yahoo_batch(["C"],max_workers=1)
            self.assertEqual(errors["C"],"YAHOO_ACCESS_STOPPED")
            self.assertEqual(len(calls),1)

    def test_duplicate_history_cannot_count_as_structure(self):
        a=epoch("2026-12-24T13:00:00+08:00")
        result=_build_equity_timeframe_validation("tw",[{"bars_1h":[bar(a)]*55}],1,"2026-12-24",
            datetime.fromisoformat("2026-12-24T14:00:00+08:00"))
        h=result["by_timeframe"]["1h"]
        self.assertEqual(h["structure_scannable_symbols"],0)
        self.assertEqual(h["fresh_symbols"],0)
        self.assertEqual(h["tf_freshness_status"],"SOURCE_ERROR")

class ReleaseDecision(unittest.TestCase):
    def test_verified_gates_and_missing_are_independent(self):
        lanes={lane:{k:True for k in keys} for lane,keys in LANE_REQUIREMENTS.items()}
        checks={k:True for k in RELEASE_REQUIREMENTS}
        self.assertEqual(evaluate_release(lanes,checks)["decision"],"GO")
        lanes["tw1h"]["authorized_live_source"]=1
        result=evaluate_release(lanes,checks)
        self.assertEqual(result["decision"],"NO_GO")
        self.assertEqual(result["lanes"]["tw1d"]["decision"],"PASS")
        self.assertEqual(result["lanes"]["us"]["decision"],"PASS")
        self.assertEqual(result["lanes"]["tw1h"]["missing_checks"],["authorized_live_source"])
        self.assertEqual(evaluate_release({}, {})["decision"],"NO_GO")

class SeamRepair(unittest.TestCase):
    def test_price_seam_volume_not_assumed(self):
        a={"trade_date":"2026-12-24","board":"TWSE","symbol":"2330.TW","code":"2330",
           "open":100,"high":102,"low":99,"close":101,"volume":1000}
        self.assertEqual(compare_seam([["2026-12-24",100,102,99,101,999]],a),(True,False))
        b={**a,"trade_date":"2026-12-28","close":102}
        seq=[a,b]
        k=("TWSE","2330")
        refs={"2026-12-24":{},"2026-12-28":{k:{"reference":"101"}}}
        self.assertEqual(reference_chain(seq,refs),(True,None))
        refs["2026-12-28"][k]["reference"]="100"
        self.assertEqual(reference_chain(seq,refs)[0],False)
        refs["2026-12-28"][k]["reference"]=None
        self.assertEqual(reference_chain(seq,refs)[0],False)

if __name__=="__main__":
    unittest.main()
