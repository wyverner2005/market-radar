import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from etl import official_nightly as n, official_history as h
from test_sol_official_nightly import bundle, DAY

EARLIER="2026-12-30"

def history_bundle():
    a=bundle()
    a["taiex"]["data"].insert(0,["115/12/30","99","101","98","100"])
    r={k:json.loads(json.dumps(a[k])) for k in ("twse","tpex")}
    for v in r.values():v["date"]="20261230"
    return r,a

class RawHistoryTests(unittest.TestCase):
    def setUp(self):
        p=patch.dict(n.MIN_COUNTS,{"TWSE":1,"TPEX":1});p.start();self.addCleanup(p.stop)
    def test_exact_date_later_master_not_historical_membership(self):
        r,a=history_bundle()
        rows,boards=h.parse_history(r,a,EARLIER,DAY)
        self.assertEqual(len(rows),3)
        self.assertTrue(all(v["historical_membership_verified"] is False for v in boards.values()))
        self.assertTrue(all(x["trade_date"]==EARLIER for x in rows))
        self.assertEqual(rows[-1]["close"],100)
    def test_reject_wrong_date_missing_board_wrong_index(self):
        for bad in ("date","board","index","future"):
            r,a=history_bundle()
            if bad=="date":r["tpex"]["date"]="20261231"
            if bad=="board":r["tpex"]["tables"]=[]
            if bad=="index":a["taiex"]["data"][0][-1]="99"
            if bad=="future":a["taiex"]["data"].append(["116/01/01","99","101","98","100"])
            with self.subTest(bad=bad),self.assertRaises(ValueError):h.parse_history(r,a,EARLIER,DAY)
    def test_archive_idempotency_conflict_corruption_and_head(self):
        r,a=history_bundle();rows,_=h.parse_history(r,a,EARLIER,DAY)
        with tempfile.TemporaryDirectory() as d:
            db=Path(d)/"x.db";c=n.open_store(db)
            current,_=n.parse_bundle(bundle(),DAY)
            g=n.commit_generation(c,"tw1d",DAY,current,{},None)
            hash1=h.archive_session(c,EARLIER,rows,{});c.close()
            c=n.open_store(db)
            self.assertEqual(h.archive_session(c,EARLIER,rows,{}),hash1)
            with self.assertRaisesRegex(ValueError,"ARCHIVE_CONFLICT"):h.archive_session(c,EARLIER,rows,{"different":True})
            self.assertEqual(c.execute("SELECT generation FROM head WHERE lane='tw1d'").fetchone()[0],g)
            n.contiguous_history(c,current,DAY)
            self.assertTrue(all(x["contiguous_raw_sessions"]==2 and not x["signal_eligible"] for x in current))
            c.execute("UPDATE historical_bar SET payload='{}'")
            with self.assertRaisesRegex(ValueError,"ARCHIVE_HASH_MISMATCH"):n.contiguous_history(c,current,DAY)
            c.close()
    def test_receipt_hash(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            for k in ("twse","tpex"):
                b=b"{}";(p/(k+".json")).write_bytes(b)
                (p/(k+".receipt.json")).write_text(json.dumps({"url":n.urls(EARLIER)[k],"http":200,"exit":0,"bytes":len(b),"sha256":"incorrect"}))
            with self.assertRaisesRegex(ValueError,"receipt_mismatch"):h.read_day(p,EARLIER)
if __name__=="__main__":unittest.main()
