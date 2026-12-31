"""Cross-run private lane publication, failure and recovery counterexamples."""
import tempfile
import unittest
from pathlib import Path
from etl import equity_lane_store as s, official_nightly as n
from etl.equity_release_audit import audit_candidate

def row(symbol,value):
    return {"symbol":symbol,"close":value,"signal_eligible":False}

class CandidateLaneStore(unittest.TestCase):
    def test_independent_cross_run_cas_interruption_recovery(self):
        with tempfile.TemporaryDirectory() as d:
            db=Path(d)/"lanes.sqlite3";root=Path(d)/"snapshots"
            def prepared(c,lane,clocks,symbol,value):
                key=s.prepare(c,lane,[row(symbol,value)],clocks,"OFFICIAL_RAW_ARCHIVE" if lane=="tw1d" else "PUBLISHED_SNAPSHOT_REPLAY")
                s.export(c,root,key)
                return key
            clock={"1d":"2026-12-30"}
            h={"1h":"2026-12-30T05:30:00+00:00"}
            us={"1d":"2026-12-30","1h":"2026-12-30T21:00:00+00:00"}
            # A: only TW1D active, a second lane independently advances later.
            a=s.open_db(db);g=prepared(a,"tw1d",clock,"2330",100);s.activate(a,root,"tw1d",g,None);a.close()
            b=s.open_db(db);gh=prepared(b,"tw1h",h,"2330",99);s.activate(b,root,"tw1h",gh,None);b.close()
            c=s.open_db(db);gu=prepared(c,"us",us,"AAPL",88);s.activate(c,root,"us",gu,None)
            original=s.heads(c)
            # C: process interruption after durable prepare, before exporting/committing.
            nxt=s.prepare(c,"tw1d",[row("2330",101)],{"1d":"2026-12-31"},"OFFICIAL_RAW_ARCHIVE")
            c.close()
            # D: restart, active heads unaffected; recover prepared snapshot.
            x=s.open_db(db);self.assertEqual(s.heads(x),original)
            target=s.export(x,root,nxt);s.activate(x,root,"tw1d",nxt,g)
            self.assertEqual(s.heads(x),{**original,"tw1d":nxt})
            with self.assertRaisesRegex(ValueError,"CAS_CONFLICT"):
                s.activate(x,root,"tw1d",nxt,g)
            with self.assertRaisesRegex(ValueError,"WATERMARK_REGRESSION"):
                s.activate(x,root,"tw1d",g,nxt)
            # E: corrupt candidate cannot replace active US head or corrupt TW.
            new_us=prepared(x,"us",{"1d":"2026-12-31","1h":"2026-12-31T21:00:00+00:00"},"AAPL",89)
            (root/"us"/new_us/"s0.json").write_bytes(b"bad")
            with self.assertRaisesRegex(ValueError,"shard_hash_mismatch"):
                s.activate(x,root,"us",new_us,gu)
            self.assertEqual(s.heads(x),{**original,"tw1d":nxt})
            self.assertEqual(s.verify(x,target,nxt)["live_verified"],False)
            x.close()
            final=s.read_db(db)
            for lane,key in s.heads(final).items():s.verify(final,root/lane/key,key)
            final.close()
    def test_us_two_clocks_cannot_regress_and_archive_cannot_claim_signal(self):
        with tempfile.TemporaryDirectory() as d:
            c=s.open_db(Path(d)/"lane.sqlite3");root=Path(d)/"s"
            with self.assertRaisesRegex(ValueError,"archive_signal_forbidden"):
                s.prepare(c,"tw1d",[{"symbol":"A","signal_eligible":True}],{"1d":"2026-12-31"},"OFFICIAL_RAW_ARCHIVE")
            with self.assertRaisesRegex(ValueError,"invalid_lane_clocks"):
                s.prepare(c,"us",[row("A",1)],{"1d":"2026-12-31"},"PUBLISHED_SNAPSHOT_REPLAY")
            a=s.prepare(c,"us",[row("A",1)],{"1d":"2026-12-30","1h":"2026-12-30T21:00:00+00:00"},"PUBLISHED_SNAPSHOT_REPLAY")
            s.export(c,root,a);s.activate(c,root,"us",a,None)
            b=s.prepare(c,"us",[row("A",2)],{"1d":"2026-12-31","1h":"2026-12-29T21:00:00+00:00"},"PUBLISHED_SNAPSHOT_REPLAY")
            s.export(c,root,b)
            with self.assertRaisesRegex(ValueError,"WATERMARK_REGRESSION"):
                s.activate(c,root,"us",b,a)
            self.assertEqual(s.heads(c),{"us":a});c.close()

    def test_old_official_export_does_not_pass_as_current_head(self):
        with tempfile.TemporaryDirectory() as d:
            db=Path(d)/"official.sqlite3";root=Path(d)/"snapshots"
            c=n.open_store(db)
            old=n.commit_generation(c,"tw1d","2026-12-30",[{"symbol":"2330","trade_date":"2026-12-30"}],{},None)
            exported=n.export_generation(c,root,"tw1d")
            n.commit_generation(c,"tw1d","2026-12-31",[{"symbol":"2330","trade_date":"2026-12-31"}],{},old)
            c.close()
            with self.assertRaisesRegex(ValueError,"CANDIDATE_HEAD_MISMATCH"):
                audit_candidate(db,exported)
