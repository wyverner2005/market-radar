"""Synthetic counterexamples and process restart tests; not live market data."""
import copy
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from etl import official_nightly as n
from etl.merge_data_snapshot import reject_watermark_regression
from etl import verify_update_chain as verify

DAY="2026-12-31"

def bundle():
    tw=["證券代號","證券名稱","成交股數","成交金額","開盤價","最高價","最低價","收盤價"]
    tp=["代號","名稱","收盤","開盤","最高","最低","成交股數","成交金額(元)"]
    return {
      "twse":{"stat":"OK","date":"20261231","tables":[{"fields":tw,"data":[["1101","T","100","1000","10","11","9","10"]]},{"fields":["指數","收盤指數"],"data":[["發行量加權股價指數","100"]]}]},
      "tpex":{"stat":"ok","date":"20261231","tables":[{"title":"上櫃股票行情","fields":tp,"data":[["2201","P","20","19","21","18","200","4000"]]}]},
      "twse_master":[{"公司代號":"1101","出表日期":"1151230"}],
      "tpex_master":[{"SecuritiesCompanyCode":"2201","Date":"1151231"}],
      "taiex":{"stat":"OK","date":"20261231","fields":["日期","開盤指數","最高指數","最低指數","收盤指數"],"data":[["115/12/31","99","101","98","100"]]},
    }

class OfficialTests(unittest.TestCase):
    def setUp(self):
        self.patch=patch.dict(n.MIN_COUNTS,{"TWSE":1,"TPEX":1})
        self.patch.start()
        self.addCleanup(self.patch.stop)
    def test_positive(self):
        rows,boards=n.parse_bundle(bundle(),DAY)
        self.assertEqual(len(rows),3)
        self.assertEqual(rows[1]["volume"],200)
        self.assertEqual(rows[1]["price_basis"],"RAW_UNADJUSTED")
        self.assertNotIn("adj_close",rows[1])
        self.assertIsNone(rows[2]["volume"])
        self.assertEqual(boards["TWSE"]["master_date"],"2026-12-30")
    def test_mixed_or_stale(self):
        for key in ("twse","tpex","taiex"):
            with self.subTest(key=key):
                x=bundle();x[key]["date"]="20261230"
                with self.assertRaises(ValueError):n.parse_bundle(x,DAY)
    def test_entire_board_missing(self):
        x=bundle();x["tpex"]["tables"]=[]
        with self.assertRaises(ValueError):n.parse_bundle(x,DAY)
    def test_invalid_price_and_volume(self):
        for index,value in [(3,"NaN"),(2,"-1"),(7,"999"),(5,"8")]:
            x=bundle();x["twse"]["tables"][0]["data"][0][index]=value
            with self.assertRaises(ValueError):n.parse_bundle(x,DAY)
    def test_duplicate(self):
        x=bundle();x["tpex"]["tables"][0]["data"]*=2
        with self.assertRaisesRegex(ValueError,"duplicate_quote"):n.parse_bundle(x,DAY)
    def test_index_disagrees(self):
        x=bundle();x["taiex"]["data"][0][-1]="101"
        with self.assertRaisesRegex(ValueError,"MI_INDEX_close_mismatch"):n.parse_bundle(x,DAY)
    def test_unverified_master(self):
        x=bundle();x["twse_master"][0]["出表日期"]="1151224"
        with self.assertRaisesRegex(ValueError,"master_date"):n.parse_bundle(x,DAY)
    def test_replay_truncation(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            (p/"probes.json").write_text(json.dumps({k:{"url":u,"http":200,"exit":0} for k,u in n.urls(DAY).items()}))
            for k in n.urls(DAY):(p/(k+".json")).write_text("[")
            with self.assertRaises(json.JSONDecodeError):n.read_evidence(p,DAY)
    def test_abcde_durable_cas_and_recovery(self):
        # A bootstrap; B separate process restart; C stale writer; D interrupted transaction;
        # E peer independent update and verified regeneration after output loss.
        with tempfile.TemporaryDirectory() as d:
            p=Path(d); db=p/"test.sqlite"; rows,_=n.parse_bundle(bundle(),DAY)
            c=n.open_store(db)
            g=n.commit_generation(c,"tw1d",DAY,rows,{},None);c.close()
            c=n.open_store(db);self.assertEqual(c.execute("PRAGMA quick_check").fetchone()[0],"ok")
            self.assertEqual(c.execute("SELECT generation FROM head WHERE lane='tw1d'").fetchone()[0],g)
            with self.assertRaisesRegex(ValueError,"CAS_CONFLICT"):n.commit_generation(c,"tw1d",DAY,rows,{},None)
            old=[dict(r,trade_date="2026-12-30") for r in rows]
            with self.assertRaisesRegex(ValueError,"WATERMARK_REGRESSION"):n.commit_generation(c,"tw1d","2026-12-30",old,{},g)
            c.execute("BEGIN IMMEDIATE");c.execute("DELETE FROM head");c.close()
            c=n.open_store(db);self.assertEqual(c.execute("SELECT generation FROM head").fetchone()[0],g)
            for lane in ("tw1h","us"):
                n.commit_generation(c,lane,DAY,[dict(symbol=lane,trade_date=DAY)],{},None)
            out=n.export_generation(c,p/"out","tw1d")
            self.assertEqual(n.verify_export(c,out)["count"],3)
            self.assertEqual(c.execute("SELECT COUNT(*) FROM head").fetchone()[0],3)
            shard=out/"s0.json"; shard.write_bytes(b"[]x")
            with self.assertRaisesRegex(ValueError,"shard_hash_mismatch"):n.verify_export(c,out)
            import shutil;shutil.rmtree(out)
            self.assertEqual(n.verify_export(c,n.export_generation(c,p/"out","tw1d"))["generation"],g)
            c.close()
    def test_history_no_adjustment_invention(self):
        with tempfile.TemporaryDirectory() as d:
            c=n.open_store(Path(d)/"x.db");rows,_=n.parse_bundle(bundle(),DAY)
            earlier=[dict(r,trade_date="2026-12-30") for r in rows]
            n.commit_generation(c,"tw1d","2026-12-30",earlier,{},None)
            n.contiguous_history(c,rows,DAY)
            self.assertTrue(all(r["contiguous_raw_sessions"]==2 and not r["signal_eligible"] for r in rows))
            c.close()
    def test_market_watermark_not_rollback(self):
        with self.assertRaisesRegex(RuntimeError,"WATERMARK_REGRESSION"):
            reject_watermark_regression({"as_of_date":DAY},{"as_of_date":"2026-12-30"},"tw")
    def test_tw_us_independent_git_publish(self):
        # The existing publication entry point with two equity writers and no crypto files.
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);data=p/"site"/"data";data.mkdir(parents=True)
            (data/"manifest.json").write_text(json.dumps({"markets":{"tw":{"as_of_date":DAY},"us":{"as_of_date":"2026-12-30"}}}))
            for m in ("tw","us"):
                (data/f"latest_{m}.json").write_text(json.dumps({"stocks":[]}))
            result=verify._verify_isolated_data_live_and_http(data.parent,markets=["tw","us"])
            self.assertEqual(result["status"],"PASS",result)
            self.assertTrue(result["cross_market_isolation_ok"])
            self.assertNotIn("data/latest_crypto.json",result["http_endpoints"])

    def test_default_market_scope_no_crypto(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);p.mkdir(exist_ok=True)
            r=verify.run_verification(site_data_dir=p,db_path=p/"missing.db",run_git_chain=False)
            self.assertEqual(r["target_markets"],["tw","us"])
            self.assertNotIn("crypto_db",r["sqlite"])
            self.assertNotIn("crypto",r["manifest_fail_closed"])

if __name__=="__main__":unittest.main()
