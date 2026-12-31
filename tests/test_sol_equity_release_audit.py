"""Local synthetic counterexamples, never live proof."""
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from etl.equity_release_audit import audit_market, daily_depth

class ReleaseAuditTests(unittest.TestCase):
    def test_tw_gap_and_holiday(self):
        def bar(d): return [d,10,11,9,10,100]
        self.assertEqual(daily_depth("tw",[bar("2026-12-24"),bar("2026-12-28"),bar("2026-12-29")]),3)
        self.assertEqual(daily_depth("tw",[bar("2026-12-24"),bar("2026-12-29")]),1)
        self.assertEqual(daily_depth("tw",[bar("2026-12-25")]),0)

    def test_manifest_fresh_cannot_hide_stale_and_invalid(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            directory=root/"charts"/"tw"
            directory.mkdir(parents=True)
            t=int(datetime.fromisoformat("2026-12-31T13:30:00+08:00").timestamp())
            now=datetime.fromisoformat("2026-12-31T20:00:00+08:00")
            rows={"a":{"d1":[["2026-12-24",10,11,9,10,100]],"h1":[[t,10,10,10,10,0]]}}
            for i in range(32):(directory/f"s{i}.json").write_text(json.dumps(rows if i==0 else {}))
            (root/"manifest.json").write_text(json.dumps({"markets":{"tw":{"as_of_date":"2026-12-31","symbols_succeeded":1}}}))
            (root/"latest_tw.json").write_text(json.dumps({"as_of_date":"2026-12-31","stocks":[{"code":"a","has_1h":True}]}))
            result=audit_market(root,"tw",now)
            self.assertEqual(result["series"]["1d_stale"],1)
            self.assertEqual(result["series"]["1h_invalid"],1)
            self.assertEqual(result["invalid_series_reasons"]["1h:UNALIGNED_TW_1H_OPEN"],1)
            self.assertFalse(result["adjustment_provenance_verified"])
            self.assertEqual(result["source"],"EXISTING_PUBLISHED_SNAPSHOT_NOT_NEW_LIVE_RUN")

if __name__=="__main__": unittest.main()
