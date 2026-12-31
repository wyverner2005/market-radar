"""V2.2 deterministic safety regressions. No actual Drive or external market calls."""
from pathlib import Path
from datetime import datetime,timezone
import json, tempfile, unittest, sqlite3, shutil, sys, contextlib, io
from unittest.mock import patch
from test_p0_p2_acceptance import (_FakeDriveAdapter, _make_clean_ltf, _make_bullish_breakout_series,
    ai_hub_sync)
import test_p0_p2_acceptance as prior
from etl.structure_scanner import (_read_market_manifest_fail_closed, match_external_structural_event,
    mark_structure_events_studied, hydrate_sqlite_from_durable_state, export_durable_state)
from etl.gemini_prescreen import (evaluate_scoring_contract_v21, study_structure_events, deliver_prescreen_batch)
from etl.merge_data_snapshot import merge_snapshot
from etl.crypto_db import get_crypto_conn
from etl.contracts import load_active_contracts

NOW=datetime(2026,12,28,8,15,tzinfo=timezone.utc)
NOW_MS=int(NOW.timestamp()*1000)
CLOSE=NOW_MS//14400000*14400000
def write(path,obj):
    path.parent.mkdir(parents=True,exist_ok=True);path.write_text(json.dumps(obj))
def manifest(site):
    write(site/"manifest.json", {"schema_version":"3.1","generated_at_utc":"2026-12-28 08:10 UTC","markets":{"crypto": prior._make_valid_crypto_manifest_entry()}})
def bars():
    return (_make_bullish_breakout_series(now_ms=NOW_MS),
            _make_clean_ltf(end_close_ms=CLOSE-1),
            _make_clean_ltf(step_ms=86400000,end_close_ms=NOW_MS//86400000*86400000-1))
def event(eid="TEST",level=120.0,time="2026-12-28T08:00:00Z"):
    return {"schema_version":"1.0.0","market":"CRYPTO","exchange":"BINANCE","contract_type":"USDT_PERPETUAL",
            "instrument_id":"BINANCE:TESTUSDT.P","event_id":eid,"scan_time":"2026-12-28T08:10:00Z","data_as_of":time,
            "source":"gemini_event_driven_p2","pattern_type":"STRUCT_BREAKOUT","candidate_reason":"test",
            "grade":"A","review_status":"APPROVED_BY_GPT","reviewer":"gpt_sol","reviewed_at":"2026-12-28T08:11:00Z",
            "gpt_reason":"test independent","chart_reference":{},"data_quality":{"status":"OK","closed_candles_only":True},
            "trigger_evidence":{"trigger_timeframe":"4H","trigger_type":"BULLISH_BOS","closed_bar_time":time,"broken_structure_level":level}}

class V22Safety(unittest.TestCase):
    def test_incomplete_fresh_manifest_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);write(p/"manifest.json",{"markets":{"crypto":{"freshness_status":"FRESH"}}})
            self.assertFalse(_read_market_manifest_fail_closed(p,"crypto",NOW)["manifest_valid"])
    def test_stale_manifest_http_success_not_enough(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);manifest(p)
            self.assertFalse(_read_market_manifest_fail_closed(p,"crypto",datetime(2026,12,28,12,15,tzinfo=timezone.utc))["manifest_valid"])
    def test_changed_contract_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            d=Path(tmp)
            for p in (Path(__file__).resolve().parents[1]/"config/contracts").glob("*.json"): shutil.copy(p,d)
            p=d/"scoring_rules_v2_1.json";p.write_text(p.read_text()+" ")
            with self.assertRaisesRegex(ValueError,"UNSUPPORTED_SCORING_CONTRACT"):load_active_contracts(d)
    def test_missing_timestamp_pending(self):
        h,l,b=bars()
        for x in h:x.pop("time")
        r=evaluate_scoring_contract_v21(htf_bars=h,ltf_bars=l,bg_1d_bars=b,broken_level=120,is_crypto=True,event_break_close_ms=CLOSE,now_utc=NOW)
        self.assertTrue(r["insufficient_data"])
    def test_one_missing_30m_pending(self):
        h,l,b=bars()
        r=evaluate_scoring_contract_v21(htf_bars=h,ltf_bars=l[:-1],bg_1d_bars=b,broken_level=120,is_crypto=True,event_break_close_ms=CLOSE,now_utc=NOW)
        self.assertTrue(r["insufficient_data"])
    def test_distinct_adjacent_bos_and_near_level_not_merged(self):
        common=dict(market="CRYPTO",exchange="BINANCE",contract_type="USDT_PERPETUAL",instrument_id="BINANCE:TESTUSDT.P",timeframe="4H",direction="BULLISH",event_type="BOS",broken_level=120.,break_close_time_ms=CLOSE)
        for x in (event(level=120.1),event(time="2026-12-28T04:00:00Z")):
            self.assertIsNone(match_external_structural_event(**common,ext_events=[x]))
            merged,_,_=ai_hub_sync.merge_muse_and_programmatic_events([x],[event("different")])
            self.assertEqual(len(merged),2)
    def test_corrupt_private_alias_blocks(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"alias.json";p.write_text("{broken")
            with self.assertRaises(ValueError):ai_hub_sync.load_compat_state(p)
    def test_alias_tombstone_no_muse_next_batch(self):
        m=event("MUSE");p=event("P1")
        merged,_,alias=ai_hub_sync.merge_muse_and_programmatic_events([m],[p])
        self.assertEqual(merged[0]["event_id"],"MUSE")
        merged,_,_=ai_hub_sync.merge_muse_and_programmatic_events([], [p], compat_map=alias, dismissed_event_ids={"MUSE"})
        self.assertEqual(merged,[])
    def test_stable_alias_without_muse(self):
        m=event("MUSE");p=event("P1")
        _,_,alias=ai_hub_sync.merge_muse_and_programmatic_events([m],[p])
        merged,_,_=ai_hub_sync.merge_muse_and_programmatic_events([], [p], compat_map=alias)
        self.assertEqual(merged[0]["event_id"],"MUSE")
    def test_raw_muse_cannot_publish_and_empty_preserves_existing(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"sel.json"
            ai_hub_sync.publish_ai_selection({"items":[event("A")]},p)
            before=p.read_bytes()
            raw=event("FAKE");raw["reviewer"]="muse";raw["grade"]="S"
            r=ai_hub_sync.publish_ai_selection({"items":[]},p,muse_items=[raw])
            self.assertFalse(r["selection_changed"]);self.assertEqual(before,p.read_bytes())
            self.assertEqual(r["notification_queue"]["pending_notifications"],[])
    def test_grade_b_or_unclosed_gpt_not_approved(self):
        b=event("B");b["grade"]="B"
        u=event("UNCONFIRMED");u["data_quality"]["closed_candles_only"]=False
        self.assertEqual(ai_hub_sync.filter_strict_gpt_approved([b,u])[0],[])
    def test_market_scope_merge_and_conflict(self):
        with tempfile.TemporaryDirectory() as tmp:
            base,local,remote=[Path(tmp)/n for n in ("base","local","remote")]
            for d in (base,local,remote):
                write(d/"manifest.json",{"markets":{"crypto":{"wm":1},"tw":{"wm":1}}})
                write(d/"latest_tw.json",{"wm":1});write(d/"latest_crypto.json",{"wm":1})
            write(local/"manifest.json",{"markets":{"crypto":{"wm":2},"tw":{"wm":1}}})
            write(local/"latest_crypto.json",{"wm":2})
            write(remote/"manifest.json",{"markets":{"crypto":{"wm":1},"tw":{"wm":2}}})
            write(remote/"latest_tw.json",{"wm":2})
            merge_snapshot(base,local,remote,{"crypto"})
            self.assertEqual(json.loads((remote/"manifest.json").read_text())["markets"],{"crypto":{"wm":2},"tw":{"wm":2}})
            self.assertEqual(json.loads((remote/"latest_tw.json").read_text())["wm"],2)
            write(local/"manifest.json",{"markets":{"crypto":{"wm":3},"tw":{"wm":1}}})
            with self.assertRaisesRegex(RuntimeError,"CONCURRENT_SAME_MARKET"):merge_snapshot(base,local,remote,{"crypto"})
    def test_missing_db_row_no_false_handoff(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);db=p/"db"
            c=get_crypto_conn(db);c.close()
            self.assertEqual(mark_structure_events_studied("crypto",[{"event_id":"missing","study_status":"STUDIED_HANDOFF"}],db_path=db,site_data_dir=p),0)
    def test_corrupt_durable_state_blocks(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);(p/"structure_state_crypto.json").write_text("junk")
            c=get_crypto_conn(p/"db")
            try:
                with self.assertRaises(ValueError):hydrate_sqlite_from_durable_state(c,"crypto",p)
            finally:c.close()
    def test_content_hash_mismatch_does_not_handoff(self):
        class Corrupt(_FakeDriveAdapter):
            def download_json(self,fid):
                obj=super().download_json(fid)
                if obj.get("items"): obj["items"][0]["event_id"]="CORRUPTED"
                return obj
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);db=p/"db"
            manifest(p);write(p/"latest_crypto.json",{"as_of_4h_utc":"2026-12-28T08:00:00Z","stocks":[{"code":"AAAUSDT","sh":1}]})
            prior.TestP2EventDeliverySafetyAndAiHub()._seed_p1_events_in_db(db,p,["AAAUSDT"])
            env=study_structure_events("crypto",site_data_dir=p,db_path=db,now_utc=NOW,bars_override={"AAAUSDT":bars()})
            self.assertEqual(len(env["items"]),1)
            r=deliver_prescreen_batch(env,db_path=db,site_data_dir=p,drive_adapter=Corrupt(),update_health_log=False)
            self.assertFalse(r["verified"]);self.assertEqual(r["handoff_committed_count"],0)
    def test_all_pending_checkpoint_without_2000_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);db=p/"db"
            prior.TestP2EventDeliverySafetyAndAiHub()._seed_p1_events_in_db(db,p,[f"C{i}USDT" for i in range(2005)])
            state=json.loads((p/"structure_state_crypto.json").read_text())
            self.assertEqual(len(state["events"]),2005)
    def test_terminal_status_cannot_regress_on_old_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);db=p/"db"
            prior.TestP2EventDeliverySafetyAndAiHub()._seed_p1_events_in_db(db,p,["AAAUSDT"])
            path=p/"structure_state_crypto.json";old=path.read_bytes()
            eid=json.loads(old)["events"][0]["event_id"]
            self.assertEqual(mark_structure_events_studied("crypto",[{"event_id":eid,"study_status":"STUDIED_HANDOFF"}],db_path=db,site_data_dir=p),1)
            path.write_bytes(old)
            c=get_crypto_conn(db)
            hydrate_sqlite_from_durable_state(c,"crypto",p)
            self.assertEqual(c.execute("SELECT study_status FROM structure_events").fetchone()[0],"STUDIED_HANDOFF")
            c.close()
    def test_selection_cli_drive_retry_does_not_lose_approval(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);output=p/"public"/"ai-selection.json";review=p/"review.json"
            state=p/"private"/"compat.json"
            write(review,{"items":[event()], "run_id":"retry-test","watermark_as_of_utc":"2026-12-28T08:00:00Z"})
            argv=["ai_hub_sync","--review-json",str(review),"--output-json",str(output),"--compat-state",str(state),"--upload-drive"]
            with patch.object(sys,"argv",argv), patch.object(ai_hub_sync,"upload_selection_and_queue_to_drive",side_effect=RuntimeError("mock remote failure")):
                with self.assertRaisesRegex(RuntimeError,"mock remote failure"):ai_hub_sync.main()
            outbox=state.parent/"selection_outbox.json"
            self.assertTrue(outbox.exists());self.assertFalse(output.exists())
            pending=json.loads(outbox.read_text())["result"]
            with patch.object(sys,"argv",argv), patch.object(ai_hub_sync,"upload_selection_and_queue_to_drive",return_value={"verified":True}) as publish, contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(ai_hub_sync.main(),0)
                self.assertEqual(publish.call_args.args[0],pending)
            self.assertFalse(outbox.exists())
            self.assertEqual(json.loads(output.read_text())["items"][0]["event_id"],"TEST")

if __name__=="__main__": unittest.main()
