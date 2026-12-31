import unittest
from etl.daily_radar import decision,REQUIRED,RELEASE,reconcile_board_coverage
class DailyRadar(unittest.TestCase):
    def test_daily_gate_independent_of_hourly_crypto(self):
        checks={lane:{k:True for k in keys} for lane,keys in REQUIRED.items()}
        release={k:True for k in RELEASE}
        # Even if legacy shared hourly/crypto are absent, they are not daily gates.
        self.assertEqual(decision(checks,release)["decision"],"GO")
        checks["us1d"]["authorized_live_source"]=False
        r=decision(checks,release)
        self.assertEqual(r["decision"],"NO_GO")
        self.assertEqual(r["lanes"]["tw1d"]["decision"],"PASS")
        self.assertEqual(r["lanes"]["us1d"]["missing"],["authorized_live_source"])
    def test_missing_and_unverified_are_not_live(self):
        checks={lane:{k:True for k in keys} for lane,keys in REQUIRED.items()}
        checks["tw1d"]["adjusted_history"]=False
        checks["tw1d"]["volume_basis"]=1
        r=decision(checks,{k:True for k in RELEASE})
        self.assertEqual(r["decision"],"NO_GO")
        self.assertEqual(r["lanes"]["tw1d"]["missing"],["adjusted_history","volume_basis"])
        self.assertEqual(decision({}, {})["decision"],"NO_GO")

    def test_dated_lifecycle_receipts_do_not_waive_unexpected_missing(self):
        boards={"TWSE":{"quote_date":"2026-12-31","missing_from_feed":["6674"],"not_in_master":[]},
                "TPEX":{"quote_date":"2026-12-31","missing_from_feed":["4804","8084"],"not_in_master":[]}}
        ok, detail=reconcile_board_coverage(boards,"2026-12-31")
        self.assertTrue(ok)
        self.assertEqual(set(detail["TPEX"]["justified_missing"]),{"4804","8084"})
        for b in boards.values():b["quote_date"]="2027-01-04"
        self.assertFalse(reconcile_board_coverage(boards,"2027-01-04")[0])
        for b in boards.values():b["quote_date"]="2026-12-31"
        boards["TPEX"]["missing_from_feed"].append("9999")
        self.assertFalse(reconcile_board_coverage(boards,"2026-12-31")[0])
        boards["TPEX"]["missing_from_feed"].pop()
        boards["TPEX"]["not_in_master"]=["9999"]
        self.assertFalse(reconcile_board_coverage(boards,"2026-12-31")[0])
