"""A buffered counter increase during an outage must not prove reconnection."""
from copy import deepcopy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
from acceptance import network_check_passed, restart_check_passed


class AcceptanceTests(unittest.TestCase):
    def evidence(self):
        return dict(schema_version=2, passed=True, phase="reconnected", disconnected_seconds=60.2,
                    before=dict(events=100, errors=0), during=dict(events=125, errors=6),
                    reconnected=dict(events=125, errors=6), after=dict(events=126, errors=6),
                    finished_at="2026-10-19T02:30:00Z")

    def test_buffered_growth_is_not_reconnection(self):
        data = self.evidence()
        data["after"]["events"] = 125
        self.assertGreater(data["after"]["events"], data["before"]["events"])
        self.assertFalse(network_check_passed(data))

    def test_real_postconnection_growth_and_full_minute_required(self):
        data = self.evidence()
        self.assertTrue(network_check_passed(data))
        data["disconnected_seconds"] = 59.9
        self.assertFalse(network_check_passed(data))
        self.assertFalse(network_check_passed({"passed": True}))

    def test_old_restart_audit_cannot_validate_new_outage(self):
        report = dict(checked_at="2026-10-19T02:29:00Z", results=[dict(valid=True)])
        self.assertFalse(restart_check_passed(report, self.evidence()))
        report["checked_at"] = "2026-10-19T02:31:00Z"
        self.assertTrue(restart_check_passed(report, self.evidence()))


if __name__ == "__main__":
    unittest.main()
