"""Reject misleading empty/short measurements and missing middle history hours."""
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "collector" / "src"))
sys.path.insert(0, str(root / "jobs"))
from check_lr1 import check_history_coverage
from measure_lr1 import measure
from storage import Store
from test_collector import event, quiet


class MeasurementTests(unittest.TestCase):
    def test_counts_survive_reopen_including_filtered_only_interval(self):
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp)
            s = Store(raw, "record", "record", 1_000_000, quiet)
            item = event()
            item["meta"] = {"id": item["event_key"]}
            s.append(item)
            s.flush("cursor-1", dict(start="2026-10-17T12:00:00.000Z", end="2026-10-17T12:01:00.000Z", got=3, kept=1, filtered=2))
            s.flush("cursor-2", dict(start="2026-10-17T12:01:00.000Z", end="2026-10-17T12:02:00.000Z", got=2, filtered=2))
            s.close()
            result = measure(raw)
            self.assertEqual(result["counters"]["got"], 5)
            self.assertEqual(result["counters"]["filtered"], 4)
            self.assertEqual(result["wall_seconds"], 120)
            self.assertTrue(result["counters_match_closed_files"])
            self.assertFalse(result["ready_for_daily_report"])

    def test_middle_gap_rejects_history_despite_valid_edges(self):
        result = dict(valid=True, min_event_time="2026-10-17T00:00:01.000Z",
                      max_event_time="2026-10-17T02:59:59.000Z",
                      event_hour_counts={"2026-10-17T00": 2, "2026-10-17T02": 2})
        check_history_coverage(result, "2026-10-17T00:00:00Z", "2026-10-17T03:00:00Z")
        self.assertFalse(result["valid"])
        self.assertTrue(result["history_edges_covered"])
        self.assertEqual(len(result["missing_full_event_hours"]), 1)


if __name__ == "__main__":
    unittest.main()
