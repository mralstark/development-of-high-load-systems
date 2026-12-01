"""Reject misleading empty/short measurements and missing middle history hours."""
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import sys
import tempfile
import unittest

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "collector" / "src"))
sys.path.insert(0, str(root / "jobs"))
from check_lr1 import audit, check_history_coverage, utc_bound
from measure_lr1 import input_byte_measurement, measure, write_measurement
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
            self.assertEqual(result["input_byte_measurement"]["status"], "not_measured")
            self.assertIsNone(result["input_byte_measurement"]["bytes_per_day"]["source_jsonl_bytes"])

    def test_middle_gap_rejects_history_despite_valid_edges(self):
        result = dict(valid=True, min_event_time="2026-10-17T00:00:01.000Z",
                      max_event_time="2026-10-17T02:59:59.000Z",
                      event_hour_counts={"2026-10-17T00": 2, "2026-10-17T02": 2})
        check_history_coverage(result, "2026-10-17T00:00:00Z", "2026-10-17T03:00:00Z")
        self.assertFalse(result["valid"])
        self.assertTrue(result["history_edges_covered"])
        self.assertEqual(len(result["missing_full_event_hours"]), 1)

    def test_history_rejects_times_before_from_and_at_to(self):
        for first, last in [("2026-10-16T23:59:59.999Z", "2026-10-17T00:59:59.999Z"),
                            ("2026-10-17T00:00:00.000Z", "2026-10-17T01:00:00.000Z")]:
            with self.subTest(first=first, last=last):
                result = dict(valid=True, min_event_time=first, max_event_time=last,
                              event_hour_counts={"2026-10-17T00": 1})
                check_history_coverage(result, "2026-10-17T00:00:00Z", "2026-10-17T01:00:00Z")
                self.assertFalse(result["valid"])
                self.assertFalse(result["history_times_in_range"])

    def test_history_row_audit_accepts_from_and_rejects_exclusive_to(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw = Path(temporary)
            folder = raw / "history/dt=2026-10-17"
            folder.mkdir(parents=True)
            path = folder / "events.jsonl.gz"
            for include_to in (False, True):
                items = []
                times = ["00:00:00.000", "00:59:59.999"] + (["01:00:00.000"] if include_to else [])
                for index, value in enumerate(times):
                    item = event(str(index))
                    item.update(event_time="2026-10-17T" + value + "Z")
                    item["meta"] = {"id": item["event_key"]}
                    items.append(item)
                with gzip.open(path, "wt", encoding="utf-8") as stream:
                    for item in items:
                        stream.write(json.dumps(item) + "\n")
                result = audit(raw, "history", history_from="2026-10-17T00:00:00Z",
                               history_to="2026-10-17T01:00:00Z")
                self.assertEqual(result["valid"], not include_to)
                self.assertEqual(result["out_of_range_rows"], int(include_to))
                self.assertTrue(result["history_row_bounds_checked"])

    def test_bad_history_rows_are_counted_without_type_traceback(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw = Path(temporary)
            path = raw / "history/dt=2026-10-17/events.jsonl.gz"
            path.parent.mkdir(parents=True)
            item = event()
            item.update(meta=None, event_time=None, event_key={"wrong": "type"})
            with gzip.open(path, "wt", encoding="utf-8") as stream:
                stream.write("not-json\n[]\n" + json.dumps(item) + "\n")
            result = audit(raw, "history", history_from="2026-10-17T00:00:00Z",
                           history_to="2026-10-18T00:00:00Z")
            self.assertEqual(result["invalid_rows"], 3)
            self.assertFalse(result["valid"])
        for value in (None, 1, "2026-10-17", "2026-10-17T00:00:00"):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "timezone"):
                utc_bound(value, "FROM")

    def test_partial_source_bytes_are_not_presented_as_a_full_day(self):
        values = dict(source_byte_representation="canonical-source-jsonl-v1", source_jsonl_bytes=100,
                      source_gzip_bytes=80, kept_source_jsonl_bytes=40, kept_source_gzip_bytes=30)
        old = ("2026-10-17T00:00:00Z", "2026-10-17T01:00:00Z", "{\"got\": 1}")
        new = ("2026-10-17T01:00:00Z", "2026-10-17T02:00:00Z", json.dumps(values))
        partial = input_byte_measurement([old, new], 7200)
        self.assertEqual(partial["status"], "partial")
        self.assertEqual(partial["measured_bytes"]["source_jsonl_bytes"], 100)
        self.assertIsNone(partial["bytes_per_day"]["source_jsonl_bytes"])
        complete = input_byte_measurement([new], 3600)
        self.assertEqual(complete["status"], "complete")
        self.assertEqual(complete["bytes_per_day"]["source_jsonl_bytes"], 2400)

    def test_measurement_cannot_silently_replace_existing_or_frozen_evidence(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "measurement.json"
            path.write_text("original", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "already exists"):
                write_measurement({}, path)
            self.assertEqual(path.read_text(encoding="utf-8"), "original")
            write_measurement({"new": True}, path, overwrite=True)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {"new": True})
        frozen = root / "reports/lr1/measurement-24h.json"
        before = frozen.read_bytes()
        with self.assertRaisesRegex(ValueError, "frozen"):
            write_measurement({}, frozen, overwrite=True)
        self.assertEqual(frozen.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
