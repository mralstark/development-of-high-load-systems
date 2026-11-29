"""Offline checks for the common environment contract; no real source is opened."""
from datetime import datetime
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "collector" / "src"))
from config import Config, UTC, parse_time
from main import Collector, main, normalize
from storage import Store
from test_collector import config, event, quiet
from transport import Message


class EnvironmentTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.raw = Path(self.tmp.name) / "raw"
        self.env = dict(SOURCE="wiki", SOURCE_FILTER="enwiki",
                        COLLECTOR_RAW_DIR=str(self.raw),
                        COLLECTOR_STREAM_URL="https://source.invalid/stream",
                        COLLECTOR_USER_AGENT="LR1-offline-tests")

    def tearDown(self):
        self.tmp.cleanup()

    def read(self, **values):
        with patch.dict(os.environ, dict(self.env, **values), clear=True):
            return Config.from_env("record")

    def test_filter_list_and_empty_filter_are_configurable(self):
        self.assertEqual(self.read().filters, {"enwiki"})
        self.assertEqual(self.read(SOURCE_FILTER=" enwiki, ruwiki ").filters, {"enwiki", "ruwiki"})
        cfg = self.read(SOURCE_FILTER="")
        self.assertFalse(cfg.filters)
        payload = dict(meta=dict(id="local", dt="2026-10-17T00:00:00Z"), wiki="ruwiki")
        self.assertEqual(normalize(payload, cfg, datetime.now(UTC))[1], "kept")
        payload["meta"]["domain"] = "canary"
        self.assertEqual(normalize(payload, cfg, datetime.now(UTC))[1], "canary")

    def test_output_directory_is_used_for_partition_and_cleanup(self):
        cfg = self.read(COLLECTOR_OUT_DIR="stream/custom")
        store = Store(cfg.raw, "record", "record", cfg.max_bytes, quiet, out_dir=cfg.out_dir)
        self.assertEqual(store.partition(event()), "stream/custom/dt=2026-10-17/hour=12")
        store.append(event())
        store.flush("local-cursor")
        self.assertEqual(len(list((self.raw / "stream/custom").rglob("*.jsonl.gz"))), 1)
        store.close()

    def test_nonstandard_prefix_counts_toward_raw_budget(self):
        cfg = self.read(COLLECTOR_OUT_DIR="local-prefix")
        store = Store(cfg.raw, "record", "record", cfg.max_bytes, quiet, out_dir=cfg.out_dir)
        store.append(event())
        store.flush("cursor")
        store.max_bytes = 1
        store.rotate()
        self.assertFalse(list((self.raw / "local-prefix").rglob("*.jsonl.gz")))
        self.assertEqual(store.db.execute("SELECT count(*) FROM files").fetchone()[0], 0)
        store.close()

    def test_state_and_output_escape_are_rejected(self):
        for value in (str(self.raw), "../escape", "state", "state/subdirectory"):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "COLLECTOR_OUT_DIR"):
                self.read(COLLECTOR_OUT_DIR=value)

    def test_default_output_and_date_only_history_configuration(self):
        cfg = self.read()
        self.assertEqual(cfg.out_dir, self.raw / "stream")
        self.assertEqual(parse_time("2026-10-17"), datetime(2026, 10, 17, tzinfo=UTC))


class EventTimestampTests(unittest.TestCase):
    def test_bad_event_timestamp_does_not_advance_cursor(self):
        for value in (None, 1792238400, "2026-10-17", "2026-10-17T12:00:00"):
            with self.subTest(value=value), tempfile.TemporaryDirectory() as temporary:
                raw = Path(temporary)
                collector = Collector(config(raw))
                collector.cursor = "previous"
                store = Store(raw, "record", "record", 1_000_000, quiet)
                payload = dict(meta=dict(id="local", dt=value), wiki="enwiki")
                with self.assertRaises(ValueError):
                    collector.process(Message("message", "invalid-cursor", json.dumps(payload)), store)
                self.assertEqual(collector.cursor, "previous")
                self.assertEqual(store.cursor(), "")
                self.assertEqual(collector.counts["got"], 0)
                store.close()

    def test_value_error_is_rendered_as_json_at_program_boundary(self):
        with tempfile.TemporaryDirectory() as temporary:
            cfg = config(Path(temporary))
            output = io.StringIO()
            with patch("main.Config.from_env", return_value=cfg), patch("main.signal.signal"), \
                    patch("main.Collector.run", side_effect=ValueError("event timestamp must be a string")), \
                    patch("sys.stdout", output):
                code = main()
            self.assertEqual(code, 78)
            item = json.loads(output.getvalue())
            self.assertEqual(item["msg"], "configuration_or_data")
            self.assertEqual(item["level"], "error")


if __name__ == "__main__":
    unittest.main()
