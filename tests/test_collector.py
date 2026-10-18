"""Failure-focused LR1 checks. Run: python -m unittest discover -s tests -v."""
from dataclasses import replace
from datetime import datetime, timedelta
import gzip
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "collector" / "src"))
from config import Config, UTC, iso
from main import Collector, Metrics, normalize, retry_after
from storage import Store
from transport import Message, frontier, messages


def event(key="a", day="2026-10-17", hour=12):
    return dict(event_key=key, event_time=f"{day}T{hour:02}:00:00.000Z",
                received_at=f"{day}T{hour:02}:01:00.000Z", source="wiki", wiki="enwiki")


def config(raw, mode="record"):
    return Config(mode, raw, "wiki", frozenset({"enwiki"}), "https://source.invalid/stream",
                  "LR1-Test/1.0 (local tests)", 1_000_000, 16_384, 2, .001, .01,
                  60, 0, False, datetime(2026, 10, 16, tzinfo=UTC),
                  datetime(2026, 10, 18, tzinfo=UTC), 0, 0, 0)


def quiet(*_args, **_kwargs):
    pass


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.raw = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def make_store(self, mode="record", limit=1_000_000):
        return Store(self.raw, mode, mode, limit, quiet)

    def test_published_segment_and_checkpoint_survive_restart(self):
        s = self.make_store()
        s.append(event())
        self.assertIsNone(s.db.execute("SELECT 1 FROM seen").fetchone())
        self.assertEqual(s.cursor(), "")
        s.flush("sse-vector-1")
        s.close()
        s = self.make_store()
        self.assertTrue(s.seen("a"))
        self.assertEqual(s.cursor(), "sse-vector-1")
        files = list(self.raw.rglob("*.jsonl.gz"))
        self.assertEqual(len(files), 1)
        with gzip.open(files[0], "rt") as f:
            self.assertEqual(json.loads(f.readline())["event_key"], "a")
        s.close()

    def test_crash_after_rename_before_database_recovers_without_duplicates(self):
        s = self.make_store()
        s.append(event())
        with patch.object(s, "commit_intent", side_effect=RuntimeError("simulated crash")):
            with self.assertRaises(RuntimeError):
                s.flush("sse-vector-2")
        s.close()
        s = self.make_store()
        self.assertTrue(s.seen("a"))
        self.assertEqual(s.cursor(), "sse-vector-2")
        self.assertEqual(s.db.execute("SELECT count(*) FROM seen").fetchone()[0], 1)
        self.assertEqual(list((self.raw / "state" / "intents").glob("*.json")), [])
        s.close()

    def test_crash_before_rename_recovers_durable_intent(self):
        s = self.make_store()
        s.append(event())
        real_replace = os.replace

        def fail_gzip(src, dst):
            if str(src).endswith(".part"):
                raise RuntimeError("crash before gzip rename")
            return real_replace(src, dst)

        with patch("storage.os.replace", side_effect=fail_gzip):
            with self.assertRaises(RuntimeError):
                s.flush("cursor-before-rename")
        s.close()
        s = self.make_store()
        self.assertTrue(s.seen("a"))
        self.assertEqual(s.cursor(), "cursor-before-rename")
        s.close()

    def test_unpublished_partial_is_not_acknowledged(self):
        s = self.make_store()
        s.append(event())
        s.gz.close()
        s.file.close()
        s.close()
        s = self.make_store()
        self.assertFalse(s.seen("a"))
        self.assertEqual(s.cursor(), "")
        self.assertFalse(list(self.raw.rglob("*.part")))
        s.close()

    def test_history_is_by_event_date_stream_by_received_hour(self):
        e = event()
        e["received_at"] = "2026-10-18T01:00:00.000Z"
        s = self.make_store()
        self.assertEqual(s.partition(e), "stream/dt=2026-10-18/hour=01")
        s.close()
        s = self.make_store("backfill")
        self.assertEqual(s.partition(e), "history/dt=2026-10-17")
        s.close()

    def test_retention_counts_both_layers_and_preserves_state(self):
        s = self.make_store()
        s.append(event())
        s.flush("old")
        s.close()
        s = self.make_store("backfill")
        s.append(event("b"))
        s.flush("new")
        before = sum(p.stat().st_size for p in self.raw.rglob("*.jsonl.gz"))
        s.max_bytes = before - 1
        s.rotate()
        self.assertEqual(len(list(self.raw.rglob("*.jsonl.gz"))), 1)
        self.assertTrue((self.raw / "state" / "collector.sqlite3").is_file())
        self.assertEqual(s.db.execute("PRAGMA foreign_key_check").fetchall(), [])
        s.close()


class SemanticsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.raw = Path(self.tmp.name)
        self.cfg = config(self.raw)

    def tearDown(self):
        self.tmp.cleanup()

    def test_canary_other_project_and_non_edit_events(self):
        payload = {"meta": {"id": "uuid", "dt": "2026-10-17T12:00:00Z", "domain": "en.wikipedia.org"},
                   "wiki": "enwiki", "type": "log"}
        result, why = normalize(payload, self.cfg, datetime.now(UTC))
        self.assertEqual(why, "kept")
        self.assertEqual(result["type"], "log")
        self.assertNotIn("length", result)
        self.assertEqual(result["event_time"], "2026-10-17T12:00:00.000Z")
        payload["wiki"] = "ruwiki"
        self.assertEqual(normalize(payload, self.cfg, datetime.now(UTC))[1], "filtered")
        payload["meta"]["domain"] = "canary"
        self.assertEqual(normalize(payload, self.cfg, datetime.now(UTC))[1], "canary")

    def test_sse_cursor_is_not_event_key_and_duplicate_is_rejected(self):
        s = Store(self.raw, "record", "record", 1_000_000, quiet)
        collector = Collector(self.cfg)
        payload = {"meta": {"id": "uuid-a", "dt": "2026-10-17T12:00:00Z"}, "wiki": "enwiki"}
        msg = Message("message", '[{"timestamp":1792238400000}]', json.dumps(payload))
        collector.process(msg, s)
        collector.flush(s)
        collector.process(msg, s)
        self.assertEqual(collector.counts["duplicates"], 1)
        self.assertEqual(s.cursor(), msg.cursor)
        self.assertNotEqual(s.cursor(), "uuid-a")
        s.close()

    def test_history_waits_for_every_partition_and_excludes_upper_boundary(self):
        cfg = replace(self.cfg, mode="backfill")
        s = Store(self.raw, "backfill", cfg.checkpoint_name, 1_000_000, quiet)
        collector = Collector(cfg)
        end = int(cfg.history_to.timestamp() * 1000)
        early = {"meta": {"id": "history-first", "dt": iso(cfg.history_from)}, "wiki": "enwiki"}
        collector.process(Message("message", json.dumps([{"timestamp": int(cfg.history_from.timestamp()*1000)}]), json.dumps(early)), s)
        payload = {"meta": {"id": "uuid-a", "dt": iso(cfg.history_to)}, "wiki": "enwiki"}
        first = Message("message", json.dumps([{"timestamp": end + 1000}, {"timestamp": end - 1000}]), json.dumps(payload))
        self.assertFalse(collector.process(first, s))
        self.assertFalse(s.completed())
        self.assertEqual(collector.counts["outside_history"], 1)
        second = Message("message", json.dumps([{"timestamp": end + 1000}, {"timestamp": end}]), json.dumps(payload))
        self.assertTrue(collector.process(second, s))
        self.assertTrue(s.completed())
        s.close()

    def test_missing_history_never_silently_succeeds(self):
        cfg = replace(self.cfg, mode="backfill")
        s = Store(self.raw, "backfill", cfg.checkpoint_name, 1_000_000, quiet)
        collector = Collector(cfg)
        payload = {"meta": {"id": "live-now", "dt": iso(cfg.history_to)}, "wiki": "enwiki"}
        cursor = json.dumps([{"timestamp": int(cfg.history_to.timestamp()*1000)}])
        with self.assertRaisesRegex(ValueError, "history unavailable"):
            collector.process(Message("message", cursor, json.dumps(payload)), s)
        self.assertFalse(s.completed())
        s.close()

    def test_malformed_event_does_not_advance_cursor(self):
        s = Store(self.raw, "record", "record", 1_000_000, quiet)
        collector = Collector(self.cfg)
        collector.cursor = "previous"
        with self.assertRaises(ValueError):
            collector.process(Message("message", "new", '{"wiki":"enwiki"}'), s)
        self.assertEqual(collector.cursor, "previous")
        s.close()

    def test_sse_multiline_comments_and_inherited_id(self):
        body = io.BytesIO(b': heartbeat\n\nevent: message\nid: vector\ndata: {"a":\ndata: 1}\n\ndata: {}\n\n')
        stream = messages(body)
        first = next(stream)
        second = next(stream)
        self.assertEqual(json.loads(first.data), {"a": 1})
        self.assertEqual(second.cursor, "vector")

    def test_retry_after_and_metrics(self):
        self.assertEqual(retry_after("7"), 7)
        self.assertEqual(retry_after("invalid"), 0)
        m = Metrics("record")
        m.errors["network"] += 1
        self.assertIn('kind="network"} 1', m.render())
        self.assertEqual(frontier('[{"offset":-1},{"timestamp":1000}]'), [1.0])


if __name__ == "__main__":
    unittest.main()
