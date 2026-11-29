"""Future before/after byte measurements use local payloads, not network traffic."""
from collections import Counter
import gzip
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "collector" / "src"))
from main import Collector, PayloadByteMeasurement
from storage import Store
from test_collector import config, quiet
from transport import Message


def source_line(payload):
    return (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


class InputMeasurementTests(unittest.TestCase):
    def test_source_and_kept_bytes_use_the_same_representation(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw = Path(temporary)
            collector = Collector(config(raw))
            store = Store(raw, "record", "record", 1_000_000, quiet)
            kept = dict(meta=dict(id="a", dt="2026-10-17T12:00:00Z"), wiki="enwiki", title="Учебный пример")
            filtered = dict(meta=dict(id="b", dt="2026-10-17T12:00:00Z"), wiki="ruwiki")
            canary = dict(meta=dict(id="c", dt="2026-10-17T12:00:00Z", domain="canary"), wiki="enwiki")
            payloads = [kept, kept, filtered, canary]
            for n, payload in enumerate(payloads):
                collector.process(Message("message", "cursor-"+str(n), json.dumps(payload)), store)
            collector.flush(store)
            observed = json.loads(store.db.execute("SELECT counters FROM observations").fetchone()[0])
            source = b"".join(source_line(p) for p in payloads)
            self.assertEqual(observed["source_jsonl_bytes"], len(source))
            self.assertEqual(observed["source_gzip_bytes"], len(gzip.compress(source, compresslevel=6, mtime=0)))
            self.assertEqual(observed["kept_source_jsonl_bytes"], len(source_line(kept)))
            self.assertEqual(observed["kept_source_gzip_bytes"], len(gzip.compress(source_line(kept), compresslevel=6, mtime=0)))
            self.assertEqual(observed["source_byte_representation"], "canonical-source-jsonl-v1")
            self.assertEqual(observed["kept"], 1)
            self.assertEqual(observed["duplicates"], 1)
            self.assertEqual(collector.counts["source_gzip_bytes"], observed["source_gzip_bytes"])
            collector.flush(store)
            self.assertEqual(store.db.execute("SELECT count(*) FROM observations").fetchone()[0], 1)
            store.close()

    def test_empty_kept_selection_has_explicit_zeroes(self):
        measurement = PayloadByteMeasurement()
        observation, cumulative = Counter(), Counter()
        measurement.add(dict(wiki="ruwiki"), False, observation, cumulative)
        measurement.finish(observation, cumulative)
        self.assertGreater(observation["source_gzip_bytes"], 0)
        self.assertEqual(observation["kept_source_jsonl_bytes"], 0)
        self.assertEqual(observation["kept_source_gzip_bytes"], 0)

    def test_each_observation_closes_an_independent_gzip_member(self):
        measurement = PayloadByteMeasurement()
        cumulative = Counter()
        payload = dict(wiki="enwiki")
        for _ in range(2):
            observation = Counter()
            measurement.add(payload, True, observation, cumulative)
            measurement.finish(observation, cumulative)
            self.assertEqual(observation["source_gzip_bytes"], len(gzip.compress(source_line(payload), compresslevel=6, mtime=0)))
        self.assertEqual(cumulative["source_gzip_bytes"], 2*observation["source_gzip_bytes"])

    def test_failed_publication_is_not_reflushed_or_masked_during_shutdown(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw = Path(temporary)
            store = Store(raw, "record", "record", 1_000_000, quiet)
            # Persist a previous position, then fail after the next gzip rename
            # but before SQLite confirms its new cursor/byte observation.
            store.flush("previous")
            collector = Collector(config(raw))
            collector.cursor = "previous"
            payload = dict(meta=dict(id="new", dt="2026-10-17T12:00:00Z"), wiki="enwiki")
            collector.process(Message("message", "unconfirmed", json.dumps(payload)), store)
            with patch.object(store, "commit_intent", side_effect=RuntimeError("original publication failure")), \
                    patch.object(store, "flush", wraps=store.flush) as flushing, \
                    patch.object(store, "close", wraps=store.close) as closing, patch("main.log"):
                with self.assertRaisesRegex(RuntimeError, "original publication failure"):
                    try:
                        collector.flush(store)
                    finally:
                        self.assertEqual(store.cursor(), "previous")
                        collector.shutdown(store)
                self.assertTrue(collector.flush_failed)
                flushing.assert_called_once()
                closing.assert_called_once()


if __name__ == "__main__":
    unittest.main()
