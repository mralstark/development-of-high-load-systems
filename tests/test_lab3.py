"""Synthetic S3 and DuckDB lake checks; no event source or real bucket is used."""
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector/src"))
sys.path.insert(0, str(ROOT / "jobs"))
from lake import LakeUploader, sha256_file
from lab3_clean import day_plan, raw_manifest, execute_clean_sql
from retention import retention
from storage import Store

try:
    import duckdb
except ImportError:
    duckdb = None


class S3Error(Exception):
    def __init__(self, code):
        self.response = {"Error": {"Code": str(code)}}


class FakeS3:
    def __init__(self):
        self.objects, self.puts, self.deletes, self.failure = {}, [], [], None

    def head_object(self, Bucket, Key):
        if self.failure:
            raise S3Error(self.failure)
        if Key not in self.objects:
            raise S3Error(404)
        data, metadata = self.objects[Key]
        return {"ContentLength": len(data), "Metadata": metadata}

    def put_object(self, Bucket, Key, Body, ContentLength, ContentType, Metadata):
        data = Body.read()
        assert len(data) == ContentLength
        self.objects[Key] = (data, Metadata)
        self.puts.append(Key)

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        owner = self

        class Pages:
            def paginate(self, Bucket, Prefix):
                # Include one irrelevant key to ensure deletion validates every key.
                rows = [{"Key": key, "Size": len(data)} for key, (data, _) in owner.objects.items()]
                yield {"Contents": rows[:2]}
                yield {"Contents": rows[2:]}

        return Pages()

    def delete_objects(self, Bucket, Delete):
        for item in Delete["Objects"]:
            self.deletes.append(item["Key"])
            self.objects.pop(item["Key"], None)
        return {}


def sample(key, event_time="2026-10-18T12:00:00.000Z", received_at="2026-10-25T12:00:00.000Z"):
    return dict(event_key=key, event_time=event_time, received_at=received_at,
                source="wiki", wiki="enwiki", type="log", meta=dict(id=key, dt=event_time))


class LakeCopyTests(unittest.TestCase):
    def test_closed_files_are_idempotent_by_size_and_hash_not_just_exists(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw, client = Path(temporary), FakeS3()
            path = raw / "history/dt=2026-10-18/events.jsonl.gz"
            path.parent.mkdir(parents=True)
            path.write_bytes(b"a closed synthetic gzip")
            (path.parent / "unfinished.jsonl.gz.part").write_bytes(b"pending")
            key = "raw/history/dt=2026-10-18/events.jsonl.gz"
            client.objects[key] = (b"wrong but existing", {"sha256": "wrong"})
            uploader = LakeUploader(raw, "raw", client=client)
            self.assertEqual(uploader.sync()["uploaded"], 1)
            self.assertEqual(client.objects[key][1]["sha256"], sha256_file(path))
            self.assertEqual(len(client.puts), 1)
            # A new process must verify the server rather than rely on RAM cache.
            self.assertEqual(LakeUploader(raw, "raw", client=client).sync()["existing"], 1)
            self.assertEqual(len(client.puts), 1)
            self.assertTrue(path.is_file())
            self.assertEqual(len(client.objects), 1)

    def test_failure_leaves_local_data_and_blocks_rotation(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw, client = Path(temporary), FakeS3()
            uploader = LakeUploader(raw, "raw", client=client)
            store = Store(raw, "record", "record", 1000000, lambda *a, **k: None,
                          before_delete=uploader.before_delete)
            store.append(sample("key"))
            store.flush("cursor")
            path = next((raw / "stream").rglob("*.jsonl.gz"))
            original = path.read_bytes()
            client.failure = 403
            self.assertEqual(uploader.sync()["failed"], 1)
            with self.assertRaisesRegex(OSError, "rotation blocked"):
                store.rotate(reserve=1000000)
            self.assertEqual(path.read_bytes(), original)
            self.assertTrue(store.seen("key"))
            self.assertFalse(client.puts)
            store.close()

    def test_empty_prefix_disables_all_s3_work(self):
        with tempfile.TemporaryDirectory() as temporary:
            uploader = LakeUploader(temporary, "")
            self.assertFalse(uploader.enabled)
            self.assertTrue(uploader.sync()["disabled"])
            self.assertIsNone(uploader.client)


class RetentionTests(unittest.TestCase):
    def test_dry_run_and_explicit_deletion_stay_in_requested_layer(self):
        client = FakeS3()
        keys = ["clean/events/event_date=2026-10-12/events.parquet",
                "clean/events/event_date=2026-10-18/events.parquet",
                "raw/history/dt=2026-10-12/a.jsonl.gz", "warehouse/clean/events/metadata/v1.json",
                "clean/events/event_date=invalid/no.parquet"]
        for key in keys:
            client.objects[key] = (b"data", {})
        plan = retention(client, "lake", "clean.events", 2, "2026-10-20")
        self.assertEqual(plan["selected_objects"], 1)
        self.assertEqual(plan["deleted_objects"], 0)
        self.assertFalse(client.deletes)
        done = retention(client, "lake", "clean.events", 2, "2026-10-20", dry_run=False)
        self.assertEqual(done["deleted_objects"], 1)
        self.assertEqual(client.deletes, [keys[0]])
        self.assertIn(keys[2], client.objects)
        self.assertIn(keys[3], client.objects)
        with self.assertRaises(ValueError):
            retention(client, "other-bucket", "clean.events", 2, "2026-10-20", dry_run=False)

    def test_deletion_cap_is_checked_before_any_mutation(self):
        client = FakeS3()
        for i in range(3):
            client.objects[f"clean/events/event_date=2026-10-12/{i}.parquet"] = (b"x", {})
        with self.assertRaisesRegex(ValueError, "cap exceeded"):
            retention(client, "lake", "clean.events", 2, "2026-10-20", dry_run=False, max_delete=2)
        self.assertFalse(client.deletes)


@unittest.skipIf(duckdb is None, "DuckDB is required for local synthetic SQL checks")
class CleanSQLTests(unittest.TestCase):
    def test_history_received_late_is_kept_and_day_rewrite_is_stable(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            history = [sample("a"), sample("c")]
            history[1]["bot"] = True
            current = [sample("a", received_at="2026-10-18T12:01:00.000Z")]
            late = [sample("b", "2026-10-18T23:59:59.000Z", "2026-10-19T00:00:02.000Z"),
                    sample("next", "2026-10-19T12:00:00.000Z"), sample("canary"), sample("wrong-type")]
            late[2]["meta"]["domain"] = "canary"
            late[3]["namespace"] = "0"  # JSON numeric strings do not satisfy the Avro long schema.
            inputs = []
            for name, rows in [("raw/history/dt=2026-10-18/a.jsonl.gz", history),
                               ("raw/stream/dt=2026-10-18/hour=12/a.jsonl.gz", current),
                               ("raw/stream/dt=2026-10-19/hour=00/a.jsonl.gz", late)]:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                with gzip.open(path, "wt", encoding="utf-8") as output:
                    for row in rows:
                        output.write(json.dumps(row) + "\n")
                inputs.append(path.as_posix())
            target = root / "clean/events/event_date=2026-10-18/events.parquet"
            target.parent.mkdir(parents=True)
            other = root / "clean/events/event_date=2026-10-17/events.parquet"
            other.parent.mkdir(parents=True)
            other.write_bytes(b"other partition remains untouched")
            con = duckdb.connect()
            try:
                con.execute("SET VARIABLE day = DATE '2026-10-18'")
                con.execute("SET VARIABLE raw_files = ?", [inputs])
                con.execute("SET VARIABLE clean_output = ?", [target.as_posix()])
                sql = (ROOT / "jobs/clean.sql").read_text(encoding="utf-8")
                con.execute(sql)
                rows = con.execute("SELECT event_key,length FROM clean_events_D ORDER BY event_key").fetchall()
                self.assertEqual(rows, [("a", None), ("b", None), ("c", None)])
                stats = con.execute("SELECT duplicate_D_rows_removed,late_stream_Dplus1_rows,history_received_late_rows "
                                    "FROM lab3_clean_stats").fetchone()
                self.assertEqual(stats, (1, 1, 2))
                before = target.read_bytes()
                execute_clean_sql(con, sql, inputs, '2026-10-18')
                self.assertEqual(target.read_bytes(), before)
                self.assertEqual(other.read_bytes(), b"other partition remains untouched")
                self.assertEqual(con.execute("SELECT invalid_reason,count(*) FROM lake_candidates "
                                             "WHERE invalid_reason IS NOT NULL GROUP BY invalid_reason ORDER BY invalid_reason").fetchall(),
                                 [("canary", 1), ("invalid_type", 1)])
            finally:
                con.close()

    def test_strict_iso_time_precision_and_matching_meta(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            good = sample('good', '2026-10-18T12:00:00.1230000Z')
            rows = [good, sample('bad-precision', '2026-10-18T12:00:00.1230001Z'),
                    sample('bad-received'), sample('bad-meta'), sample('mismatch'),
                    sample('bad-format', '2026-10-18 12:00:00+00:00'), sample('empty-type')]
            rows[2]['received_at'] = '2026-10-25T12:00:00.0000001Z'
            rows[3]['meta']['dt'] = '2026-10-18T12:00:00.0000001Z'
            rows[4]['meta']['dt'] = '2026-10-18T12:00:01.000Z'
            rows[6]['type'] = ''
            inputs = []
            for name, items in [('raw/history/dt=2026-10-18/a.jsonl.gz', rows),
                                ('raw/stream/dt=2026-10-19/hour=00/a.jsonl.gz',
                                 [sample('next', '2026-10-19T12:00:00Z')])]:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                with gzip.open(path, 'wt', encoding='utf-8') as output:
                    for row in items:
                        output.write(json.dumps(row) + '\n')
                inputs.append(path.as_posix())
            con = duckdb.connect()
            try:
                con.execute("SET VARIABLE day = DATE '2026-10-18'")
                con.execute('SET VARIABLE clean_output = ?', [(root / 'events.parquet').as_posix()])
                execute_clean_sql(con, (ROOT / 'jobs/clean.sql').read_text(encoding='utf-8'), inputs, '2026-10-18')
                self.assertEqual(con.execute('SELECT event_key FROM clean_events_D').fetchall(), [('good',)])
                invalid = dict(con.execute('SELECT invalid_reason,count(*) FROM lake_candidates '
                                           'WHERE invalid_reason IS NOT NULL GROUP BY invalid_reason').fetchall())
                self.assertEqual(invalid, dict(submillisecond_time=3, invalid_time_mismatch=1,
                                               invalid_time_format=1, invalid_type=1))
            finally:
                con.close()

    def test_terminal_day_is_pending_and_no_source_network_is_needed(self):
        manifest = raw_manifest([dict(Key="raw/history/dt=2026-10-18/a.jsonl.gz", Size=50),
                                 dict(Key="raw/stream/dt=2026-10-19/hour=00/a.jsonl.gz", Size=60)])
        plans = day_plan(manifest)
        self.assertEqual([(p["day"], p["status"]) for p in plans],
                         [("2026-10-18", "ready"), ("2026-10-19", "pending")])
        self.assertEqual(plans[-1]["reason"], "raw_Dplus1_absent")

    def test_standalone_sql_does_not_replace_day_without_raw_following_day(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / 'raw/history/dt=2026-10-18/a.jsonl.gz'
            path.parent.mkdir(parents=True)
            with gzip.open(path, 'wt', encoding='utf-8') as output:
                output.write(json.dumps(sample('one')) + '\n')
            target = root / 'events.parquet'
            target.write_bytes(b'previous result must survive')
            con = duckdb.connect()
            try:
                con.execute("SET VARIABLE day = DATE '2026-10-18'")
                con.execute('SET VARIABLE raw_files = ?', [[path.as_posix()]])
                con.execute('SET VARIABLE clean_output = ?', [target.as_posix()])
                with self.assertRaisesRegex(Exception, 'Raw D\\+1 is absent'):
                    con.execute((ROOT / 'jobs/clean.sql').read_text(encoding='utf-8'))
                self.assertEqual(target.read_bytes(), b'previous result must survive')
            finally:
                con.close()


if __name__ == "__main__":
    unittest.main()
