"""LR2 format contracts on synthetic records; no Wikimedia/Docker calls."""
from datetime import datetime, timezone
import gzip
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'schemas'))
sys.path.insert(0,str(ROOT/'jobs'))
from event_model import normalize_typed, timestamp


def sample(key="a", event_day="2026-10-18", received_day="2026-10-19"):
    event_time=event_day+"T12:00:00.123Z"
    return dict(event_key=key,event_time=event_time,received_at=received_day+"T02:00:00.456Z",
                source="wiki",wiki="enwiki",type="log",meta=dict(id=key,dt=event_time,domain="en.wikipedia.org"),
                namespace=0,title="Local example",minor=False,bot=True,timestamp=1792324800)


class ProjectionTests(unittest.TestCase):
    def test_missing_page_sizes_stay_null_and_bot_is_only_v2(self):
        raw=sample()
        v1,v2=normalize_typed(raw,"v1"),normalize_typed(raw,"v2")
        self.assertIsNone(v1['length'])
        self.assertNotIn('bot',v1)
        self.assertTrue(v2['bot'])
        self.assertEqual(v1['event_time'].tzinfo,timezone.utc)
        self.assertEqual(v1['event_time'].microsecond,123000)

    def test_no_string_integer_boolean_or_time_precision_coercion(self):
        for field,value in [('namespace','0'),('namespace',True),('minor','false'),('bot',1)]:
            raw=sample();raw[field]=value
            with self.subTest(field=field,value=value),self.assertRaises(ValueError):
                normalize_typed(raw,'v2')
        with self.assertRaises(ValueError):timestamp('2026-10-18T12:00:00.1230001Z','event_time')
        with self.assertRaises(ValueError):timestamp('2026-10-18T12:00:00','event_time')


@unittest.skipUnless(importlib.util.find_spec('fastavro'), 'install schemas/requirements.txt for Avro checks')
class AvroTests(unittest.TestCase):
    def test_both_compatibility_directions(self):
        from check import compatibility
        result=compatibility(sample())
        self.assertIn('backward',result['old_writer_new_reader'])
        self.assertIn('forward',result['new_writer_old_reader'])

    def test_hour_roundtrip_retains_typed_projection(self):
        from check import check_hour
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);source=root/'raw/stream/dt=2026-10-19/hour=02'
            source.mkdir(parents=True)
            with gzip.open(source/'events.jsonl.gz','wt',encoding='utf-8') as stream:
                for key in ('a','b'):stream.write(json.dumps(sample(key))+"\n")
            result=check_hour(root/'raw','2026-10-19T02',root/'output/hour.avro')
            self.assertEqual(result['accepted_rows'],2)
            self.assertTrue(result['all_events_passed'])
            self.assertTrue(result['roundtrip_matches_typed_projection'])
            self.assertGreater(result['avro_bytes'],0)


@unittest.skipUnless(importlib.util.find_spec('duckdb'), 'install schemas/requirements.txt for DuckDB checks')
class ParquetTests(unittest.TestCase):
    def test_completed_conversion_survives_later_failure_in_partial_report(self):
        from lab2_run import main
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for layer,day,key in [('history','2026-10-18','a'),('stream','2026-10-19','b')]:
                source=root/'raw'/layer;source.mkdir(parents=True)
                with gzip.open(source/'events.jsonl.gz','wt',encoding='utf-8') as stream:
                    stream.write(json.dumps(sample(key,day))+"\n")
            report=root/'report.json'
            with patch('lab2_run.inspection',side_effect=RuntimeError('simulated later failure')):
                with self.assertRaisesRegex(RuntimeError,'simulated later failure'):
                    main(['--raw',str(root/'raw'),'--parquet',str(root/'parquet/events'),
                          '--report',str(report),'--day','2026-10-18'])
            saved=json.loads(report.with_suffix('.partial.json').read_text(encoding='utf-8'))
            self.assertEqual(saved['status'],'failed')
            self.assertEqual(saved['failure']['stage'],'inspection')
            self.assertEqual(saved['conversion']['parquet_rows'],2)
            self.assertTrue(saved['conversion']['repeat_did_not_append'])
            self.assertFalse(report.exists())

    def test_mixed_versions_preserve_old_files_and_repeated_run_has_no_duplicates(self):
        from lab2_run import connect,conversion,benchmarks,inspection
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for layer,day,key in [('history','2026-10-18','a'),('stream','2026-10-19','b')]:
                source=root/'raw'/layer;source.mkdir(parents=True)
                with gzip.open(source/'events.jsonl.gz','wt',encoding='utf-8') as stream:
                    stream.write(json.dumps(sample(key,day))+"\n")
            output=root/'parquet/events';con=connect(root/'tmp')
            try:
                report=conversion(con,root/'raw',output)
                self.assertEqual(report['raw_rows'],2)
                self.assertEqual(report['parquet_rows'],2)
                self.assertTrue(report['old_physical_files_have_no_bot'])
                self.assertTrue(report['old_bot_values_null'])
                self.assertTrue(report['repeat_did_not_append'])
                measured=benchmarks(con,root/'raw',output,'2026-10-18')
                self.assertTrue(measured['results_equal'])
                self.assertEqual(len(measured['raw']['seconds']),3)
                self.assertTrue(inspection(con,root.glob('raw/*/*.jsonl.gz'))['inferred_fields'])
            finally:con.close()


if __name__=='__main__':unittest.main()
