"""Checkpoint checks use only fake S3 bodies and mocked Docker subprocesses."""
import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'jobs'))
import lab4_checkpoint as job

PREFIX = '01a22f41-7250-7dc2-8618-1a312b66602b/'
METADATA = PREFIX + 'metadata/00032-current.gz.metadata.json'
STATE = dict(metadata_location='s3://lake/' + METADATA, snapshot_id=1234,
             snapshot_count=1, rows=42, unique_keys=42, non_null_bot=0)


class BoundedBody(io.BytesIO):
    def read(self, size=-1):
        if not 0 < size <= 1024 * 1024:
            raise AssertionError('download must use bounded chunks')
        return super().read(size)


class FakeS3:
    def __init__(self):
        self.data = {METADATA: b'current metadata bytes', PREFIX + 'metadata/00031-old.json': b'old metadata',
                     PREFIX + 'data/a.parquet': b'PAR1' + b'x' * (2 * 1024 * 1024) + b'PAR1',
                     'raw/history/dt=2026-10-12/a.jsonl.gz': b'raw must not be copied',
                     'clean/events/event_date=2026-10-12/a.parquet': b'clean must not be copied'}
        self.listed, self.downloaded, self.bodies = [], [], []

    def get_paginator(self, operation):
        assert operation == 'list_objects_v2'
        owner = self

        class Pages:
            def paginate(self, Bucket, Prefix):
                assert Bucket == 'lake'
                owner.listed.append(Prefix)
                rows = [dict(Key=key, Size=len(data), ETag=hashlib.md5(data).hexdigest())
                        for key, data in owner.data.items() if key.startswith(Prefix)]
                yield dict(Contents=rows[:1])
                yield dict(Contents=rows[1:])
        return Pages()

    def get_object(self, Bucket, Key):
        assert Bucket == 'lake'
        self.downloaded.append(Key)
        body = BoundedBody(self.data[Key])
        self.bodies.append(body)
        return dict(Body=body, ContentLength=len(self.data[Key]))


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.destination = self.root / 'lab4-final'
        self.archive = self.root / 'checkpoint.tar.gz'
        self.s3 = FakeS3()
        self.duck_calls, self.dump_calls = 0, 0
        self.change_after_copy = False
        self.fail_dump = False

    def subprocess(self, command, **options):
        if 'duckdb' in command:
            self.duck_calls += 1
            self.assertEqual(command[-2:], ['-json', '-bail'])
            self.assertEqual(options['input'], job.INSPECT_SQL)
            self.assertIn('WITH table_info AS MATERIALIZED', options['input'])
            self.assertIn('snapshot_info AS MATERIALIZED', options['input'])
            state = dict(STATE)
            if self.change_after_copy and self.duck_calls > 1:
                state['metadata_location'] = 's3://lake/' + PREFIX + 'metadata/new.json'
            return SimpleNamespace(returncode=0, stdout=json.dumps([state]), stderr='')
        self.assertIn('pg_dump', command)
        self.assertIn('--format=custom', command)
        self.assertNotEqual(options['stdout'], job.subprocess.PIPE)
        self.assertNotIn('text', options)  # dump bytes go straight to the private file
        self.dump_calls += 1
        options['stdout'].write(b'PGDMP\x00\x01binary-database-backup')
        return SimpleNamespace(returncode=1 if self.fail_dump else 0)

    def run_checkpoint(self):
        with patch.object(job.subprocess, 'run', side_effect=self.subprocess):
            return job.checkpoint(self.s3, self.destination, self.archive,
                                  context=dict(GITHUB_RUN_ID='123', GITHUB_SHA='abc'))

    def test_complete_table_and_binary_catalog_are_hashed_without_raw_or_secrets(self):
        result = self.run_checkpoint()
        manifest = json.loads((self.destination / 'manifest.json').read_text(encoding='utf-8'))
        self.assertEqual(result['objects'], 3)
        self.assertEqual(manifest['table_state'], STATE)
        self.assertEqual(manifest['table_prefix'], PREFIX)
        self.assertEqual(manifest['mode'], 'actual-existing-data')
        self.assertFalse(manifest['source_collection'])
        self.assertEqual(self.duck_calls, 2)
        self.assertEqual(self.dump_calls, 1)
        self.assertTrue(all(body.closed for body in self.s3.bodies))
        for item in manifest['objects']:
            expected = self.s3.data[item['key']]
            self.assertEqual(item['local_path'], 'warehouse/' + item['key'])
            self.assertEqual((self.destination / item['local_path']).read_bytes(), expected)
            self.assertEqual(item['sha256'], hashlib.sha256(expected).hexdigest())
        lines = ''.join(json.dumps({key: item[key] for key in ('key', 'bytes', 'sha256')},
                                   sort_keys=True, separators=(',', ':')) + '\n'
                        for item in manifest['objects'])
        self.assertEqual(manifest['warehouse_aggregate_sha256'], hashlib.sha256(lines.encode()).hexdigest())
        self.assertEqual(self.archive.with_name(self.archive.name + '.sha256').read_text().split()[0],
                         hashlib.sha256(self.archive.read_bytes()).hexdigest())
        with tarfile.open(self.archive, 'r:gz') as package:
            names = set(package.getnames())
        self.assertEqual(names, {'manifest.json', 'catalog.dump'} |
                         {'warehouse/' + key for key in self.s3.downloaded})
        self.assertFalse(any(name.startswith(('raw/', 'clean/')) or name.endswith(('.env', 'init.sql'))
                             for name in names))

    def test_existing_destination_or_archive_refused_before_any_docker_or_s3(self):
        for path in [self.destination, self.archive, self.archive.with_name(self.archive.name + '.sha256')]:
            with self.subTest(path=path):
                path.write_bytes(b'preserve existing file')
                with patch.object(job.subprocess, 'run') as command:
                    with self.assertRaises(FileExistsError):
                        job.checkpoint(self.s3, self.destination, self.archive)
                    command.assert_not_called()
                self.assertEqual(path.read_bytes(), b'preserve existing file')
                path.unlink()
        self.assertFalse(self.s3.listed)

    def test_current_uri_must_be_in_the_saved_table_prefix(self):
        self.s3.data.pop(METADATA)
        with self.assertRaisesRegex(ValueError, 'CURRENT metadata URI'):
            self.run_checkpoint()
        self.assertFalse(self.destination.exists())
        self.assertFalse(self.archive.exists())

    def test_change_during_export_never_publishes_manifest_or_archive(self):
        self.change_after_copy = True
        with self.assertRaisesRegex(ValueError, 'table changed'):
            self.run_checkpoint()
        self.assertFalse((self.destination / 'manifest.json').exists())
        self.assertFalse(self.archive.exists())

    def test_failed_binary_dump_never_publishes_success(self):
        self.fail_dump = True
        with self.assertRaisesRegex(RuntimeError, 'pg_dump failed'):
            self.run_checkpoint()
        self.assertFalse((self.destination / 'manifest.json').exists())
        self.assertFalse(self.archive.exists())

    def test_namespace_and_traversal_guards(self):
        for uri in ['s3://other/' + METADATA, 's3://lake/raw/x/metadata/current.json',
                    's3://lake/clean/x/metadata/current.json', 's3://lake/x/../y/metadata/current.json']:
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                job.table_prefix(uri)
        for key in [PREFIX + '../outside', PREFIX + 'data\\outside', PREFIX + 'data//bad',
                    'raw/history/a.gz']:
            with self.subTest(key=key), self.assertRaises(ValueError):
                job.safe_key(key, PREFIX)

    def test_actual_cli_decimal_snapshot_id_becomes_integer(self):
        state = dict(STATE, snapshot_id='2566205029943558239')
        result = SimpleNamespace(returncode=0, stdout=json.dumps([state]), stderr='')
        with patch.object(job.subprocess, 'run', return_value=result):
            actual = job.table_state()
        self.assertEqual(actual['snapshot_id'], 2566205029943558239)
        self.assertIs(type(actual['snapshot_id']), int)

    def test_noncanonical_snapshot_ids_and_unexpected_final_counters_are_rejected(self):
        invalid = [dict(snapshot_id=value) for value in ('-1', '0', '01', '+123', ' 123',
                   '123 ', '123.0', 'error', '１２３', True, 2**63)]
        invalid += [dict(snapshot_count=2), dict(snapshot_count='1'), dict(rows='42')]
        for change in invalid:
            with self.subTest(change=change):
                result = SimpleNamespace(returncode=0, stdout=json.dumps([dict(STATE, **change)]), stderr='')
                with patch.object(job.subprocess, 'run', return_value=result), self.assertRaises(ValueError):
                    job.table_state()


if __name__ == '__main__':
    unittest.main()
