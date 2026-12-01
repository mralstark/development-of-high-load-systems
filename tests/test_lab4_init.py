"""Connection generation checks use dummy settings and never contact services."""
import os
from pathlib import Path
import stat
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'jobs'))
from lab4_init import read_settings, render_init, write_init

SETTINGS = dict(S3_ENDPOINT='http://s3:9000', S3_REGION='stand', S3_ACCESS_KEY="dummy'access",
                S3_SECRET_KEY='dummy-secret', CATALOG_URI='http://catalog:8181/catalog',
                CATALOG_WAREHOUSE='lake')


class InitTests(unittest.TestCase):
    def test_only_named_env_values_and_sql_quoting(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / '.env'
            lines = ['COLLECTOR_MODE=record'] + [key + '=' + value for key, value in SETTINGS.items()]
            path.write_text('\n'.join(lines), encoding='utf-8')
            settings = read_settings(path)
            self.assertEqual(settings, SETTINGS)
            text = render_init(settings)
            self.assertIn("KEY_ID 'dummy''access'", text)
            self.assertIn("ENDPOINT 's3:9000'", text)
            self.assertIn("ATTACH 'lake' AS lake", text)
            self.assertNotIn('COLLECTOR', text)

    def test_private_file_refuses_unrequested_overwrite(self):
        with tempfile.TemporaryDirectory() as temporary:
            target = Path(temporary) / 'data/duckdb/init.sql'
            write_init(SETTINGS, target)
            before = target.read_bytes()
            with self.assertRaises(FileExistsError):
                write_init(dict(SETTINGS, S3_SECRET_KEY='another-dummy'), target)
            self.assertEqual(target.read_bytes(), before)
            write_init(dict(SETTINGS, S3_SECRET_KEY='another-dummy'), target, force=True)
            self.assertIn('another-dummy', target.read_text(encoding='utf-8'))
            if os.name == 'posix':
                self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o600)

    def test_bad_endpoint_rejected_before_private_file_is_created(self):
        with tempfile.TemporaryDirectory() as temporary:
            target = Path(temporary) / 'init.sql'
            with self.assertRaises(ValueError):
                write_init(dict(SETTINGS, S3_ENDPOINT='http://s3:9000/path'), target)
            self.assertFalse(target.exists())


if __name__ == '__main__':
    unittest.main()
