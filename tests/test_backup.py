"""Offline backup regression checks; no archive/source services are contacted."""
import importlib.util
import io
import json
from pathlib import Path
import sqlite3
import tarfile
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("lr1_verify_backup", ROOT / "reports/lr1/verify_backup.py")
backup = importlib.util.module_from_spec(spec)
spec.loader.exec_module(backup)


class BackupTests(unittest.TestCase):
    def make_database(self, raw):
        db = sqlite3.connect(":memory:")
        db.executescript("""
            CREATE TABLE files(path TEXT PRIMARY KEY, mode TEXT, observation TEXT);
            CREATE TABLE observations(id TEXT PRIMARY KEY, mode TEXT, start TEXT, end TEXT, counters TEXT);
        """)
        return db

    def test_later_file_and_filtered_only_observation_are_excluded(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw = Path(temporary)
            db = self.make_database(raw)
            kept = "stream/dt=2026-10-17/hour=00/kept.jsonl.gz"
            later = "stream/dt=2026-10-17/hour=01/later.jsonl.gz"
            for name, start, end in [(kept, "00:00:00", "01:00:00"), (later, "01:00:00", "02:00:00")]:
                path = raw / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"synthetic segment")
                # The JSON is deliberately not equal to observation.id.
                db.execute("INSERT INTO files VALUES(?,?,?)", (name, "record", json.dumps({"got": 1})))
                db.execute("INSERT INTO observations VALUES(?,?,?,?,?)", (
                    name, "record", "2026-10-17T" + start + "Z", "2026-10-17T" + end + "Z", "{}"))
            db.execute("INSERT INTO observations VALUES(?,?,?,?,?)", (
                "filtered-only", "record", "2026-10-17T02:00:00Z", "2026-10-17T03:00:00Z", "{\"filtered\": 3}"))
            db.commit()
            removed, observations = backup.trim_snapshot(raw, db, "2026-10-17T00:00:00Z", "2026-10-17T01:00:00Z")
            self.assertEqual((removed, observations), (1, 2))
            self.assertTrue((raw / kept).is_file())
            self.assertFalse((raw / later).exists())
            self.assertEqual(db.execute("SELECT id FROM observations").fetchall(), [(kept,)])
            self.assertEqual(db.execute("SELECT path FROM files").fetchall(), [(kept,)])
            db.close()

    def test_boundary_inside_observation_is_rejected_before_removal(self):
        with tempfile.TemporaryDirectory() as temporary:
            db = self.make_database(Path(temporary))
            db.execute("INSERT INTO observations VALUES(?,?,?,?,?)", (
                "partial", "record", "2026-10-17T00:00:00Z", "2026-10-17T02:00:00Z", "{}"))
            db.commit()
            with self.assertRaisesRegex(ValueError, "cuts a committed observation"):
                backup.trim_snapshot(Path(temporary), db, "2026-10-17T00:00:00Z", "2026-10-17T01:00:00Z")
            self.assertEqual(db.execute("SELECT count(*) FROM observations").fetchone()[0], 1)
            db.close()

    def test_extract_refuses_parent_traversal_and_links(self):
        for name, link in [("raw/../../escape", False), ("raw/state/link", True)]:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                archive = root / "bad.tar"
                with tarfile.open(archive, "w") as tar:
                    member = tarfile.TarInfo(name)
                    if link:
                        member.type = tarfile.SYMTYPE
                        member.linkname = "../../escape"
                        tar.addfile(member)
                    else:
                        member.size = 1
                        tar.addfile(member, io.BytesIO(b"x"))
                target = root / "unpacked"
                target.mkdir()
                before = archive.read_bytes()
                with self.assertRaisesRegex(ValueError, "unexpected archive member"):
                    backup.extract_raw(archive, target)
                self.assertEqual(list(target.iterdir()), [])
                self.assertEqual(archive.read_bytes(), before)

    def test_saved_comparison_allows_new_validator_fields_but_detects_changed_data(self):
        backup.compare_saved({"rows": 10, "new_check": True}, {"rows": 10})
        with self.assertRaisesRegex(ValueError, "frozen result differs"):
            backup.compare_saved({"rows": 11}, {"rows": 10})


if __name__ == "__main__":
    unittest.main()
