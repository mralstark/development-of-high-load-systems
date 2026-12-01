"""No source access: a tiny tar models seven days and the history/record seam."""
from datetime import datetime, timedelta, timezone
import gzip
import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
from rebuild_history_lr1 import rebuild, iso


def row(key, when):
    return dict(event_key=key, event_time=iso(when), received_at=iso(when), source="wiki",
                wiki="enwiki", meta=dict(id=key, dt=iso(when), domain="en.wikipedia.org"))


class HistoryRebuildTests(unittest.TestCase):
    def make_tar(self, directory, rows, extra=()):
        archive = directory / "raw.tar"
        with tarfile.open(archive, "w") as tar:
            for layer, items in (("history", rows), ("stream", extra)):
                body = gzip.compress(b"".join((json.dumps(r)+"\n").encode() for r in items))
                member = tarfile.TarInfo(f"raw/{layer}/dt=2026-10-12/events.jsonl.gz")
                member.size = len(body)
                tar.addfile(member, io.BytesIO(body))
        return archive

    def full_rows(self, end):
        start = end - timedelta(days=7)
        rows = [row("first", start)]
        t = start.replace(minute=0) + timedelta(hours=1)
        while t < end:
            rows.append(row(iso(t), t))
            t += timedelta(hours=1)
        rows.append(row("last", end - timedelta(seconds=1)))
        return rows

    def test_seam_is_resliced_and_deduplicated_without_state_or_network(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            end = datetime(2026, 10, 19, 1, 45, tzinfo=timezone.utc)
            rows = self.full_rows(end)
            archive = self.make_tar(root, rows[:-2], [*rows[-2:], rows[0], row("excluded", end)])
            before = archive.read_bytes()
            output = root / "derivative"
            result = rebuild(archive, output, iso(end), segment_bytes=1000)
            self.assertEqual(result["unique_keys"], len(rows))
            self.assertEqual(result["counts"]["duplicate_rows_removed"], 1)
            self.assertEqual(result["source_contacts"], 0)
            self.assertEqual(result["history_from"], iso(end-timedelta(days=7)))
            self.assertFalse((output / "raw/state").exists())
            self.assertFalse((output / "INCOMPLETE").exists())
            self.assertEqual(before, archive.read_bytes())
            self.assertTrue(all(f["path"].startswith("raw/history/dt=") for f in result["files"]))
            with self.assertRaises(ValueError):
                rebuild(archive, output, iso(end))

    def test_incomplete_archive_is_not_published_as_ready(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            end = datetime(2026, 10, 19, tzinfo=timezone.utc)
            archive = self.make_tar(root, [row("one", end-timedelta(days=1))])
            with self.assertRaises(ValueError):
                rebuild(archive, root / "partial", iso(end))
            self.assertTrue((root / "partial/INCOMPLETE").exists())
            self.assertFalse((root / "partial/manifest.json").exists())

    def test_refuses_active_raw_as_destination(self):
        active = Path(__file__).resolve().parents[1] / "data/raw/derived"
        with self.assertRaises(ValueError):
            rebuild(Path(__file__).resolve(), active, "2026-10-19T00:00:00Z")

    def test_invalid_saved_utc_is_rejected_and_temporary_database_is_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            end = datetime(2026, 10, 19, tzinfo=timezone.utc)
            bad = row("one", end-timedelta(days=1))
            bad["received_at"] = "2026-10-18T03:00:00.000+03:00"
            archive = self.make_tar(root, [bad])
            with self.assertRaisesRegex(ValueError, "canonical UTC"):
                rebuild(archive, root / "invalid", iso(end))
            self.assertEqual(list((root / "invalid").glob("dedup-*")), [])
