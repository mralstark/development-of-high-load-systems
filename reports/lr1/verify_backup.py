"""Restore a private raw archive to temporary storage and reproduce frozen evidence.

Importing this module performs no I/O. Neither the source archive nor active raw
is modified; range trimming is confined to the newly extracted temporary copy.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path, PurePosixPath
import sqlite3
import sys
import tarfile
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "jobs"))
from check_lr1 import utc_bound
from measure_lr1 import measure, validate_output, write_measurement


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1048576), b""):
            h.update(chunk)
    return h.hexdigest()


def safe_raw_path(raw, name):
    path = (raw / name).resolve()
    require(path.is_relative_to(raw.resolve()) and path != raw.resolve(), "indexed path escaped raw root")
    return path


def extract_raw(archive, destination):
    with tarfile.open(archive) as tar:
        for member in tar.getmembers():
            name = PurePosixPath(member.name)
            require(bool(name.parts) and name.parts[0] == "raw" and not name.is_absolute()
                    and ".." not in name.parts and "\\" not in member.name
                    and (member.isfile() or member.isdir()), "unexpected archive member")
        tar.extractall(destination, filter="data")


def trim_snapshot(raw, db, observation_from, observation_to):
    """Select whole committed observations, including intervals without a file."""
    begin, finish = utc_bound(observation_from, "observation FROM"), utc_bound(observation_to, "observation TO")
    require(begin < finish, "measurement interval must satisfy FROM < TO")
    outside = []
    for identity, start, end in db.execute("SELECT id,start,end FROM observations WHERE mode='record'"):
        start, end = utc_bound(start, "observation start"), utc_bound(end, "observation end")
        require(start <= end, "invalid committed observation")
        if start >= begin and end <= finish:
            continue
        require(end <= begin or start >= finish,
                "requested boundary cuts a committed observation; exact frozen reproduction needs whole observations")
        outside.append(identity)
    orphans = db.execute("SELECT f.path FROM files f LEFT JOIN observations o ON f.path=o.id "
                         "WHERE f.mode='record' AND o.id IS NULL").fetchall()
    require(not orphans, "record file has no matching committed observation")
    removed = 0
    with db:
        for identity in outside:
            # files.observation is JSON, not an observation ID. File IDs are paths.
            files = db.execute("SELECT f.path FROM files f JOIN observations o ON f.path=o.id "
                               "WHERE o.id=? AND o.mode='record'", (identity,)).fetchall()
            for (name,) in files:
                safe_raw_path(raw, name).unlink()
                db.execute("DELETE FROM files WHERE path=?", (name,))
                removed += 1
            # Filtered-only observations have no file but must still be excluded.
            db.execute("DELETE FROM observations WHERE id=?", (identity,))
    return removed, len(outside)


def compare_saved(actual, expected, name="result"):
    """Old immutable JSON need not contain fields added by a newer validator."""
    if isinstance(expected, dict):
        require(isinstance(actual, dict), f"frozen result differs: {name}")
        for key, value in expected.items():
            require(key in actual, f"frozen result missing: {name}.{key}")
            compare_saved(actual[key], value, name + "." + key)
    else:
        require(actual == expected, f"frozen result differs: {name}")


def verify_backup(archive, expected, temp_dir=None):
    archive = Path(archive).resolve()
    require(archive.is_file(), "raw archive does not exist")
    if temp_dir is not None:
        temp_dir = Path(temp_dir).resolve()
        require(temp_dir.is_dir(), "--temp-dir must name an existing temporary parent directory")
        require(not temp_dir.is_relative_to((ROOT / "data/raw").resolve()),
                "temporary extraction must stay outside the active raw directory")
    expected = json.loads(Path(expected).read_text(encoding="utf-8")) if not isinstance(expected, dict) else expected
    started = time.monotonic()
    archive_hash = digest(archive)
    with tempfile.TemporaryDirectory(prefix="lr1-raw-restore-", dir=temp_dir) as temporary:
        destination = Path(temporary)
        extract_raw(archive, destination)
        raw = destination / "raw"
        database = raw / "state/collector.sqlite3"
        require(database.is_file(), "archive has no collector SQLite state")
        db = sqlite3.connect(database)
        db.execute("PRAGMA cache_size=-4096")
        db.execute("PRAGMA foreign_keys=ON")
        try:
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
            require(integrity == "ok", "restored SQLite integrity check failed")
            files = db.execute("SELECT path,sha256,gzip_bytes FROM files").fetchall()
            indexed = set()
            for name, saved_hash, length in files:
                path = safe_raw_path(raw, name)
                indexed.add(path)
                require(path.is_file() and path.stat().st_size == length, "indexed gzip size/file differs")
                require(digest(path) == saved_hash, "indexed gzip hash differs")
            require(indexed == {p.resolve() for p in raw.rglob("*.jsonl.gz")}, "archive index and gzip set differ")
            backup_rows = db.execute("SELECT mode,sum(rows),count(*) FROM files GROUP BY mode").fetchall()
            removed_files, removed_observations = trim_snapshot(
                raw, db, expected["observation_from"], expected["observation_to"])
        finally:
            db.close()
        actual = measure(raw)
        for key in ("observation_from", "observation_to", "wall_seconds", "committed_observation_seconds",
                    "counters", "stream", "history", "counters_match_closed_files", "history_covered",
                    "ready_for_daily_report"):
            compare_saved(actual[key], expected[key], key)
        require(actual["ready_for_daily_report"], "frozen result does not satisfy full-day acceptance")
        return dict(checked_at=datetime.now(timezone.utc).isoformat(), archive=str(archive),
                    archive_bytes=archive.stat().st_size, sha256=archive_hash,
                    sqlite_integrity=integrity, indexed_files_verified=len(files),
                    all_gzip_hashes_match=True, backup_rows=backup_rows,
                    later_stream_files_excluded=removed_files,
                    excluded_observations=removed_observations,
                    reproduced_measurement_exactly=True,
                    elapsed_seconds=round(time.monotonic() - started, 3))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path,
                        default=Path("/mnt/e/CodexLabs/variant025/backups/raw-2026-10-20T020347Z.tar"))
    parser.add_argument("--expected", type=Path, default=ROOT / "reports/lr1/measurement-24h.json")
    parser.add_argument("--temp-dir", type=Path, help="existing parent for an automatically cleaned temporary copy")
    parser.add_argument("--output", type=Path, help="new verification result; frozen evidence cannot be overwritten")
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    output = args.output or ROOT / "data/evidence" / (
        "backup-review-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ") + ".json")
    try:
        require(output.resolve() not in {args.archive.resolve(), args.expected.resolve()},
                "verification output must not replace archive or expected evidence")
        validate_output(output, args.overwrite)
        result = verify_backup(args.archive, args.expected, args.temp_dir)
        write_measurement(result, output, args.overwrite)
    except (ValueError, KeyError, OSError, sqlite3.Error, tarfile.TarError) as exc:
        parser.error(str(exc))
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
