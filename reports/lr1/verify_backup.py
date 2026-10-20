"""Independently restore the raw archive and reproduce the frozen 24 h result."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tarfile
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'jobs'))
from measure_lr1 import measure

evidence = ROOT / 'data/evidence'
expected = json.loads((ROOT / 'reports/lr1/measurement-24h.json').read_text())
archive = Path('/mnt/e/CodexLabs/variant025/backups/raw-2026-10-20T020347Z.tar')
started = time.monotonic()
h = hashlib.sha256()
with archive.open('rb') as stream:
    for chunk in iter(lambda: stream.read(1048576), b''):
        h.update(chunk)
with tempfile.TemporaryDirectory(prefix='lr1-raw-restore-') as temporary:
    destination = Path(temporary)
    with tarfile.open(archive) as tar:
        for member in tar.getmembers():
            target = destination / member.name
            if (not target.resolve().is_relative_to(destination.resolve()) or
                    Path(member.name).parts[0] != 'raw' or
                    not (member.isfile() or member.isdir())):
                raise ValueError('Unexpected archive member')
        tar.extractall(destination, filter='data')
    raw = destination / 'raw'
    db = sqlite3.connect(raw / 'state/collector.sqlite3')
    db.execute('PRAGMA cache_size=-4096')
    integrity = db.execute('PRAGMA integrity_check').fetchone()[0]
    assert integrity == 'ok', integrity
    files = db.execute('SELECT path,sha256,gzip_bytes,rows FROM files').fetchall()
    indexed = set()
    for name, digest, length, rows in files:
        path = (raw / name).resolve()
        assert path.is_relative_to(raw.resolve())
        indexed.add(path)
        assert path.stat().st_size == length
        actual = hashlib.sha256()
        with path.open('rb') as stream:
            for chunk in iter(lambda: stream.read(1048576), b''):
                actual.update(chunk)
        assert actual.hexdigest() == digest, name
    assert indexed == set(p.resolve() for p in raw.rglob('*.jsonl.gz'))
    backup_rows = db.execute('SELECT mode,sum(rows),count(*) FROM files GROUP BY mode').fetchall()
    # Backup was made just after the measurement and can contain later files.
    # Select the exact committed observation IDs used by the frozen report.
    later = db.execute('SELECT f.path FROM files f JOIN observations o ON f.observation=o.id '
                       'WHERE o.mode=? AND o.end>?', ('record', expected['observation_to'])).fetchall()
    for (name,) in later:
        path = (raw / name).resolve()
        assert path.is_relative_to(raw.resolve())
        path.unlink()
    db.execute('DELETE FROM observations WHERE mode=? AND end>?',
               ('record', expected['observation_to']))
    db.commit()
    db.close()
    actual = measure(raw)
    for key in ('observation_from', 'observation_to', 'wall_seconds',
                'committed_observation_seconds', 'counters', 'stream', 'history',
                'counters_match_closed_files', 'history_covered', 'ready_for_daily_report'):
        assert actual[key] == expected[key], key
    assert actual['ready_for_daily_report']
    result = dict(checked_at=datetime.now(timezone.utc).isoformat(), archive=str(archive),
                  archive_bytes=archive.stat().st_size, sha256=h.hexdigest(),
                  sqlite_integrity=integrity, indexed_files_verified=len(files),
                  all_gzip_hashes_match=True, backup_rows=backup_rows,
                  later_stream_files_excluded=len(later),
                  reproduced_measurement_exactly=True,
                  elapsed_seconds=round(time.monotonic()-started, 3))
    (evidence / 'backup-verification.json').write_text(json.dumps(result, indent=2))
    print(json.dumps(result), flush=True)
