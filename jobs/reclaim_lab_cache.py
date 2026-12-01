"""Discard clean page cache for this lab's raw files; never use global drop_caches."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def reclaim(raw):
    count = logical_bytes = 0
    for path in raw.rglob("*"):
        if not path.is_file() or path.is_symlink():
            continue
        if not (path.name.endswith(".jsonl.gz") or ".sqlite3" in path.name):
            continue
        try:
            fd = os.open(path, os.O_RDONLY)
        except FileNotFoundError:
            continue
        try:
            # This is an advisory eviction of clean pages, not deletion or
            # modification. Dirty pages and active mappings stay protected.
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            logical_bytes += os.fstat(fd).st_size
            count += 1
        finally:
            os.close(fd)
    return dict(ts=datetime.now(timezone.utc).isoformat(), files_advised=count,
                logical_file_bytes=logical_bytes, scope=str(raw),
                note="Logical bytes advised are not a measurement of physical RAM reclaimed.")


if __name__ == "__main__":
    result = reclaim(ROOT / "data" / "raw")
    evidence = ROOT / "data" / "evidence" / "cache-reclaim.jsonl"
    with evidence.open("a") as output:
        output.write(json.dumps(result) + "\n")
    print(json.dumps(result))
