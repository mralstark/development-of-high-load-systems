"""Build a separate seven-day slice from an existing raw tar; never contacts a source."""
import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
from pathlib import Path, PurePosixPath
import sqlite3
import tarfile
import tempfile


def utc(value):
    if not isinstance(value, str):
        raise ValueError("time must be an ISO timestamp")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("time must include a timezone")
    return parsed.astimezone(timezone.utc)


def iso(value):
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1048576), b""):
            h.update(block)
    return h.hexdigest()


def rebuild(archive, destination, anchor, segment_bytes=16 * 1024 * 1024):
    archive, destination = Path(archive).resolve(), Path(destination).resolve()
    if destination.exists():
        raise ValueError("destination must be a new directory; existing evidence is never replaced")
    active_raw = (Path(__file__).resolve().parents[1] / "data/raw").resolve()
    if destination == active_raw or destination.is_relative_to(active_raw):
        raise ValueError("refuse a destination in active raw")
    if segment_bytes <= 0:
        raise ValueError("segment size must be positive")
    end, start = utc(anchor), utc(anchor) - timedelta(days=7)
    source_hash = digest(archive)
    destination.mkdir(parents=True)
    marker = destination / "INCOMPLETE"
    marker.write_text("Derived local slice is not ready until manifest.json is published.\n")
    counts, types, hours = Counter(), Counter(), Counter()
    files, minimum, maximum = [], None, None
    current = handle = gz = None
    current_day = None
    current_bytes = current_rows = total_json = 0

    def close_segment():
        nonlocal handle, gz, current
        if gz is None:
            return
        gz.close()
        handle.close()
        ready = current.with_suffix("")  # only remove .part
        current.replace(ready)
        files.append(dict(path=ready.relative_to(destination).as_posix(),
                          rows=current_rows, json_bytes=current_bytes,
                          gzip_bytes=ready.stat().st_size, sha256=digest(ready)))
        gz = handle = current = None

    try:
        # This temporary index belongs to the derivative, never to active raw/state.
        with tempfile.TemporaryDirectory(prefix="dedup-", dir=destination) as tmp, closing(
                sqlite3.connect(Path(tmp) / "keys.sqlite3")) as db:
            db.execute("PRAGMA cache_size=-4096")
            db.execute("CREATE TABLE keys(k TEXT PRIMARY KEY) WITHOUT ROWID")
            with tarfile.open(archive, mode="r|*") as tar:
                for member in tar:
                    parts = PurePosixPath(member.name).parts
                    if (not member.isfile() or not member.name.endswith(".jsonl.gz") or
                            len(parts) < 3 or parts[0] != "raw" or parts[1] not in ("history", "stream")):
                        continue
                    counts["source_gzip_files"] += 1
                    with tar.extractfile(member) as compressed, gzip.GzipFile(fileobj=compressed) as lines:
                        while True:
                            line = lines.readline(2 * 1024 * 1024 + 1)
                            if not line:
                                break
                            if len(line) > 2 * 1024 * 1024:
                                raise ValueError("oversized JSON line")
                            item = json.loads(line)
                            counts["read_rows"] += 1
                            event = utc(item["event_time"])
                            if not start <= event < end:
                                continue
                            key = item.get("event_key")
                            if (not isinstance(key, str) or not key or item.get("wiki") != "enwiki" or
                                    item.get("source") != "wiki" or key != item.get("meta", {}).get("id") or
                                    item.get("meta", {}).get("domain") == "canary"):
                                raise ValueError("in-scope row violates variant 025 contract")
                            received = utc(item["received_at"])
                            if iso(event) != item["event_time"] or iso(received) != item["received_at"]:
                                raise ValueError("event_time and received_at must be canonical UTC milliseconds with Z")
                            try:
                                db.execute("INSERT INTO keys VALUES(?)", (key,))
                            except sqlite3.IntegrityError:
                                counts["duplicate_rows_removed"] += 1
                                continue
                            day = event.strftime("%Y-%m-%d")
                            if gz is not None and (current_day != day or current_bytes >= segment_bytes):
                                close_segment()
                            if gz is None:
                                directory = destination / "raw/history" / ("dt=" + day)
                                directory.mkdir(parents=True, exist_ok=True)
                                current = directory / (f"derived-{len(files):05d}.jsonl.gz.part")
                                handle = current.open("xb")
                                gz = gzip.GzipFile(fileobj=handle, filename="", mode="wb", mtime=0, compresslevel=6)
                                current_day, current_bytes, current_rows = day, 0, 0
                            if not line.endswith(b"\n"):
                                line += b"\n"
                            gz.write(line)
                            current_bytes += len(line)
                            total_json += len(line)
                            current_rows += 1
                            counts["selected_rows"] += 1
                            counts["from_" + parts[1]] += 1
                            types[str(item.get("type"))] += 1
                            hours[event.strftime("%Y-%m-%dT%H")] += 1
                            minimum, maximum = min(minimum or event, event), max(maximum or event, event)
                    db.commit()
            close_segment()
        if not counts["selected_rows"]:
            raise ValueError("no rows in requested range")
        full_hour = start.replace(minute=0, second=0, microsecond=0)
        if full_hour < start:
            full_hour += timedelta(hours=1)
        missing = []
        while full_hour + timedelta(hours=1) <= end:
            if not hours[full_hour.strftime("%Y-%m-%dT%H")]:
                missing.append(iso(full_hour))
            full_hour += timedelta(hours=1)
        edges = minimum <= start + timedelta(minutes=30) and maximum >= end - timedelta(minutes=30)
        if missing or not edges:
            raise ValueError("available archive does not cover the requested hours/edges")
        result = dict(kind="derived-history-local-only", variant=25, filter="enwiki",
                      source_archive=str(archive), source_archive_bytes=archive.stat().st_size,
                      source_archive_sha256=source_hash, history_from=iso(start), history_to=iso(end),
                      anchor_definition="start of the first committed record observation",
                      counts=dict(counts), unique_keys=counts["selected_rows"],
                      min_event_time=iso(minimum), max_event_time=iso(maximum),
                      event_types=dict(types), event_hour_counts=dict(sorted(hours.items())),
                      missing_full_event_hours=missing, history_edges_covered=bool(edges),
                      json_bytes=total_json, gzip_bytes=sum(f["gzip_bytes"] for f in files),
                      files=files, source_contacts=0, active_raw_modified=False,
                      limitation="Nonempty hours and edge proximity do not prove every source event was delivered.")
        (destination / "manifest.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        marker.unlink()
        return result
    finally:
        if gz is not None:
            gz.close()
        if handle is not None:
            handle.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--record-start", required=True)
    args = parser.parse_args()
    result = rebuild(args.archive, args.destination, args.record_start)
    print(json.dumps({k: result[k] for k in ("history_from", "history_to", "counts", "gzip_bytes")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
