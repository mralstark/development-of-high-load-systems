"""Stream audit of closed LR1 files; never reads .env or assumes empty means OK."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import gzip
import json
from pathlib import Path
import sqlite3
import tempfile


def audit(raw: Path, layer: str, day: str | None):
    root = raw / layer
    if day:
        datetime.strptime(day, "%Y-%m-%d")
        root = root / ("dt=" + day)
    files = sorted(root.rglob("*.jsonl.gz"))
    count = size_json = size_gzip = errors = duplicate_rows = 0
    types = Counter()
    hours = Counter()
    minimum = maximum = first_received = last_received = None
    with tempfile.TemporaryDirectory(prefix="lr1-audit-") as tmp:
        db = sqlite3.connect(str(Path(tmp) / "keys.sqlite3"))
        db.execute("CREATE TABLE keys(k TEXT PRIMARY KEY) WITHOUT ROWID")
        for path in files:
            size_gzip += path.stat().st_size
            with gzip.open(path, "rb") as f:
                for line in f:
                    size_json += len(line)
                    item = json.loads(line)
                    count += 1
                    key, t, r = item.get("event_key"), item.get("event_time"), item.get("received_at")
                    valid = (isinstance(key, str) and key and item.get("wiki") == "enwiki"
                             and item.get("source") == "wiki" and item.get("meta", {}).get("domain") != "canary")
                    valid = valid and key == item.get("meta", {}).get("id")
                    try:
                        dt = datetime.fromisoformat(t.replace("Z", "+00:00"))
                        received = datetime.fromisoformat(r.replace("Z", "+00:00"))
                        valid = valid and t.endswith("Z") and r.endswith("Z")
                        valid = valid and dt.utcoffset().total_seconds() == 0 and received.utcoffset().total_seconds() == 0
                        valid = valid and len(t.split(".")[-1]) == 4
                        expected = ("dt=" + r[:10], "hour=" + r[11:13]) if layer == "stream" else ("dt=" + t[:10],)
                        valid = valid and all(p in path.parts for p in expected)
                    except (TypeError, ValueError, AttributeError):
                        valid = False
                    if not valid:
                        errors += 1
                    if key:
                        try:
                            db.execute("INSERT INTO keys VALUES(?)", (key,))
                        except sqlite3.IntegrityError:
                            duplicate_rows += 1
                    if isinstance(t, str):
                        minimum, maximum = min(minimum or t, t), max(maximum or t, t)
                        hours[t[:13]] += 1
                    if isinstance(r, str):
                        first_received, last_received = min(first_received or r, r), max(last_received or r, r)
                    types[str(item.get("type"))] += 1
            db.commit()
        unique = db.execute("SELECT count(*) FROM keys").fetchone()[0]
        db.close()
    return dict(layer=layer, day=day, files=len(files), rows=count, unique_keys=unique,
                duplicate_rows=duplicate_rows, invalid_rows=errors, json_bytes=size_json,
                gzip_bytes=size_gzip, compression_ratio=round(size_json/size_gzip, 3) if size_gzip else None,
                min_event_time=minimum, max_event_time=maximum, first_received=first_received,
                last_received=last_received, event_types=dict(types), event_hour_counts=dict(sorted(hours.items())),
                valid=bool(files and count and not errors and not duplicate_rows))


def check_history_coverage(result, start, end):
    start = datetime.fromisoformat(start.replace("Z", "+00:00"))
    end = datetime.fromisoformat(end.replace("Z", "+00:00"))
    if start.tzinfo is None or end.tzinfo is None or start >= end:
        raise ValueError("history bounds must be ordered and timezone aware")
    missing = []
    hour = start.replace(minute=0, second=0, microsecond=0)
    if hour < start:
        hour += timedelta(hours=1)
    while hour + timedelta(hours=1) <= end:
        if not result["event_hour_counts"].get(hour.astimezone(timezone.utc).isoformat()[:13]):
            missing.append(hour.isoformat())
        hour += timedelta(hours=1)
    first, last = result["min_event_time"], result["max_event_time"]
    edges = bool(first and last and
                 datetime.fromisoformat(first.replace("Z", "+00:00")) <= start + timedelta(minutes=30) and
                 datetime.fromisoformat(last.replace("Z", "+00:00")) >= end - timedelta(minutes=30))
    result.update(history_from=start.isoformat(), history_to=end.isoformat(),
                  missing_full_event_hours=missing, history_edges_covered=edges)
    result["valid"] = result["valid"] and edges and not missing


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", type=Path, default=Path("data/raw"))
    parser.add_argument("--layer", choices=["stream", "history", "both"], default="both")
    parser.add_argument("--day")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--history-from")
    parser.add_argument("--history-to")
    args = parser.parse_args()
    if bool(args.history_from) != bool(args.history_to):
        parser.error("provide both --history-from and --history-to")
    layers = ["stream", "history"] if args.layer == "both" else [args.layer]
    result = dict(checked_at=datetime.now(timezone.utc).isoformat(),
                  results=[audit(args.raw, layer, args.day) for layer in layers])
    if args.history_from:
        for item in result["results"]:
            if item["layer"] == "history":
                check_history_coverage(item, args.history_from, args.history_to)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if all(r["valid"] for r in result["results"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
