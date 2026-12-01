"""Stream audit of closed LR1 files; never reads .env or assumes empty means OK."""
import argparse
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
import gzip
import json
from pathlib import Path
import sqlite3
import tempfile


def utc_bound(value, label):
    """Reject ambiguous bounds rather than silently treating local time as UTC."""
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError(f"{label} must be an ISO timestamp with timezone") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{label} must include a timezone")
    return parsed.astimezone(timezone.utc)


def audit(raw: Path, layer: str, day: str | None = None, *, history_from=None, history_to=None):
    if bool(history_from) != bool(history_to):
        raise ValueError("provide both history bounds")
    bounds = None
    if history_from is not None:
        if layer != "history":
            raise ValueError("history bounds apply only to the history layer")
        bounds = (utc_bound(history_from, "history FROM"), utc_bound(history_to, "history TO"))
        if bounds[0] >= bounds[1]:
            raise ValueError("history must satisfy FROM < TO")
    root = raw / layer
    if day:
        datetime.strptime(day, "%Y-%m-%d")
        root = root / ("dt=" + day)
    files = sorted(root.rglob("*.jsonl.gz"))
    count = size_json = size_gzip = errors = duplicate_rows = out_of_range = 0
    types = Counter()
    hours = Counter()
    minimum = maximum = first_received = last_received = None
    with tempfile.TemporaryDirectory(prefix="lr1-audit-") as tmp, \
            closing(sqlite3.connect(str(Path(tmp) / "keys.sqlite3"))) as db:
        db.execute("CREATE TABLE keys(k TEXT PRIMARY KEY) WITHOUT ROWID")
        for path in files:
            size_gzip += path.stat().st_size
            with gzip.open(path, "rb") as f:
                for line in f:
                    size_json += len(line)
                    count += 1
                    try:
                        item = json.loads(line)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        errors += 1
                        continue
                    if not isinstance(item, dict):
                        errors += 1
                        continue
                    key, t, r = item.get("event_key"), item.get("event_time"), item.get("received_at")
                    meta = item.get("meta")
                    meta = meta if isinstance(meta, dict) else {}
                    valid = (isinstance(key, str) and key and item.get("wiki") == "enwiki"
                             and item.get("source") == "wiki" and meta.get("domain") != "canary")
                    valid = valid and key == meta.get("id")
                    event_dt = received_dt = None
                    try:
                        event_dt = utc_bound(t, "event_time")
                        received_dt = utc_bound(r, "received_at")
                        valid = valid and t.endswith("Z") and r.endswith("Z")
                        valid = valid and len(t.split(".")[-1]) == 4
                        expected = ("dt=" + r[:10], "hour=" + r[11:13]) if layer == "stream" else ("dt=" + t[:10],)
                        valid = valid and all(p in path.parts for p in expected)
                    except (TypeError, ValueError, AttributeError):
                        valid = False
                    if not valid:
                        errors += 1
                    if bounds is not None and event_dt is not None and not bounds[0] <= event_dt < bounds[1]:
                        out_of_range += 1
                    if isinstance(key, str) and key:
                        try:
                            db.execute("INSERT INTO keys VALUES(?)", (key,))
                        except sqlite3.IntegrityError:
                            duplicate_rows += 1
                    if event_dt is not None:
                        normalized = event_dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")
                        minimum, maximum = min(minimum or normalized, normalized), max(maximum or normalized, normalized)
                        hours[event_dt.strftime("%Y-%m-%dT%H")] += 1
                    if received_dt is not None:
                        normalized = received_dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")
                        first_received, last_received = min(first_received or normalized, normalized), max(last_received or normalized, normalized)
                    types[str(item.get("type"))] += 1
            db.commit()
        unique = db.execute("SELECT count(*) FROM keys").fetchone()[0]
    result = dict(layer=layer, day=day, files=len(files), rows=count, unique_keys=unique,
                duplicate_rows=duplicate_rows, invalid_rows=errors, json_bytes=size_json,
                gzip_bytes=size_gzip, compression_ratio=round(size_json/size_gzip, 3) if size_gzip else None,
                min_event_time=minimum, max_event_time=maximum, first_received=first_received,
                last_received=last_received, event_types=dict(types), event_hour_counts=dict(sorted(hours.items())),
                valid=bool(files and count and not errors and not duplicate_rows and not out_of_range))
    if bounds is not None:
        result.update(out_of_range_rows=out_of_range, history_row_bounds_checked=True)
        check_history_coverage(result, history_from, history_to)
    return result


def check_history_coverage(result, start, end):
    start = utc_bound(start, "history FROM")
    end = utc_bound(end, "history TO")
    if start >= end:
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
    try:
        first_time = utc_bound(first, "minimum event time")
        last_time = utc_bound(last, "maximum event time")
        inside = start <= first_time <= last_time < end
        edges = inside and first_time <= start + timedelta(minutes=30) and last_time >= end - timedelta(minutes=30)
    except ValueError:
        inside = edges = False
    result.update(history_from=start.isoformat(), history_to=end.isoformat(),
                  missing_full_event_hours=missing, history_edges_covered=bool(edges),
                  history_times_in_range=bool(inside))
    result["valid"] = bool(result["valid"] and inside and edges and not missing and
                           not result.get("out_of_range_rows", 0))


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw", type=Path, default=Path("data/raw"))
    parser.add_argument("--layer", choices=["stream", "history", "both"], default="both")
    parser.add_argument("--day")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--history-from")
    parser.add_argument("--history-to")
    args = parser.parse_args(argv)
    if bool(args.history_from) != bool(args.history_to):
        parser.error("provide both --history-from and --history-to")
    if args.history_from and args.layer == "stream":
        parser.error("history bounds require --layer history or both")
    frozen = Path(__file__).resolve().parents[1] / "reports/lr1"
    if args.output and args.output.resolve().is_relative_to(frozen.resolve()):
        parser.error("reports/lr1 contains frozen evidence; choose a new output outside that directory")
    layers = ["stream", "history"] if args.layer == "both" else [args.layer]
    try:
        result = dict(checked_at=datetime.now(timezone.utc).isoformat(),
                      results=[audit(args.raw, layer, args.day,
                                     history_from=args.history_from if layer == "history" else None,
                                     history_to=args.history_to if layer == "history" else None) for layer in layers])
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    except (ValueError, OSError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if all(r["valid"] for r in result["results"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
