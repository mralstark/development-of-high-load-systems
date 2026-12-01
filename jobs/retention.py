"""Partition retention on named course layers; dry-run is the safe default."""
import argparse
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import re

from lab3_common import list_objects, s3_client

LAYERS = {"raw.stream": "raw/stream/", "raw.history": "raw/history/", "clean.events": "clean/events/"}


def partition_date(key, layer):
    if layer not in LAYERS:
        raise ValueError("retention allows only raw.stream, raw.history, clean.events; never Iceberg metadata")
    prefix = LAYERS[layer]
    suffix = (r"dt=(\d{4}-\d{2}-\d{2})/hour=(?:[01]\d|2[0-3])/[^/]+\.jsonl\.gz" if layer == "raw.stream"
              else r"dt=(\d{4}-\d{2}-\d{2})/[^/]+\.jsonl\.gz" if layer == "raw.history"
              else r"event_date=(\d{4}-\d{2}-\d{2})/[^/]+\.parquet")
    match = re.fullmatch(re.escape(prefix) + suffix, key)
    if not match:
        return None
    try:
        return date.fromisoformat(match.group(1))
    except ValueError:
        return None


def retention(client, bucket, layer, days, as_of, *, dry_run=True, max_delete=10000):
    if bucket != "lake":
        raise ValueError("retention is restricted to the course bucket lake")
    if layer not in LAYERS or days < 1 or max_delete < 1:
        raise ValueError("choose an allowed layer, positive retention days and deletion cap")
    as_of = date.fromisoformat(as_of) if isinstance(as_of, str) else as_of
    cutoff = as_of - timedelta(days=days)
    selected, count, size = [], 0, 0
    for item in list_objects(client, bucket, LAYERS[layer]):
        day = partition_date(item["Key"], layer)
        if day is not None and day < cutoff:
            count += 1
            size += item["Size"]
            if len(selected) < max_delete:
                selected.append(dict(key=item["Key"], bytes=item["Size"], partition_date=str(day)))
    if not dry_run and count > max_delete:
        raise ValueError("deletion cap exceeded; inspect dry-run before increasing --max-delete")
    deleted = 0
    if not dry_run:
        for offset in range(0, len(selected), 1000):
            batch = selected[offset:offset+1000]
            response = client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": row["key"]} for row in batch]})
            if response.get("Errors"):
                raise RuntimeError("S3 reported retention deletion errors; inspect the layer before retrying")
            deleted += len(batch)
    return dict(bucket=bucket, layer=layer, prefix=LAYERS[layer], dry_run=dry_run,
                as_of=str(as_of), retention_days=days, cutoff_exclusive=str(cutoff),
                rule="delete complete day partitions with partition_date < as_of - days",
                selected_objects=count, selected_bytes=size, deleted_objects=deleted,
                listing_truncated=count > max_delete, objects=selected)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layer", choices=tuple(LAYERS), required=True)
    parser.add_argument("--days", type=int, required=True)
    parser.add_argument("--as-of", default=str(datetime.now(timezone.utc).date()), help="UTC reference date, YYYY-MM-DD")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="list eligible objects without deleting (default)")
    mode.add_argument("--execute", action="store_true", help="actually delete only the listed course-layer partitions")
    parser.add_argument("--max-delete", type=int, default=10000)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.output and args.output.exists():
        parser.error("output already exists; choose a new evidence file")
    result = retention(s3_client(), "lake", args.layer, args.days, args.as_of,
                       dry_run=not args.execute, max_delete=args.max_delete)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(result, output, ensure_ascii=False, indent=2)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
