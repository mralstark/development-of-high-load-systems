import gzip
import json


def all_events(raw):
    for path in sorted(raw.rglob("*.jsonl.gz")):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                yield json.loads(line)
