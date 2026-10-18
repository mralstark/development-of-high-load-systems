"""Create/update ignored .env without displaying any credentials."""
import argparse
from pathlib import Path


def configure(root, contact):
    if "@" not in contact or "\n" in contact or "\r" in contact:
        raise ValueError("supply a contact email for the source User-Agent")
    target = root / ".env"
    text = (target if target.exists() else root / ".env.example").read_text(encoding="utf-8")
    changes = {"VARIANT": "25", "SOURCE": "wiki", "SOURCE_FILTER": "enwiki",
               "COMPOSE_FILE": "compose.yaml", "COLLECTOR_MODE": "record",
               "COLLECTOR_RAW_LIMIT_GB": "20",
               "COLLECTOR_STREAM_URL": "https://stream.wikimedia.org/v2/stream/recentchange",
               "COLLECTOR_USER_AGENT": f"BigDataVariant025/1.0 (mailto:{contact})",
               "COLLECTOR_METRICS_ENABLED": "1", "COLLECTOR_READ_TIMEOUT": "20"}
    lines = []
    pending = dict(changes)
    for line in text.splitlines():
        key = line.partition("=")[0]
        if key in changes and not line.startswith("#"):
            lines.append(key + "=" + changes[key])
            pending.pop(key, None)
        else:
            lines.append(line)
    lines.extend(k + "=" + v for k, v in pending.items())
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")
    target.chmod(0o600)
    print("Variant 025 configuration written; credentials were not displayed.")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--contact", required=True)
    args = p.parse_args()
    configure(Path(__file__).resolve().parents[1], args.contact)
