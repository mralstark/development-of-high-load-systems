"""Small explicit raw-to-Avro projection; no source access and no silent coercions."""
from datetime import datetime, timezone
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
SCHEMA_V1 = HERE / "event_v1.avsc"
SCHEMA_V2 = HERE / "event.avsc"  # Current schema required by the assignment.
LONG_MIN, LONG_MAX = -(2**63), 2**63 - 1


def load_schema(version="v2"):
    if version not in ("v1", "v2"):
        raise ValueError("schema version must be v1 or v2")
    return json.loads((SCHEMA_V1 if version == "v1" else SCHEMA_V2).read_text(encoding="utf-8"))


def timestamp(value, field):
    if isinstance(value, str):
        matched = re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.(\d+))?(?:Z|[+-]\d{2}:\d{2})", value)
        if not matched:
            raise ValueError(field + " must contain seconds and an explicit timezone")
        if any(digit != "0" for digit in (matched.group(1) or "")[3:]):
            raise ValueError(field + " has sub-millisecond precision; refuse silent truncation")
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(field + " is not an ISO timestamp") from exc
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(field + " must be a timezone-aware timestamp")
    value = value.astimezone(timezone.utc)
    if value.microsecond % 1000:
        raise ValueError(field + " has sub-millisecond precision; refuse silent truncation")
    return value


def string(value, field, required=False):
    if value is None and not required:
        return None
    if not isinstance(value, str) or (required and not value):
        raise ValueError(field + " must be " + ("a nonempty string" if required else "string or null"))
    return value


def integer(value, field):
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool) or not LONG_MIN <= value <= LONG_MAX:
        raise ValueError(field + " must be a signed 64-bit JSON integer or null")
    return value


def boolean(value, field):
    if value is not None and not isinstance(value, bool):
        raise ValueError(field + " must be JSON boolean or null")
    return value


def normalize_typed(raw, version="v2"):
    """Return only schema fields. Fields outside the projection are left in raw."""
    if version not in ("v1", "v2"):
        raise ValueError("schema version must be v1 or v2")
    if not isinstance(raw, dict) or not isinstance(raw.get("meta"), dict):
        raise ValueError("source record and meta must be objects")
    meta = raw["meta"]
    event_key = string(raw.get("event_key"), "event_key", required=True)
    if event_key != meta.get("id"):
        raise ValueError("event_key differs from meta.id")
    if raw.get("source") != "wiki" or raw.get("wiki") != "enwiki" or meta.get("domain") == "canary":
        raise ValueError("record violates variant 025 source/filter")
    event_time = timestamp(raw.get("event_time"), "event_time")
    meta_time = timestamp(meta.get("dt"), "meta.dt")
    if event_time != meta_time:
        raise ValueError("event_time and meta.dt represent different instants")
    length = raw.get("length")
    if length is not None:
        if not isinstance(length, dict):
            raise ValueError("length must be an object or null")
        length = {name: integer(length.get(name), "length." + name) for name in ("old", "new")}
    result = dict(event_key=event_key, event_time=event_time,
                  received_at=timestamp(raw.get("received_at"), "received_at"),
                  source="wiki", wiki="enwiki", type=string(raw.get("type"), "type", required=True),
                  title=string(raw.get("title"), "title"), namespace=integer(raw.get("namespace"), "namespace"),
                  user=string(raw.get("user"), "user"), minor=boolean(raw.get("minor"), "minor"),
                  timestamp=integer(raw.get("timestamp"), "timestamp"), length=length,
                  meta=dict(id=event_key, dt=meta_time, domain=string(meta.get("domain"), "meta.domain"),
                            stream=string(meta.get("stream"), "meta.stream")))
    if version == "v2":
        result["bot"] = boolean(raw.get("bot"), "bot")
    return result


def json_ready(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    if isinstance(value, dict):
        return {key: json_ready(item) for key, item in value.items()}
    if isinstance(value, list):
        return [json_ready(item) for item in value]
    return value
