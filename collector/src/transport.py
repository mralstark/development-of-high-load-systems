"""Streaming SSE decoder, including comments and multiline data."""
from dataclasses import dataclass
import json
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit


@dataclass
class Message:
    kind: str
    cursor: str
    data: str


def messages(response):
    kind, cursor, data = "message", "", []
    data_size = 0
    while True:
        raw = response.readline(2_097_153)
        if not raw:
            raise ConnectionError("SSE connection closed")
        if len(raw) > 2_097_152:
            raise ValueError("SSE line exceeds 2 MiB")
        line = raw.decode("utf-8-sig").rstrip("\r\n")
        if not line:
            if data:
                yield Message(kind, cursor, "\n".join(data))
            kind, data = "message", []
            data_size = 0
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        if value.startswith(" "):
            value = value[1:]
        if field == "event":
            kind = value
        elif field == "id" and "\0" not in value:
            cursor = value
        elif field == "data":
            data_size += len(raw)
            if data_size > 2_097_152:
                raise ValueError("SSE message exceeds 2 MiB")
            data.append(value)


def since_url(url: str, timestamp: str) -> str:
    parts = urlsplit(url)
    params = dict(parse_qsl(parts.query))
    params["since"] = timestamp
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(params), parts.fragment))


def frontier(cursor: str) -> list[float]:
    """SSE cursor describes every source partition; never use JSON meta.id."""
    try:
        assignments = json.loads(cursor)
        return [float(a["timestamp"]) / 1000 for a in assignments
                if isinstance(a, dict) and float(a.get("timestamp", 0)) > 0]
    except (ValueError, TypeError, KeyError):
        return []
