"""Configuration and UTC conversions. No credentials or source addresses in code."""
from dataclasses import dataclass
from datetime import datetime, timezone
import os
from pathlib import Path

UTC = timezone.utc


def parse_time(value: str, *, allow_date: bool = True) -> datetime:
    if not isinstance(value, str) or not value:
        raise ValueError("timestamp must be a non-empty string")
    if not allow_date and (len(value) <= 10 or "T" not in value):
        raise ValueError("event timestamp must contain a time and explicit timezone")
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        if not allow_date or len(value) != 10:
            raise ValueError("timestamp needs an explicit timezone")
        result = result.replace(tzinfo=UTC)
    return result.astimezone(UTC)


def iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(frozen=True)
class Config:
    mode: str
    raw: Path
    source: str
    filters: frozenset[str]
    url: str
    user_agent: str
    max_bytes: int
    segment_bytes: int
    read_timeout: float
    retry_initial: float
    retry_max: float
    log_seconds: float
    metrics_port: int
    metrics_enabled: bool
    history_from: datetime | None
    history_to: datetime | None
    settle_seconds: float
    max_seconds: float
    max_events: int
    record_since: datetime | None = None
    out_dir: Path | None = None

    @classmethod
    def from_env(cls, mode: str) -> "Config":
        e = os.environ
        if mode not in {"record", "backfill"}:
            raise ValueError("LR1 supports record and backfill; produce/replay belong to LR6")
        source = e.get("SOURCE", "")
        filters = frozenset(p.strip() for p in e.get("SOURCE_FILTER", "").split(",") if p.strip())
        if source != "wiki":
            raise ValueError("this collector supports SOURCE=wiki")
        url, agent = e.get("COLLECTOR_STREAM_URL", ""), e.get("COLLECTOR_USER_AGENT", "")
        if not url.startswith("https://") or not agent.strip():
            raise ValueError("set COLLECTOR_STREAM_URL (HTTPS) and COLLECTOR_USER_AGENT with contact")
        start = parse_time(e["COLLECTOR_HISTORY_FROM"]) if mode == "backfill" else None
        end = parse_time(e["COLLECTOR_HISTORY_TO"]) if mode == "backfill" else None
        if start is not None and (end <= start or end > datetime.now(UTC)):
            raise ValueError("history must satisfy FROM < TO <= now (UTC)")
        limit = int(float(e.get("COLLECTOR_RAW_LIMIT_GB", "20")) * 1_000_000_000)
        if limit < 16_384:
            raise ValueError("raw limit is too small")
        raw = Path(e.get("COLLECTOR_RAW_DIR", "/data/raw")).resolve()
        output = Path(e.get("COLLECTOR_OUT_DIR") or (
            "stream" if mode == "record" else "history"))
        out_dir = (output if output.is_absolute() else raw / output).resolve()
        if (out_dir == raw or not out_dir.is_relative_to(raw) or
                out_dir.is_relative_to(raw / "state")):
            raise ValueError("COLLECTOR_OUT_DIR must be a subdirectory of raw outside state")
        return cls(
            mode, raw, source, filters,
            url, agent, limit, min(int(e.get("COLLECTOR_SEGMENT_BYTES", "16777216")), 32 * 1024 * 1024, limit // 4),
            float(e.get("COLLECTOR_READ_TIMEOUT", "20")),
            float(e.get("COLLECTOR_RETRY_INITIAL", "1")), float(e.get("COLLECTOR_RETRY_MAX", "60")),
            float(e.get("COLLECTOR_LOG_SECONDS", "60")),
            int(e.get("COLLECTOR_METRICS_PORT", "9101")), e.get("COLLECTOR_METRICS_ENABLED", "1") == "1",
            start, end, float(e.get("COLLECTOR_HISTORY_SETTLE_SECONDS", "120")),
            float(e.get("COLLECTOR_MAX_SECONDS", "0")), int(e.get("COLLECTOR_MAX_EVENTS", "0")),
            parse_time(e["COLLECTOR_RECORD_SINCE"]) if e.get("COLLECTOR_RECORD_SINCE") else None,
            out_dir,
        )

    @property
    def checkpoint_name(self) -> str:
        if self.mode == "record":
            return "record"
        return f"backfill:{iso(self.history_from)}:{iso(self.history_to)}"
