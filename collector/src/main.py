"""Variant 025, LR1: Wikimedia record/backfill, durable raw files and metrics."""
from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import email.utils
import json
import os
from pathlib import Path
import random
import signal
import sqlite3
import sys
import threading
import time
import zlib
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from config import Config, UTC, iso, parse_time
from storage import Store
from transport import frontier, messages, since_url
from lake import LakeUploader


def log(level, msg, **fields):
    print(json.dumps(dict(ts=iso(datetime.now(UTC)), level=level, msg=msg, **fields),
                     ensure_ascii=False, separators=(",", ":")), flush=True)


class Metrics:
    def __init__(self, mode):
        self.mode, self.events, self.last_success = mode, 0, 0.0
        self.errors = Counter()

    def render(self):
        rows = ["# TYPE collector_events_total counter",
                f'collector_events_total{{mode="{self.mode}"}} {self.events}',
                "# TYPE collector_errors_total counter"]
        for kind, count in sorted(self.errors.items()):
            rows.append(f'collector_errors_total{{mode="{self.mode}",kind="{kind}"}} {count}')
        if not self.errors:
            rows.append(f'collector_errors_total{{mode="{self.mode}",kind="network"}} 0')
        rows += ["# TYPE collector_last_success_timestamp_seconds gauge",
                 f"collector_last_success_timestamp_seconds {self.last_success:.3f}"]
        return "\n".join(rows) + "\n"

    def serve(self, port):
        metrics = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path != "/metrics":
                    self.send_error(404)
                    return
                data = metrics.render().encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return server


def normalize(payload, config, received):
    meta = payload.get("meta")
    if not isinstance(meta, dict):
        raise ValueError("meta is missing or not an object")
    if meta.get("domain") == "canary":
        return None, "canary"
    if config.filters and payload.get("wiki") not in config.filters:
        return None, "filtered"
    key = meta.get("id")
    if not isinstance(key, str) or not key:
        raise ValueError("meta.id is missing")
    event_time = iso(parse_time(meta.get("dt"), allow_date=False))
    result = dict(payload)
    # Preserve original fields; normalization adds the contract's four fields.
    result.update(event_key=key, event_time=event_time, received_at=iso(received), source=config.source)
    return result, "kept"


class PayloadByteMeasurement:
    """Count canonical source JSONL with bounded streaming gzip, before/after filtering.

    Each committed observation has an independent gzip member. Empty selections
    have zero bytes, as no file would be written. No payload archive is retained.
    """
    version = "canonical-source-jsonl-v1"
    fields = ("source_jsonl_bytes", "source_gzip_bytes",
              "kept_source_jsonl_bytes", "kept_source_gzip_bytes")

    def __init__(self):
        self.compressors = {}

    def add(self, payload, kept, observation, cumulative):
        data = (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        for prefix in (("source", "kept_source") if kept else ("source",)):
            if prefix not in self.compressors:
                self.compressors[prefix] = zlib.compressobj(level=6, wbits=31)
            compressed = self.compressors[prefix].compress(data)
            for name, size in ((prefix + "_jsonl_bytes", len(data)),
                               (prefix + "_gzip_bytes", len(compressed))):
                observation[name] += size
                cumulative[name] += size

    def finish(self, observation, cumulative):
        for prefix, compressor in self.compressors.items():
            name = prefix + "_gzip_bytes"
            size = len(compressor.flush(zlib.Z_FINISH))
            observation[name] += size
            cumulative[name] += size
        # Explicit zeroes distinguish measured empty selections from old records
        # which did not contain byte measurements at all.
        for name in self.fields:
            observation.setdefault(name, 0)
        self.compressors.clear()


def retry_after(value):
    if not value:
        return 0.0
    try:
        return max(0.0, float(value))
    except ValueError:
        try:
            return max(0.0, (email.utils.parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds())
        except (TypeError, ValueError):
            return 0.0


class Collector:
    def __init__(self, config, opener=urlopen):
        self.config, self.opener = config, opener
        self.stop = threading.Event()
        self.metrics = Metrics(config.mode)
        self.counts = Counter()
        self.started = time.monotonic()
        self.last_log = self.started
        self.cursor = ""
        self.current_observation = Counter()
        self.observation_from = iso(datetime.now(UTC))
        self.input_bytes = PayloadByteMeasurement()
        self.flush_failed = False
        self.lake = LakeUploader.from_env(config.raw, log)

    def on_signal(self, signum, _frame):
        log("info", "stop_requested", signal=signum)
        self.stop.set()

    def poll_log(self, force=False):
        now = time.monotonic()
        if force or now - self.last_log >= self.config.log_seconds:
            log("info", "poll", mode=self.config.mode, got=self.counts["got"], kept=self.counts["kept"],
                canary=self.counts["canary"], filtered=self.counts["filtered"],
                duplicates=self.counts["duplicates"], errors=sum(self.metrics.errors.values()),
                elapsed_seconds=round(now - self.started, 3), counters="cumulative_since_process_start")
            self.last_log = now

    def flush(self, store):
        if self.flush_failed:
            raise RuntimeError("cannot reuse storage after a failed flush; restart for recovery")
        try:
            if self.current_observation.get("got"):
                self.input_bytes.finish(self.current_observation, self.counts)
            observation = dict(self.current_observation)
            if observation.get("got"):
                observation["source_byte_representation"] = PayloadByteMeasurement.version
            observation.update(start=self.observation_from, end=iso(datetime.now(UTC)))
            store.flush(self.cursor, observation)
        except BaseException:
            # Store may already have closed/published a gzip. A second flush
            # would mask this failure and cannot safely resume that operation.
            self.flush_failed = True
            raise
        self.current_observation.clear()
        self.observation_from = iso(datetime.now(UTC))
        copied = self.lake.sync()
        self.metrics.errors["lake"] += copied["failed"]

    def shutdown(self, store, server=None, lock=None):
        with ExitStack() as cleanup:
            if lock:
                cleanup.callback(lock.close)
            if server:
                cleanup.callback(server.server_close)
                cleanup.callback(server.shutdown)
            cleanup.callback(store.close)
            if not self.flush_failed:
                self.flush(store)
            self.poll_log(force=True)
        log("info", "stopped", mode=self.config.mode)

    def process(self, message, store):
        if message.kind == "error":
            raise ConnectionError("source sent SSE error event")
        if message.kind != "message":
            return False
        # Do not acknowledge a malformed record: reprocessing must remain possible.
        payload = json.loads(message.data)
        if not isinstance(payload, dict):
            raise ValueError("event payload is not an object")
        event, outcome = normalize(payload, self.config, datetime.now(UTC))
        if event is not None and self.config.mode == "backfill":
            when = parse_time(event["event_time"])
            if not self.config.history_from <= when < self.config.history_to:
                event, outcome = None, "outside_history"
        if event is not None and store.needs_rotation(event, self.config.segment_bytes):
            # Current message belongs to the next segment's observation.
            self.flush(store)
        self.counts["got"] += 1
        self.current_observation["got"] += 1
        self.metrics.last_success = time.time()
        if event is not None:
            if store.seen(event["event_key"]):
                outcome = "duplicates"
            else:
                store.append(event)
                self.metrics.events += 1
        self.counts[outcome] += 1
        self.current_observation[outcome] += 1
        self.input_bytes.add(payload, outcome == "kept", self.current_observation, self.counts)
        if message.cursor:
            self.cursor = message.cursor
        self.poll_log()
        if self.config.mode == "backfill":
            positions = frontier(self.cursor)
            boundary = self.config.history_to.timestamp() + self.config.settle_seconds
            if positions and min(positions) >= boundary:
                self.flush(store)
                covered = store.db.execute(
                    "SELECT min(min_event),sum(rows) FROM files WHERE mode='backfill' "
                    "AND max_event>=? AND min_event<?",
                    (iso(self.config.history_from), iso(self.config.history_to)),
                ).fetchone()
                if not covered or not covered[1]:
                    raise ValueError("requested history unavailable: source reached end without interval records")
                if parse_time(covered[0]) > self.config.history_from + timedelta(minutes=30):
                    raise ValueError("history beginning is not covered; inspect source retention and gaps")
                store.finish()
                log("info", "history_complete", start=iso(self.config.history_from),
                    end=iso(self.config.history_to), partition_frontier=min(positions),
                    kept_this_process=self.counts["kept"], settle_seconds=self.config.settle_seconds)
                return True
        if self.config.max_events and self.counts["kept"] >= self.config.max_events:
            self.stop.set()
        if self.config.max_seconds and time.monotonic() - self.started >= self.config.max_seconds:
            self.stop.set()
        return False

    def run(self):
        cfg = self.config
        cfg.raw.mkdir(parents=True, exist_ok=True)
        (cfg.raw / "state").mkdir(exist_ok=True)
        # The source contract allows one SSE connection, including across modes.
        import fcntl
        lock = (cfg.raw / "state" / "source.lock").open("a+")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("another record/backfill process already owns the source connection")
        store = Store(cfg.raw, cfg.mode, cfg.checkpoint_name, cfg.max_bytes, log, out_dir=cfg.out_dir,
                      before_delete=self.lake.before_delete if self.lake.enabled else None)
        self.metrics.errors["lake"] += self.lake.sync()["failed"]
        self.cursor = store.cursor()
        if cfg.mode == "backfill" and store.completed():
            log("info", "history_already_complete", checkpoint=cfg.checkpoint_name)
            store.close()
            lock.close()
            return
        server = self.metrics.serve(cfg.metrics_port) if cfg.metrics_enabled else None
        log("info", "start", mode=cfg.mode, source=cfg.source, filters=sorted(cfg.filters),
            checkpoint_available=bool(self.cursor), raw_limit_bytes=cfg.max_bytes,
            source_byte_representation=PayloadByteMeasurement.version)
        delay, attempt = cfg.retry_initial, 0
        try:
            while not self.stop.is_set():
                if cfg.max_seconds and time.monotonic() - self.started >= cfg.max_seconds:
                    break
                headers = {"User-Agent": cfg.user_agent, "Accept": "text/event-stream", "Cache-Control": "no-cache"}
                if self.cursor:
                    headers["Last-Event-ID"] = self.cursor
                url = cfg.url
                if cfg.mode == "backfill" and not self.cursor:
                    url = since_url(url, iso(cfg.history_from))
                elif cfg.mode == "record" and not self.cursor and cfg.record_since:
                    url = since_url(url, iso(cfg.record_since))
                minimum_pause = 0
                before = self.counts["got"]
                try:
                    with self.opener(Request(url, headers=headers), timeout=cfg.read_timeout) as response:
                        content_type = response.headers.get("Content-Type", "")
                        if "text/event-stream" not in content_type:
                            raise ValueError(f"unexpected Content-Type: {content_type}")
                        self.metrics.last_success = time.time()
                        for message in messages(response):
                            if self.stop.is_set():
                                break
                            if self.process(message, store) or self.stop.is_set():
                                self.stop.set()
                                break
                except HTTPError as exc:
                    self.metrics.errors["http"] += 1
                    if exc.code != 429 and not 500 <= exc.code < 600:
                        log("error", "http_permanent", status=exc.code)
                        raise ValueError(f"source rejected HTTP request: {exc.code}") from exc
                    minimum_pause = retry_after(exc.headers.get("Retry-After"))
                    log("warn", "http", status=exc.code)
                except (OSError, URLError, ConnectionError) as exc:
                    self.metrics.errors["network"] += 1
                    log("warn", "network", error=type(exc).__name__)
                except (ValueError, KeyError, TypeError) as exc:
                    self.metrics.errors["decode"] += 1
                    # Never silently drop malformed in-scope data or move its cursor.
                    log("error", "invalid_event", error=str(exc)[:300])
                    raise
                self.flush(store)
                if self.stop.is_set():
                    break
                if self.counts["got"] > before:
                    delay, attempt = cfg.retry_initial, 0
                attempt += 1
                pause = max(minimum_pause, delay + random.uniform(0, min(1.0, delay * .25)))
                log("warn", "retry", attempt=attempt, pause=round(pause, 3))
                self.stop.wait(pause)
                delay = min(cfg.retry_max, delay * 2)
        finally:
            self.shutdown(store, server, lock)


def main():
    try:
        mode = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("COLLECTOR_MODE", "record")
        if mode in {"--upload-only", "upload-only"}:
            # A one-off mode for LR3: no Config, SSE, source cursor or metrics
            # listener is started. Only already closed local raw is copied.
            uploader = LakeUploader.from_env(Path(os.environ.get("COLLECTOR_RAW_DIR", "/data/raw")), log)
            result = uploader.sync()
            log("info" if not result["failed"] else "error", "upload_only_finished", **result)
            return 1 if result["failed"] else 0
        cfg = Config.from_env(mode)
        collector = Collector(cfg)
        signal.signal(signal.SIGTERM, collector.on_signal)
        signal.signal(signal.SIGINT, collector.on_signal)
        collector.run()
        return 0
    except (ValueError, KeyError) as exc:
        log("error", "configuration_or_data", error=str(exc)[:300])
        return 78
    except (OSError, sqlite3.Error) as exc:
        log("error", "local_storage_or_runtime", error=type(exc).__name__, detail=str(exc)[:300])
        return 1


if __name__ == "__main__":
    sys.exit(main())
