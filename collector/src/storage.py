"""Bounded memory storage. A durable intent bridges gzip publication and SQLite."""
from datetime import datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import uuid

from config import UTC, iso


def fsync_directory(directory: Path):
    if os.name == "posix":
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def atomic_json(path: Path, obj):
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temporary, path)
    fsync_directory(path.parent)


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1_048_576), b""):
            h.update(chunk)
    return h.hexdigest()


class Store:
    def __init__(self, raw: Path, mode: str, checkpoint: str, max_bytes: int, log, *, out_dir=None, before_delete=None):
        self.raw, self.mode, self.checkpoint = raw, mode, checkpoint
        self.max_bytes, self.log = max_bytes, log
        self.before_delete = before_delete
        self.state = raw / "state"
        output = Path(out_dir if out_dir is not None else ("stream" if mode == "record" else "history"))
        output = (output if output.is_absolute() else raw / output).resolve()
        if (output == raw.resolve() or not output.is_relative_to(raw.resolve()) or
                output.is_relative_to(self.state.resolve())):
            raise ValueError("output directory must be inside raw and outside state")
        self.output_prefix = output.relative_to(raw.resolve()).as_posix()
        self.journal = self.state / "intents"
        self.journal.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.state / "collector.sqlite3")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA cache_size=-4096")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS files(
              path TEXT PRIMARY KEY, mode TEXT, created TEXT, rows INTEGER,
              json_bytes INTEGER, gzip_bytes INTEGER, sha256 TEXT,
              min_event TEXT, max_event TEXT, observation TEXT);
            CREATE TABLE IF NOT EXISTS seen(
              mode TEXT, event_key TEXT, path TEXT REFERENCES files(path) ON DELETE CASCADE,
              PRIMARY KEY(mode,event_key)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS seen_path ON seen(path);
            CREATE TABLE IF NOT EXISTS checkpoints(
              name TEXT PRIMARY KEY, cursor TEXT, updated TEXT, complete INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS observations(
              id TEXT PRIMARY KEY, mode TEXT, start TEXT, end TEXT, counters TEXT);
        """)
        self.recover()
        self.path = self.temporary = self.file = self.gz = None
        self.keys = set()
        self.rows = self.json_bytes = 0
        self.min_event = self.max_event = None

    def safe_path(self, relative: str) -> Path:
        path = (self.raw / relative).resolve()
        if not path.is_relative_to(self.raw.resolve()):
            raise ValueError("journal path escaped raw root")
        return path

    def cursor(self):
        row = self.db.execute("SELECT cursor FROM checkpoints WHERE name=?", (self.checkpoint,)).fetchone()
        return row[0] if row else ""

    def completed(self):
        row = self.db.execute("SELECT complete FROM checkpoints WHERE name=?", (self.checkpoint,)).fetchone()
        return bool(row and row[0])

    def seen(self, key):
        return key in self.keys or self.db.execute(
            "SELECT 1 FROM seen WHERE mode=? AND event_key=?", (self.mode, key)
        ).fetchone() is not None

    def partition(self, event: dict) -> str:
        if self.mode == "record":
            t = datetime.fromisoformat(event["received_at"].replace("Z", "+00:00"))
            return self.output_prefix + t.strftime("/dt=%Y-%m-%d/hour=%H")
        return self.output_prefix + "/dt=" + event["event_time"][:10]

    def needs_rotation(self, event, segment_bytes):
        return self.path is not None and (
            str(self.path.parent.relative_to(self.raw)).replace(os.sep, "/") != self.partition(event)
            or self.json_bytes >= segment_bytes
        )

    def append(self, event):
        if self.path is None:
            # Reserve room for the next bounded segment, its gzip footer and a
            # maximum-size SSE event before opening it, rather than overshooting
            # the total budget and only noticing after publication.
            self.rotate(reserve=min(64 * 1024 * 1024, self.max_bytes // 2))
            directory = self.raw / self.partition(event)
            directory.mkdir(parents=True, exist_ok=True)
            name = "events-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:12] + ".jsonl.gz"
            self.path = directory / name
            self.temporary = self.path.with_suffix(self.path.suffix + ".part")
            self.file = self.temporary.open("xb")
            self.gz = gzip.GzipFile(filename="", mode="wb", fileobj=self.file, mtime=0, compresslevel=6)
        data = (json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        self.gz.write(data)
        self.keys.add(event["event_key"])
        self.rows += 1
        self.json_bytes += len(data)
        self.min_event = min(self.min_event or event["event_time"], event["event_time"])
        self.max_event = max(self.max_event or event["event_time"], event["event_time"])

    def commit_intent(self, intent):
        p = self.safe_path(intent["path"])
        if self.db.execute("SELECT 1 FROM files WHERE path=?", (intent["path"],)).fetchone():
            return
        if digest(p) != intent["sha256"]:
            raise ValueError(f"published gzip checksum mismatch: {p.name}")
        keys = []
        with gzip.open(p, "rt", encoding="utf-8") as f:
            for line in f:
                keys.append(json.loads(line)["event_key"])
        if len(keys) != intent["rows"] or len(set(keys)) != len(keys):
            raise ValueError("invalid rows/duplicates in published segment")
        with self.db:
            self.db.execute("INSERT INTO files VALUES(?,?,?,?,?,?,?,?,?,?)", (
                intent["path"], intent["mode"], intent["created"], intent["rows"],
                intent["json_bytes"], p.stat().st_size, intent["sha256"],
                intent["min_event"], intent["max_event"], json.dumps(intent["observation"]),
            ))
            self.db.executemany("INSERT INTO seen VALUES(?,?,?)", (
                (intent["mode"], k, intent["path"]) for k in keys
            ))
            self.save_observation(intent["path"], intent["mode"], intent["observation"])
            self.db.execute("INSERT INTO checkpoints(name,cursor,updated) VALUES(?,?,?) "
                            "ON CONFLICT(name) DO UPDATE SET cursor=excluded.cursor,updated=excluded.updated",
                            (intent["checkpoint"], intent["cursor"], intent["created"]))

    def recover(self):
        # Each manifest is durable before rename. Only one writer holds the lock.
        for manifest in sorted(self.journal.glob("*.json")):
            intent = json.loads(manifest.read_text(encoding="utf-8"))
            target, temporary = self.safe_path(intent["path"]), self.safe_path(intent["temporary"])
            if not target.exists():
                if not temporary.exists():
                    raise ValueError("unrecoverable intent: both gzip paths are missing")
                os.replace(temporary, target)
                fsync_directory(target.parent)
            self.commit_intent(intent)
            manifest.unlink()
            self.log("info", "recovered", file=intent["path"], rows=intent["rows"])
        # No manifest means the interrupted gzip wasn't published or acknowledged.
        for p in self.raw.rglob("*.jsonl.gz.part"):
            if p.is_file() and not p.resolve().is_relative_to(self.state.resolve()):
                self.safe_path(p.relative_to(self.raw).as_posix()).unlink()
                self.log("warn", "discarded_unpublished", file=str(p.relative_to(self.raw)))
        with self.db:
            for (relative,) in self.db.execute("SELECT path FROM files").fetchall():
                if not self.safe_path(relative).exists():
                    self.db.execute("DELETE FROM files WHERE path=?", (relative,))

    def save_observation(self, identity, mode, observation):
        if observation.get("got", 0):
            self.db.execute("INSERT OR IGNORE INTO observations VALUES(?,?,?,?,?)", (
                identity, mode, observation["start"], observation["end"], json.dumps(observation),
            ))

    def flush(self, cursor, observation=None):
        if self.path is None:
            with self.db:
                self.save_observation(uuid.uuid4().hex, self.mode, observation or {})
                self.db.execute("INSERT INTO checkpoints(name,cursor,updated) VALUES(?,?,?) "
                                "ON CONFLICT(name) DO UPDATE SET cursor=excluded.cursor,updated=excluded.updated",
                                (self.checkpoint, cursor, iso(datetime.now(UTC))))
            return
        self.gz.close()
        self.file.flush()
        os.fsync(self.file.fileno())
        self.file.close()
        intent = dict(path=self.path.relative_to(self.raw).as_posix(),
                      temporary=self.temporary.relative_to(self.raw).as_posix(),
                      mode=self.mode, checkpoint=self.checkpoint, cursor=cursor,
                      created=iso(datetime.now(UTC)), rows=self.rows, json_bytes=self.json_bytes,
                      min_event=self.min_event, max_event=self.max_event,
                      sha256=digest(self.temporary), observation=observation or {})
        manifest = self.journal / (self.path.name + ".json")
        atomic_json(manifest, intent)
        os.replace(self.temporary, self.path)
        fsync_directory(self.path.parent)
        self.commit_intent(intent)
        manifest.unlink()
        fsync_directory(self.journal)
        self.log("info", "closed", file=intent["path"], lines=self.rows,
                 json_bytes=self.json_bytes, gzip_bytes=self.path.stat().st_size)
        self.path = self.temporary = self.file = self.gz = None
        self.keys.clear()
        self.rows = self.json_bytes = 0
        self.min_event = self.max_event = None
        self.rotate()

    def rotate(self, reserve=0):
        files = []
        for path in self.raw.rglob("*.jsonl.gz"):
            if not path.is_file() or path.resolve().is_relative_to(self.state.resolve()):
                continue
            self.safe_path(path.relative_to(self.raw).as_posix())
            stat = path.stat()
            files.append((stat.st_mtime_ns, path, stat.st_size))
        size = sum(x[2] for x in files)
        removed = 0
        for _, path, nbytes in sorted(files):
            if size <= self.max_bytes - reserve:
                break
            if self.before_delete is not None:
                self.before_delete(path)
            path.unlink()
            with self.db:
                self.db.execute("DELETE FROM files WHERE path=?", (path.relative_to(self.raw).as_posix(),))
            size -= nbytes
            removed += 1
        if removed:
            self.log("warn", "rotated", files=removed, raw_bytes=size, limit_bytes=self.max_bytes)

    def finish(self):
        with self.db:
            self.db.execute("UPDATE checkpoints SET complete=1 WHERE name=?", (self.checkpoint,))

    def close(self):
        self.db.close()
