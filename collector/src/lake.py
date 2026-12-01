"""Copy only closed raw files to the lake; a failed copy never deletes local data."""
import hashlib
import os
from pathlib import Path, PurePosixPath


def sha256_file(path):
    result = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(chunk)
    return result.hexdigest()


def safe_prefix(value):
    value = value.strip().strip("/")
    parts = PurePosixPath(value).parts
    if not value or ":" in value or "\\" in value or ".." in parts:
        raise ValueError("lake prefix must be a non-empty relative object prefix")
    return value


def s3_client(environ=None):
    """Credentials remain environment values and are never logged."""
    e = os.environ if environ is None else environ
    import boto3
    from botocore.config import Config
    return boto3.client("s3", endpoint_url=e["S3_ENDPOINT"], region_name=e["S3_REGION"],
                        aws_access_key_id=e["S3_ACCESS_KEY"], aws_secret_access_key=e["S3_SECRET_KEY"],
                        config=Config(s3={"addressing_style": "path"}, connect_timeout=5,
                                      read_timeout=20, retries={"max_attempts": 2, "mode": "standard"},
                                      request_checksum_calculation="when_required",
                                      response_checksum_validation="when_required"))


class LakeUploader:
    def __init__(self, raw, prefix="", bucket="lake", *, client=None, log=None):
        self.raw = Path(raw).resolve()
        self.prefix = safe_prefix(prefix) if prefix.strip() else ""
        self.bucket, self.client = bucket, client
        self.log = log or (lambda *args, **kwargs: None)
        self.verified = {}

    @classmethod
    def from_env(cls, raw, log=None):
        e = os.environ
        prefix = e.get("COLLECTOR_LAKE_PREFIX", "")
        return cls(raw, prefix, e.get("S3_BUCKET", "lake"), log=log)

    @property
    def enabled(self):
        return bool(self.prefix)

    def _client(self):
        if self.client is None:
            self.client = s3_client()
        return self.client

    def object_key(self, path):
        path = Path(path).resolve()
        if not path.is_relative_to(self.raw) or path.is_symlink():
            raise ValueError("raw path escaped its root")
        relative = path.relative_to(self.raw).as_posix()
        if not (relative.startswith("stream/") or relative.startswith("history/")) or not relative.endswith(".jsonl.gz"):
            raise ValueError("only closed stream/history gzip files may be uploaded")
        return self.prefix + "/" + relative

    def _matches(self, key, size, digest):
        try:
            response = self._client().head_object(Bucket=self.bucket, Key=key)
        except Exception as exc:
            code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchKey", "NotFound"}:
                return False
            raise
        return response.get("ContentLength") == size and response.get("Metadata", {}).get("sha256") == digest

    def ensure(self, path, *, refresh=False):
        if not self.enabled:
            return "disabled"
        path = Path(path)
        key = self.object_key(path)
        stat = path.stat()
        size = stat.st_size
        signature = (size, stat.st_mtime_ns, stat.st_ino)
        if self.verified.get(key) == signature and not refresh:
            return "verified"
        digest = sha256_file(path)
        if self._matches(key, size, digest):
            self.verified[key] = signature
            return "existing"
        # A deterministic key replaces a mismatched object. ETag is not used as
        # MD5: multipart uploads and different S3 products give different ETags.
        with path.open("rb") as stream:
            self._client().put_object(Bucket=self.bucket, Key=key, Body=stream, ContentLength=size,
                                       ContentType="application/gzip", Metadata={"sha256": digest})
        if not self._matches(key, size, digest):
            raise OSError("lake upload failed size/SHA-256 verification")
        self.verified[key] = signature
        self.log("info", "lake_copied", key=key, bytes=size)
        return "uploaded"

    def sync(self):
        result = dict(uploaded=0, existing=0, verified=0, failed=0)
        if not self.enabled:
            return dict(result, disabled=True)
        for layer in ("stream", "history"):
            for path in sorted((self.raw / layer).rglob("*.jsonl.gz")):
                if path.is_symlink():
                    continue
                try:
                    outcome = self.ensure(path)
                    result[outcome] += 1
                except Exception as exc:
                    result["failed"] += 1
                    # Exception strings can contain credentials/URLs. Log type only.
                    self.log("warn", "lake_copy_pending", file=path.name, error=type(exc).__name__)
        return result

    def before_delete(self, path):
        """Back-pressure at the raw cap is safer than deleting an un-copied file."""
        if self.enabled:
            try:
                self.ensure(path, refresh=True)
            except Exception as exc:
                self.log("error", "lake_rotation_blocked", file=Path(path).name, error=type(exc).__name__)
                raise OSError("raw rotation blocked until its lake copy is verified") from exc
