"""Small shared S3/DuckDB connection helpers for the student's lake jobs."""
import os
from pathlib import Path
import sys
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector/src"))
from lake import s3_client as _s3_client, safe_prefix


def load_s3_environment(path=None):
    """Host-side convenience: read only named S3 settings, never execute .env."""
    path = Path(path) if path is not None else ROOT / ".env"
    allowed = {"S3_ENDPOINT", "S3_REGION", "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_BUCKET", "COLLECTOR_LAKE_PREFIX"}
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            key, separator, value = line.partition("=")
            key, value = key.strip(), value.strip()
            if separator and key in allowed:
                if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                    value = value[1:-1]
                os.environ.setdefault(key, value)


def s3_client():
    load_s3_environment()
    return _s3_client()


def lake_settings():
    load_s3_environment()
    e = os.environ
    bucket = e.get("S3_BUCKET", "lake")
    if bucket != "lake":
        raise ValueError("variant 025 jobs operate only on bucket lake")
    return bucket, safe_prefix(e.get("COLLECTOR_LAKE_PREFIX") or "raw")


def list_objects(client, bucket, prefix):
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get("Contents", [])


def connect_duckdb(database=":memory:"):
    load_s3_environment()
    import duckdb
    connection = duckdb.connect(database)
    connection.execute("SET TimeZone='UTC'")
    connection.execute("SET threads=1")
    connection.execute("SET memory_limit='512MB'")
    connection.execute("SET preserve_insertion_order=false")
    # S3 file caching can retain dozens of compressed raw objects at once;
    # repeatable low-memory jobs stream them instead of growing that cache.
    connection.execute("SET enable_external_file_cache=false")
    connection.execute("SET write_buffer_row_group_memory_limit='64MB'")
    connection.execute("SET max_temp_directory_size='8GB'")
    temporary = ROOT / "data/duckdb/tmp"
    temporary.mkdir(parents=True, exist_ok=True)
    connection.execute("SET temp_directory = ?", [temporary.resolve().as_posix()])
    connection.execute("INSTALL httpfs; LOAD httpfs")
    e = os.environ
    endpoint = urlsplit(e["S3_ENDPOINT"])
    if endpoint.scheme not in {"http", "https"} or not endpoint.netloc:
        raise ValueError("S3_ENDPOINT must be an HTTP(S) URL")
    quote = lambda value: "'" + str(value).replace("'", "''") + "'"
    # CREATE SECRET does not accept ordinary prepared parameters. Values are
    # escaped and never printed; exception text can otherwise disclose SQL.
    statement = "CREATE SECRET lab3_s3 (TYPE s3, KEY_ID " + quote(e["S3_ACCESS_KEY"]) + \
        ", SECRET " + quote(e["S3_SECRET_KEY"]) + ", REGION " + quote(e["S3_REGION"]) + \
        ", ENDPOINT " + quote(endpoint.netloc) + ", URL_STYLE 'path', USE_SSL " + \
        ("true" if endpoint.scheme == "https" else "false") + ")"
    try:
        connection.execute(statement)
    except Exception:
        connection.close()
        raise RuntimeError("could not configure DuckDB S3 credentials") from None
    return connection
