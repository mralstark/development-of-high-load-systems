"""Save the stopped-writer LR4 table and catalog; no restore or source collection.

Run after all DuckDB/Spark writers have exited. A new DuckDB process reads the
CURRENT V2 metadata, so this does not reuse the earlier V1 load-result pointer.
Only that table's S3 prefix is downloaded, beneath local warehouse/. The tar
contains these objects, a private binary catalog dump, and a manifest;
no raw, .env, or init.sql files are included.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
from urllib.parse import urlsplit

from lab3_common import ROOT, list_objects, load_s3_environment
from lake import s3_client
from lab4_run import json_results

INSPECT_SQL = """
WITH table_info AS MATERIALIZED (
  SELECT metadata_location FROM iceberg_load_table_response(lake.clean.events)
), snapshot_info AS MATERIALIZED (
  SELECT arg_max(snapshot_id, sequence_number) AS snapshot_id,
         count(*) AS snapshot_count FROM iceberg_snapshots(lake.clean.events)
), row_info AS MATERIALIZED (
  SELECT count(*) AS rows, count(DISTINCT event_key) AS unique_keys,
         count(bot) AS non_null_bot FROM lake.clean.events
)
SELECT * FROM table_info CROSS JOIN snapshot_info CROSS JOIN row_info;
"""


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def private_file(path, mode='wb'):
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    return os.fdopen(descriptor, mode, **({'encoding': 'utf-8', 'newline': '\n'} if 'b' not in mode else {}))


def table_state():
    command = ['docker', 'compose', 'run', '--rm', '-T', 'duckdb', '-init', 'init.sql', '-json', '-bail']
    result = subprocess.run(command, cwd=ROOT, input=INSPECT_SQL, text=True,
                            capture_output=True, timeout=600)
    if result.returncode:
        # CLI diagnostics can repeat private CREATE SECRET statements from init.
        raise RuntimeError('fresh DuckDB checkpoint inspection failed; private diagnostics omitted')
    rows = json_results(result.stdout)
    if len(rows) != 1:
        raise ValueError('checkpoint inspection must return exactly one current table')
    state = rows[0]
    # The pinned CLI serializes some BIGINT aggregates as decimal strings.
    # Only the snapshot identifier has this observed representation; do not
    # silently coerce row counters, floats, signs, whitespace or leading zeros.
    snapshot = state.get('snapshot_id')
    if isinstance(snapshot, str) and re.fullmatch(r'[1-9][0-9]*', snapshot):
        state['snapshot_id'] = int(snapshot)
    for key in ('rows', 'unique_keys', 'non_null_bot', 'snapshot_id', 'snapshot_count'):
        if type(state.get(key)) is not int:
            raise ValueError('checkpoint inspection contains a missing or invalid counter')
    if state['rows'] <= 0 or state['rows'] != state['unique_keys'] or state['non_null_bot'] != 0 \
            or state['snapshot_count'] != 1 or not 0 < state['snapshot_id'] < 2**63:
        raise ValueError('expected a nonempty deduplicated V2 table with old bot values NULL')
    return state


def table_prefix(metadata_uri):
    parsed = urlsplit(metadata_uri)
    if parsed.scheme != 's3' or parsed.netloc != 'lake' or parsed.query or parsed.fragment:
        raise ValueError('current metadata must be an S3 URI in bucket lake')
    key = parsed.path.lstrip('/')
    if '/metadata/' not in key:
        raise ValueError('current URI has no Iceberg metadata directory')
    prefix = key.rsplit('/metadata/', 1)[0] + '/'
    safe_key(key, prefix)
    if prefix.split('/')[0] in {'raw', 'clean'}:
        raise ValueError('refuse raw or clean as an Iceberg table prefix')
    return prefix, key


def safe_key(key, prefix):
    if not isinstance(key, str) or not key.startswith(prefix) or '\\' in key or ':' in key \
            or any(part in {'', '.', '..'} for part in key.split('/')) \
            or any(ord(char) < 32 for char in key):
        raise ValueError('unsafe or out-of-prefix S3 object key')
    return key


def inventory(client, prefix):
    result, seen = [], set()
    for item in list_objects(client, 'lake', prefix):
        key = safe_key(item['Key'], prefix)
        # Refuse local collisions on case-insensitive hosts as well as duplicate listing entries.
        if key.casefold() in seen or type(item['Size']) is not int or item['Size'] < 0:
            raise ValueError('duplicate or invalid object in table listing')
        seen.add(key.casefold())
        result.append(dict(key=key, bytes=item['Size'], etag=str(item.get('ETag', '')),
                           modified=str(item.get('LastModified', ''))))
    if not result:
        raise ValueError('current Iceberg table prefix is empty')
    return sorted(result, key=lambda row: row['key'])


def download_objects(client, destination, items):
    objects = []
    for item in items:
        relative = 'warehouse/' + item['key']
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        response = client.get_object(Bucket='lake', Key=item['key'])
        body, digest, size = response['Body'], hashlib.sha256(), 0
        try:
            with private_file(target) as output:
                while chunk := body.read(1024 * 1024):
                    output.write(chunk)
                    digest.update(chunk)
                    size += len(chunk)
        finally:
            body.close()
        if size != item['bytes'] or size != response.get('ContentLength', size):
            raise ValueError('download size differs from the frozen S3 listing')
        objects.append(dict(key=item['key'], local_path=relative, bytes=size, sha256=digest.hexdigest()))
    return objects


def dump_catalog(destination):
    path = destination / 'catalog.dump'
    with private_file(path) as output:
        result = subprocess.run(['docker', 'compose', 'exec', '-T', 'catalog-db', 'pg_dump',
                                 '-U', 'catalog', '-d', 'catalog', '--format=custom'],
                                cwd=ROOT, stdout=output, stderr=subprocess.PIPE, timeout=600)
    if result.returncode or path.stat().st_size == 0:
        raise RuntimeError('binary catalog pg_dump failed; private diagnostics omitted')
    return dict(local_path='catalog.dump', bytes=path.stat().st_size, sha256=sha256_file(path))


def aggregate_hash(objects):
    digest = hashlib.sha256()
    for item in sorted(objects, key=lambda row: row['key']):
        line = json.dumps({key: item[key] for key in ('key', 'bytes', 'sha256')},
                          ensure_ascii=False, sort_keys=True, separators=(',', ':')) + '\n'
        digest.update(line.encode('utf-8'))
    return digest.hexdigest()


def checkpoint(client, destination, archive, *, context=None):
    destination, archive = Path(destination), Path(archive)
    for path in (destination, archive, archive.with_name(archive.name + '.sha256')):
        if path.exists() or path.is_symlink():
            raise FileExistsError('checkpoint destination, archive and sidecar must all be new')
    destination, archive = destination.resolve(), archive.resolve()
    sidecar = archive.with_name(archive.name + '.sha256')
    if archive.is_relative_to(destination):
        raise ValueError('archive must be outside the checkpoint directory')
    before = table_state()
    prefix, metadata_key = table_prefix(before['metadata_location'])
    listed = inventory(client, prefix)
    if metadata_key not in {item['key'] for item in listed}:
        raise ValueError('CURRENT metadata URI is absent from the table listing')
    destination.mkdir(parents=True, exist_ok=False, mode=0o700)
    objects = download_objects(client, destination, listed)
    catalog = dump_catalog(destination)
    # There is no global S3/PostgreSQL transaction. Stop writers first and reject
    # observable changes instead of labelling an inconsistent export successful.
    if table_state() != before or inventory(client, prefix) != listed:
        raise ValueError('table changed during checkpoint; leave partial files and use a new destination')
    manifest = dict(mode='actual-existing-data', completed_at=datetime.now(timezone.utc).isoformat(),
                    github=context or {}, table='lake.clean.events', schema_version=2,
                    table_state=before, bucket='lake', table_prefix=prefix,
                    object_count=len(objects), object_bytes=sum(row['bytes'] for row in objects),
                    warehouse_aggregate_sha256=aggregate_hash(objects),
                    aggregate_rule='SHA256 of sorted canonical UTF8 JSON lines {bytes,key,sha256}, each followed by LF',
                    objects=objects, catalog_dump=catalog,
                    quiescent_check='fresh table metadata/counts and complete object listing unchanged',
                    source_collection=False)
    with private_file(destination / 'manifest.json', 'w') as output:
        json.dump(manifest, output, ensure_ascii=False, indent=2)
        output.write('\n')
    archive.parent.mkdir(parents=True, exist_ok=True)
    with private_file(archive) as output:
        with tarfile.open(fileobj=output, mode='w:gz') as package:
            for name in ['manifest.json', 'catalog.dump'] + [item['local_path'] for item in objects]:
                path = destination / name
                if path.is_symlink() or not path.is_file():
                    raise ValueError('checkpoint contains a nonregular file')
                package.add(path, arcname=name, recursive=False)
    archive_hash = sha256_file(archive)
    with private_file(sidecar, 'w') as output:
        output.write(archive_hash + '  ' + archive.name + '\n')
    return dict(mode=manifest['mode'], objects=len(objects), object_bytes=manifest['object_bytes'],
                archive_bytes=archive.stat().st_size, archive_sha256=archive_hash,
                warehouse_aggregate_sha256=manifest['warehouse_aggregate_sha256'])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--endpoint', default='http://127.0.0.1:9000')
    parser.add_argument('--destination', type=Path, default=ROOT / 'data/checkpoint/lab4-final')
    parser.add_argument('--archive', type=Path, default=ROOT / 'data/checkpoint/lab4-runtime-checkpoint.tar.gz')
    args = parser.parse_args(argv)
    endpoint = urlsplit(args.endpoint)
    if endpoint.scheme not in {'http', 'https'} or not endpoint.netloc or endpoint.username is not None \
            or endpoint.password is not None or endpoint.query or endpoint.fragment or endpoint.path not in {'', '/'}:
        parser.error('endpoint must be a plain HTTP(S) S3 address without credentials')
    load_s3_environment()
    settings = dict(os.environ, S3_ENDPOINT=args.endpoint)
    context = {key: os.environ.get(key) for key in ('GITHUB_REPOSITORY', 'GITHUB_RUN_ID', 'GITHUB_SHA')}
    try:
        result = checkpoint(s3_client(settings), args.destination, args.archive, context=context)
    except Exception as error:
        # Never print SDK/CLI diagnostic strings: they may include access material.
        parser.error('checkpoint did not complete: ' + type(error).__name__)
    print(json.dumps(result))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
