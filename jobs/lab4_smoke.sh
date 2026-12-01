#!/bin/sh
# Disposable CI integration. --saved-clean uses the existing eight clean days.
# The default synthetic exercise never counts as course data or measurements.
set -eu
test "${GITHUB_ACTIONS:-}" = true || { echo 'Run only in a fresh GitHub Actions runner' >&2; exit 2; }
mode=synthetic
archive=
if test "$#" -gt 0; then
  test "$#" -eq 2 && test "$1" = --saved-clean || { echo 'Usage: lab4_smoke.sh [--saved-clean ARCHIVE]' >&2; exit 2; }
  mode=actual-existing-data
  archive=$2
fi
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
test ! -e .env && test ! -d data || { echo 'Refuse an existing stand/data directory' >&2; exit 2; }
if test "$mode" = actual-existing-data; then
  test -n "${RUNNER_TEMP:-}" || { echo 'RUNNER_TEMP is required' >&2; exit 2; }
  # Reject a different asset/dates/member layout before building any services.
  python3 - "$archive" <<'PY'
import sys
sys.path.insert(0,'jobs')
from lab4_input import archive_members, digest_file, manifest_values
# These imports must succeed before the costly Docker build, not only on upload.
from lab3_common import load_s3_environment
from lake import s3_client
import boto3
manifest=manifest_values('reports/lab4-input.json')
if digest_file(sys.argv[1]) != manifest['sha256']:
    raise ValueError('saved-clean archive SHA-256 differs from its manifest')
archive_members(sys.argv[1],manifest)
PY
fi
cp .env.example .env
export COMPOSE_FILE=compose.yaml:compose.s3-seaweedfs.yaml:compose.engine-duckdb.yaml
python3 - <<'PY'
from pathlib import Path
path=Path('.env')
text=path.read_text()
values={'VARIANT':'25','SOURCE':'wiki','SOURCE_FILTER':'enwiki','SERDE':'avro',
        'ENGINE':'duckdb','S3':'seaweedfs','COMPOSE_FILE':'compose.yaml:compose.s3-seaweedfs.yaml:compose.engine-duckdb.yaml'}
lines=text.splitlines()
for key,value in values.items():
    lines=[line for line in lines if not line.startswith(key+'=')]
    lines.append(key+'='+value)
path.write_text('\n'.join(lines)+'\n')
path.chmod(0o600)
PY
cleanup() { docker compose --profile lab4 --profile tools down --remove-orphans; }
trap cleanup EXIT HUP INT TERM
docker compose build duckdb spark
docker compose run --rm stand-init
# Explicit service list deliberately does not start collector.
docker compose --profile lab4 up -d s3 s3-init catalog-db catalog-init catalog catalog-bootstrap
docker compose wait s3-init catalog-bootstrap
python3 - <<'PY'
import os
from pathlib import Path
values=dict(line.split('=',1) for line in Path('.env').read_text().splitlines() if '=' in line and not line.startswith('#'))
q=lambda value:"'"+value.replace("'","''")+"'"
endpoint=values['S3_ENDPOINT'].split('://',1)[-1]
sql=("LOAD httpfs; LOAD iceberg;\nCREATE SECRET s3sec(TYPE s3, KEY_ID "+q(values['S3_ACCESS_KEY'])+
     ", SECRET "+q(values['S3_SECRET_KEY'])+", ENDPOINT "+q(endpoint)+
     ", URL_STYLE 'path', USE_SSL false, REGION "+q(values['S3_REGION'])+
     ");\nCREATE SECRET ic(TYPE iceberg,TOKEN '',ENDPOINT "+q(values['CATALOG_URI'])+
     ");\nATTACH 'lake' AS lake(TYPE iceberg, SECRET ic, ACCESS_DELEGATION_MODE 'none');\n")
path=Path('data/duckdb/init.sql');path.write_text(sql);os.chown(path,1000,1000);path.chmod(0o600)
PY
if test "$mode" = synthetic; then
  docker compose run --rm -T duckdb -init init.sql <<'SQL'
SET TimeZone='UTC';
CREATE TEMP VIEW synthetic AS
SELECT 'synthetic-lab4-'||i::VARCHAR AS event_key,
       TIMESTAMPTZ '2026-01-01 00:05:00+00'+i*INTERVAL 1 HOUR AS event_time,
       TIMESTAMPTZ '2026-01-01 00:05:01+00'+i*INTERVAL 1 HOUR AS received_at,
       'wiki' AS source,'enwiki' AS wiki,'edit' AS type,'SYNTHETIC CI ONLY' AS title,
       0::BIGINT AS namespace,'synthetic' AS "user",NULL::BOOLEAN AS minor,
       0::BIGINT AS "timestamp",struct_pack(old:=NULL::BIGINT,new:=NULL::BIGINT) AS "length",
       struct_pack(id:='synthetic-lab4-'||i::VARCHAR,
                   dt:=TIMESTAMPTZ '2026-01-01 00:05:00+00'+i*INTERVAL 1 HOUR,
                   domain:='synthetic.invalid',stream:='synthetic-fixture') AS meta,
       NULL::BOOLEAN AS bot,
       CAST(TIMESTAMPTZ '2026-01-01 00:05:00+00'+i*INTERVAL 1 HOUR AS DATE) AS event_date
FROM range(72) t(i);
COPY synthetic TO 's3://lake/clean/events' (FORMAT PARQUET,COMPRESSION ZSTD,PARTITION_BY(event_date));
SQL
  days=2026-01-01,2026-01-02,2026-01-03
  query_day=2026-01-03
  last_day=2026-01-03
else
  python3 jobs/lab4_input.py --archive "$archive" --restore-dir "$RUNNER_TEMP/lab4-clean" --upload \
    --output data/evidence/lab4-input.json
  days=$(python3 -c "import json; print(','.join(json.load(open('reports/lab4-input.json'))['days']))")
  query_day=$(python3 -c "import json; print(json.load(open('reports/lab4-input.json'))['query_day'])")
  last_day=$(python3 -c "import json; print(json.load(open('reports/lab4-input.json'))['last_day'])")
fi
python3 jobs/lab4_run.py --days "$days" --query-day "$query_day" --action all --evidence-dir "data/evidence/lab4-$mode"
docker compose run --rm -T spark /opt/spark/bin/spark-submit /opt/jobs/lab4_maintenance.py \
  --last-day "$last_day" --stage all --evidence-dir "/home/spark/work/lab4-$mode"
if test "$mode" = actual-existing-data; then
  # Every writer has exited. Preserve the final V2 table and REST catalog,
  # separately from the aggregate-only evidence artifact.
  python3 jobs/lab4_checkpoint.py
  if test -n "${SUDO_UID:-}" && test -n "${SUDO_GID:-}"; then
    # upload-artifact runs as the runner, while the smoke script uses sudo.
    # Keep private mode 0600 and give only these finished files to that owner.
    chown "$SUDO_UID:$SUDO_GID" data/checkpoint/lab4-runtime-checkpoint.tar.gz \
      data/checkpoint/lab4-runtime-checkpoint.tar.gz.sha256
  fi
fi
python3 - "$mode" <<'PY'
from pathlib import Path
import sys
mode=sys.argv[1]
label=('Real LR4 run over the eight previously saved clean Parquet objects. No new source collection.\n'
       if mode=='actual-existing-data' else
       'Integration test of pinned software on 72 synthetic rows. Not student source data or lab volume evidence.\n')
Path('data/evidence/lab4-'+mode+'/INPUT-MODE.txt').write_text(label)
PY
