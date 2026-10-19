#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
if [ "${LR1_MAINTENANCE_HELD:-0}" != 1 ]; then
  mkdir -p data/raw/state
  exec 9>data/raw/state/maintenance.lock
  flock -n 9
fi
destination=${1:?Provide an absolute backup directory outside WSL, e.g. /mnt/e/CodexLabs/variant025/backups}
case "$destination" in /mnt/[a-z]/*) ;; *) echo 'Backup must be outside the WSL filesystem' >&2; exit 2;; esac
mkdir -p "$destination"
running=$(docker compose ps --status running -q collector)
restore() { if [ -n "$running" ]; then docker compose --profile lab1 up -d collector; fi; }
trap restore EXIT HUP INT TERM
if [ -n "$running" ]; then docker compose stop collector; fi
# Refuse to copy while a backfill owns the raw/state transaction domain.
python3 - "$destination" <<'PY'
import fcntl, os, subprocess, sys
from datetime import datetime, timezone
from pathlib import Path
lock=Path('data/raw/state/source.lock').open('a+')
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
out=Path(sys.argv[1])/('raw-'+datetime.now(timezone.utc).strftime('%Y-%m-%dT%H%M%SZ')+'.tar')
temporary=Path(str(out)+'.part')
subprocess.run(['tar','cf',str(temporary),'-C','data','raw'],check=True)
os.replace(temporary,out)
print(out)
PY
