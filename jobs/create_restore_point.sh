#!/bin/sh
# Private full stand archive outside WSL, one of the course's supported methods.
set -eu
if [ "$(id -u)" != 0 ]; then echo 'Run as root to preserve all data owners' >&2; exit 2; fi
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
destination=${1:?Provide a private external Windows directory}
case "$destination" in /mnt/[a-z]/*) ;; *) echo 'Archive must be outside WSL' >&2; exit 2;; esac
mkdir -p "$destination"
cd "$root"
if [ -z "${LR1_MAINTENANCE_FD:-}" ]; then
  exec python3 "$root/jobs/maintenance_lr1.py" -- /bin/sh "$0" "$@"
fi
python3 "$root/jobs/maintenance_lr1.py" --check-inherited
python3 "$root/jobs/maintenance_lr1.py" --require-no-backfill
running=$(docker compose ps --status running -q collector)
restore() { if [ -n "$running" ]; then docker compose --profile lab1 up -d collector; fi; }
trap restore EXIT HUP INT TERM
if [ -n "$running" ]; then docker compose stop --timeout 30 collector; fi
# A dynamically allocated descriptor avoids colliding with the inherited
# maintenance FD. It is closed before the shell's restore trap starts record.
python3 - "$destination" "$root" <<'PYCODE'
from datetime import datetime, timezone
import fcntl
import hashlib
import os
from pathlib import Path
import subprocess
import sys

root = Path(sys.argv[2])
with (root / 'data/raw/state/source.lock').open('a+') as source:
    fcntl.flock(source, fcntl.LOCK_EX | fcntl.LOCK_NB)
    out = Path(sys.argv[1]) / ('stand-lr1-' + datetime.now(timezone.utc).strftime('%Y-%m-%dT%H%M%SZ') + '.tar')
    temporary = Path(str(out) + '.part')
    subprocess.run(['tar', 'cf', str(temporary), '-C', str(root.parent), root.name], check=True)
    with temporary.open('rb') as stream:
        os.fsync(stream.fileno())
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    os.replace(temporary, out)
    Path(str(out) + '.sha256').write_text(digest + '  ' + str(out) + '\n', encoding='utf-8')
    print(out)
PYCODE
