#!/bin/sh
# Private full stand archive outside WSL, one of the course's supported methods.
set -eu
if [ "$(id -u)" != 0 ]; then echo 'Run as root to preserve all data owners' >&2; exit 2; fi
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
destination=${1:?Provide a private external Windows directory}
case "$destination" in /mnt/[a-z]/*) ;; *) echo 'Archive must be outside WSL' >&2; exit 2;; esac
mkdir -p "$destination"
cd "$root"
exec 9>data/raw/state/maintenance.lock
flock -n 9
running=$(docker compose ps --status running -q collector)
source_locked=0
restore() {
  if [ "$source_locked" = 1 ]; then flock -u 8; fi
  if [ -n "$running" ]; then docker compose --profile lab1 up -d collector; fi
}
trap restore EXIT HUP INT TERM
if [ -n "$running" ]; then docker compose stop --timeout 30 collector; fi
exec 8>data/raw/state/source.lock
flock -n 8
source_locked=1
archive="$destination/stand-lr1-$(date -u +%Y-%m-%dT%H%M%SZ).tar"
tar cf "$archive.part" -C "$(dirname -- "$root")" "$(basename -- "$root")"
sync -f "$archive.part"
mv -- "$archive.part" "$archive"
sha256sum "$archive" > "$archive.sha256"
printf '%s\n' "$archive"
