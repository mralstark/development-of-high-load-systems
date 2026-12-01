#!/bin/sh
# Weekly raw copies on the dedicated lab host; no credentials are written to units.
set -eu
if [ "$(id -u)" != 0 ]; then echo 'Run as root' >&2; exit 2; fi
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
# A delayed bootstrap/backup started by systemd takes its own lock.
if [ -z "${LR1_MAINTENANCE_FD:-}" ]; then
  exec python3 "$root/jobs/maintenance_lr1.py" -- /bin/sh "$0" "$@"
fi
python3 "$root/jobs/maintenance_lr1.py" --check-inherited
owner=$(stat -c %U "$root")
test "$owner" != root
destination=${1:-/mnt/e/CodexLabs/variant025/backups}
case "$destination" in /mnt/[a-z]/*) ;; *) echo 'Use an external Windows directory' >&2; exit 2;; esac
test -d "$destination"
cat > /etc/systemd/system/lr1-raw-backup.service <<EOF
[Unit]
Description=Variant 025 weekly external raw backup
Requires=docker.service
After=docker.service
ConditionPathIsDirectory=$destination

[Service]
Type=oneshot
User=$owner
WorkingDirectory=$root
ExecStart=/bin/sh "$root/jobs/backup_raw.sh" "$destination"
TimeoutStartSec=infinity
MemoryHigh=192M
MemoryMax=384M
MemorySwapMax=0
Restart=on-failure
RestartSec=1h
EOF
cat > /etc/systemd/system/lr1-raw-backup.timer <<'EOF'
[Unit]
Description=Weekly raw backup, Sunday 04:00 Moscow

[Timer]
OnCalendar=Sun *-*-* 04:00:00 Europe/Moscow
Persistent=true
Unit=lr1-raw-backup.service

[Install]
WantedBy=timers.target
EOF
systemctl daemon-reload
systemctl enable --now lr1-raw-backup.timer
systemctl list-timers lr1-raw-backup.timer --no-pager
