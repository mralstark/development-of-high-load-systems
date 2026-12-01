#!/bin/sh
# Run with sudo only in the dedicated Ubuntu 24.04 lab distribution.
set -eu
if [ "$(id -u)" != 0 ]; then echo 'Run this script as root' >&2; exit 2; fi
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
# A delayed bootstrap/backup started by systemd takes its own lock.
if [ -z "${LR1_MAINTENANCE_FD:-}" ]; then
  exec python3 "$root/jobs/maintenance_lr1.py" -- /bin/sh "$0" "$@"
fi
python3 "$root/jobs/maintenance_lr1.py" --check-inherited
owner=$(stat -c %U "$root")
test "$owner" != root
test -f "$root/.env"
cat > /etc/systemd/system/lr1-bootstrap.service <<EOF
[Unit]
Description=Variant 025 LR1 history and record bootstrap
Requires=docker.service
After=docker.service network-online.target
Wants=network-online.target
StartLimitIntervalSec=0

[Service]
Type=oneshot
User=$owner
WorkingDirectory=$root
ExecStart=/usr/bin/python3 $root/jobs/bootstrap_lr1.py
TimeoutStartSec=infinity
RemainAfterExit=yes
Restart=on-failure
RestartSec=60

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now lr1-bootstrap.service --no-block
echo 'LR1 bootstrap enabled; inspect journalctl -u lr1-bootstrap.service'
