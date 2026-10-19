"""Actual one-minute collector-only network outage; never disconnect the host."""
from datetime import datetime, timezone
import fcntl
import json
from pathlib import Path
import re
import subprocess
import time
from urllib.request import urlopen

from acceptance import network_check_passed, restart_check_passed

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "data" / "evidence"


def command(*args, check=True):
    return subprocess.run(args, cwd=ROOT, check=check, capture_output=True, text=True).stdout.strip()


def metrics():
    # Docker exec reaches loopback even while the container's external network is detached.
    data = command("docker", "exec", "collector", "python", "-c",
                   "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:9101/metrics',timeout=5).read().decode())")
    errors = sum(float(v) for v in re.findall(r'^collector_errors_total\{[^\n]*\} ([0-9.]+)$', data, re.M))
    events = sum(float(v) for v in re.findall(r'^collector_events_total\{[^\n]*\} ([0-9.]+)$', data, re.M))
    return dict(errors=errors, events=events, exposition=data)


def main():
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    maintenance = (ROOT / "data" / "raw" / "state" / "maintenance.lock").open("a+")
    fcntl.flock(maintenance, fcntl.LOCK_EX | fcntl.LOCK_NB)
    path = EVIDENCE / "network-outage.json"
    previous = json.loads(path.read_text()) if path.exists() else {}
    restart_path = EVIDENCE / "restart-audit.json"
    if (network_check_passed(previous) and restart_path.exists() and
            restart_check_passed(json.loads(restart_path.read_text()), previous)):
        return
    before = metrics()
    result = dict(schema_version=2, started_at=datetime.now(timezone.utc).isoformat(),
                  before=before, phase="disconnecting")
    path.write_text(json.dumps(result, indent=2))
    connected = False
    try:
        command("docker", "network", "disconnect", "bigdata-stand", "collector")
        disconnected_at = time.monotonic()
        result["phase"] = "disconnected"
        path.write_text(json.dumps(result, indent=2))
        time.sleep(60)
        during = metrics()
        result.update(during=during, disconnected_seconds=time.monotonic()-disconnected_at)
    finally:
        command("docker", "network", "connect", "--alias", "collector", "bigdata-stand", "collector", check=False)
        networks = json.loads(command("docker", "inspect", "--format", '{{json .NetworkSettings.Networks}}', "collector"))
        connected = "bigdata-stand" in networks
        result["phase"] = "reconnected"
        result["reconnected"] = metrics()
        path.write_text(json.dumps(result, indent=2))
    for _ in range(90):
        after = metrics()
        if after["events"] > result["reconnected"]["events"]:
            break
        time.sleep(1)
    result.update(after=after, finished_at=datetime.now(timezone.utc).isoformat(),
                  passed=bool(connected))
    result["passed"] = network_check_passed(result)
    path.write_text(json.dumps(result, indent=2))
    if not result["passed"]:
        raise RuntimeError("network experiment did not meet acceptance; inspect saved evidence")
    command("docker", "compose", "restart", "--timeout", "30", "collector")
    time.sleep(8)
    command("docker", "compose", "stop", "--timeout", "30", "collector")
    try:
        audit = json.loads(command("python3", "jobs/check_lr1.py", "--layer", "stream",
                                   "--output", "data/evidence/restart-audit.json"))
    finally:
        command("docker", "compose", "--profile", "lab1", "up", "-d", "collector")
    print(json.dumps(dict(network_passed=result["passed"], restart_audit=audit), ensure_ascii=False))


if __name__ == "__main__":
    main()
