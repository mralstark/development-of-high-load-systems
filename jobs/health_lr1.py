"""Small local supervisor. Only this lab's services and containers are managed."""
from datetime import datetime, timezone
import argparse
import json
import os
from pathlib import Path
import sqlite3
import time

from reclaim_lab_cache import reclaim
from acceptance import network_check_passed, restart_check_passed
from maintenance_lr1 import FileLock, MaintenanceLock, run_command, stopped_collector

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "data" / "evidence"
NOW = datetime.now(timezone.utc)


def run(*args, check=True):
    return run_command(args, root=ROOT, cwd=ROOT, check=check, capture_output=True, text=True, timeout=90).stdout.strip()


def read_json(path, default=None):
    return json.loads(path.read_text()) if path.exists() else (default or {})


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2))
    os.replace(tmp, path)


def service(*args):
    return run("systemctl", *args, check=False)


def launch(unit, script):
    state = service("is-active", unit)
    if state not in ("active", "activating"):
        run("systemd-run", "--collect", "--unit=" + unit, "-p", "User=student",
            "-p", "WorkingDirectory=" + str(ROOT), "-p", "MemoryHigh=192M",
            "-p", "MemoryMax=384M", "-p", "MemorySwapMax=0",
            "/usr/bin/python3", str(ROOT / "jobs" / script), check=False)


def health_once(args):
    health_path = EVIDENCE / "health-latest.json"
    previous = read_json(health_path)
    kernel_boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    init_start = Path("/proc/1/stat").read_text().split(") ", 1)[1].split()[19]
    # WSL distributions share a kernel. A distro restart changes PID 1's start
    # ticks even when another distro keeps the common kernel boot ID unchanged.
    result = dict(checked_at=NOW.isoformat(), host_memory_pressure=args.pressure,
                  boot_id=kernel_boot + ":init=" + init_start,
                  kernel_boot_id=kernel_boot, distro_init_start_ticks=init_start)
    try:
        with MaintenanceLock(ROOT):
            if service("is-active", "docker.service") != "active":
                service("start", "docker.service")
            ids = run("docker", "ps", "-q", "--filter", "label=com.docker.compose.project=bigdata-stand",
                      "--filter", "label=com.docker.compose.service=collector").splitlines()
            containers = []
            for identity in ids:
                item = json.loads(run("docker", "inspect", "--format", '{{json .State}}', identity))
                mode = json.loads(run("docker", "inspect", "--format", '{{json .Config.Cmd}}', identity))[0]
                containers.append(dict(id=identity, mode=mode, started_at=item["StartedAt"], oom_killed=item["OOMKilled"]))
            result["containers"] = containers
            plan = read_json(ROOT / "data" / "raw" / "state" / "lr1-plan.json")
            result["plan_status"] = plan.get("status")
            pressure_pause = EVIDENCE / "pressure-paused.json"
            if args.pressure == "critical" and any(c["mode"] == "backfill" for c in containers):
                service("stop", "lr1-bootstrap.service")
                for item in containers:
                    run("docker", "stop", "--time", "30", item["id"], check=False)
                result["cache_reclaim"] = reclaim(ROOT / "data" / "raw")
                save(pressure_pause, dict(paused_at=NOW.isoformat(), reason="Windows available RAM below 350 MiB"))
                result["action"] = "paused_history_for_host_memory"
                containers = []
                result["containers"] = []
            elif args.pressure == "normal":
                if pressure_pause.exists():
                    pressure_pause.unlink()
                    service("reset-failed", "lr1-bootstrap.service")
                if service("is-active", "lr1-bootstrap.service") not in ("active", "activating"):
                    service("start", "--no-block", "lr1-bootstrap.service")
                elif plan.get("status") == "record_started" and not containers:
                    run("docker", "compose", "--profile", "lab1", "up", "-d", "collector")
            if containers and time.time() - previous.get("resource_sample_epoch", 0) >= 300:
                for item in containers:
                    run("docker", "update", "--cpus=1", "--pids-limit=128", item["id"])
                    pid = int(run("docker", "inspect", "--format", '{{.State.Pid}}', item["id"]))
                    if pid <= 0:
                        continue
                    membership = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::", 1)[1]
                    cgroup = (Path("/sys/fs/cgroup") / membership.lstrip("/")).resolve()
                    if not cgroup.is_relative_to(Path("/sys/fs/cgroup")) or cgroup == Path("/sys/fs/cgroup"):
                        raise ValueError("refuse a non-container cgroup for memory control")
                    # Preserve the official 512 MiB hard cap. Bound reclaimable cache
                    # with a softer threshold; exceeding memory.high does not OOM-kill.
                    (cgroup / "memory.high").write_text(str(192 * 1024 * 1024))
                    item["soft_memory_target_bytes"] = 192 * 1024 * 1024
                stats = run("docker", "stats", "--no-stream", "--format", '{{json .}}', *(c["id"] for c in containers))
                result["container_stats"] = [json.loads(line) for line in stats.splitlines()]
                result["resource_sample_epoch"] = time.time()
                with (EVIDENCE / "resources.jsonl").open("a") as f:
                    f.write(json.dumps(dict(ts=NOW.isoformat(), containers=result["container_stats"])) + "\n")
            else:
                result["resource_sample_epoch"] = previous.get("resource_sample_epoch", 0)
            database = ROOT / "data" / "raw" / "state" / "collector.sqlite3"
            if database.exists():
                db = sqlite3.connect(f"file:{database.as_posix()}?mode=ro", uri=True)
                result["files"] = [dict(mode=m, rows=n, gzip_bytes=b, first_event=lo, last_event=hi)
                                   for m,n,b,lo,hi in db.execute(
                                       "SELECT mode,sum(rows),sum(gzip_bytes),min(min_event),max(max_event) FROM files GROUP BY mode")]
                windows = db.execute("SELECT start,end FROM observations WHERE mode='record'").fetchall()
                result["committed_record_seconds"] = sum(
                    (datetime.fromisoformat(b.replace("Z", "+00:00"))-
                     datetime.fromisoformat(a.replace("Z", "+00:00"))).total_seconds() for a,b in windows)
                db.close()
            network = read_json(EVIDENCE / "network-outage.json")
            restart = read_json(EVIDENCE / "restart-audit.json")
            result["network_check_passed"] = network_check_passed(network)
            result["container_restart_passed"] = restart_check_passed(restart, network)
            if plan.get("status") == "record_started" and any(c["mode"] == "record" for c in containers):
                if not (result["network_check_passed"] and result["container_restart_passed"]):
                    launch("lr1-operational-checks.service", "operational_checks.py")
                reboot_path = EVIDENCE / "wsl-reboot-check.json"
                reboot = read_json(reboot_path)
                if result["network_check_passed"] and result["container_restart_passed"] and not reboot:
                    before_rows = next((x["rows"] for x in result.get("files", []) if x["mode"] == "record"), 0)
                    save(reboot_path, dict(phase="prepared", before_boot_id=result["boot_id"],
                                           before_rows=before_rows, prepared_at=NOW.isoformat()))
                    result["request_wsl_restart"] = True
                elif reboot.get("phase") in ("prepared", "awaiting_data") and reboot["before_boot_id"] != result["boot_id"]:
                    with stopped_collector(ROOT):
                        completed = run_command(["python3", "jobs/check_lr1.py", "--layer", "stream",
                                                    "--output", "data/evidence/wsl-reboot-audit.json"],
                                                   root=ROOT, cwd=ROOT, capture_output=True, text=True)
                        audit = json.loads(completed.stdout)
                    checked = audit["results"][0]
                    passed = checked["valid"] and checked["rows"] > reboot["before_rows"]
                    reboot.update(phase="complete" if passed else "awaiting_data", after_boot_id=result["boot_id"],
                                  after_rows=checked["rows"], passed=passed, checked_at=NOW.isoformat())
                    save(reboot_path, reboot)
                if result.get("committed_record_seconds", 0) >= 86460 and read_json(reboot_path).get("passed"):
                    if not (EVIDENCE / "finalized.json").exists():
                        launch("lr1-finalize.service", "finalize_lr1.py")
            result["wsl_reboot_check"] = read_json(EVIDENCE / "wsl-reboot-check.json")
            result["finalized"] = read_json(EVIDENCE / "finalized.json")
            save(health_path, result)
            print(json.dumps(result, ensure_ascii=False))
    except BlockingIOError:
        result.update(maintenance_busy=True, plan_status=previous.get("plan_status"),
                      files=previous.get("files", []), finalized=read_json(EVIDENCE / "finalized.json"))
        save(health_path, result)
        print(json.dumps(result, ensure_ascii=False))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--pressure", choices=["normal", "critical"], default="normal")
    args = p.parse_args()
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    try:
        with FileLock(EVIDENCE / "health-supervisor.lock"):
            health_once(args)
    except BlockingIOError:
        print(json.dumps(dict(checked_at=NOW.isoformat(), supervisor_busy=True)))


if __name__ == "__main__":
    main()
