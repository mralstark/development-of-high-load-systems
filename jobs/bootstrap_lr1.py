"""Finite LR1 startup: one source connection, history then record with no seam gap."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess


def update_env(path, values):
    remaining = dict(values)
    lines = []
    for line in path.read_text(encoding="utf-8").splitlines():
        key = line.partition("=")[0]
        if key in values:
            lines.append(f"{key}={values[key]}")
            remaining.pop(key, None)
        else:
            lines.append(line)
    lines.extend(f"{k}={v}" for k, v in remaining.items())
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    path.chmod(0o600)


def main():
    root = Path(__file__).resolve().parents[1]
    state = root / "data" / "raw" / "state"
    state.mkdir(parents=True, exist_ok=True)
    plan_path = state / "lr1-plan.json"
    if plan_path.exists():
        plan = json.loads(plan_path.read_text(encoding="utf-8"))
        if plan.get("status") == "record_started":
            subprocess.run(["docker", "compose", "--profile", "lab1", "up", "-d", "collector"],
                           cwd=root, check=True)
            print(json.dumps(plan, indent=2))
            return
    else:
        end = datetime.now(timezone.utc).replace(microsecond=0)
        plan = dict(history_from=(end-timedelta(days=7)).isoformat().replace("+00:00", "Z"),
                    history_to=end.isoformat().replace("+00:00", "Z"),
                    status="history_pending")
        plan_path.write_text(json.dumps(plan, indent=2), encoding="utf-8")
    update_env(root / ".env", {"COLLECTOR_HISTORY_FROM": plan["history_from"],
                              "COLLECTOR_HISTORY_TO": plan["history_to"],
                              "COLLECTOR_RECORD_SINCE": plan["history_to"]})
    run = lambda args: subprocess.run(args, cwd=root, check=True)
    run(["docker", "compose", "stop", "collector"])
    run(["docker", "compose", "run", "--rm", "collector", "backfill"])
    run(["python3", "jobs/check_lr1.py", "--layer", "history", "--history-from", plan["history_from"],
         "--history-to", plan["history_to"], "--output", "data/history-check.json"])
    run(["docker", "compose", "--profile", "lab1", "up", "-d"])
    plan.update(status="record_started", record_service_started=datetime.now(timezone.utc).isoformat())
    plan_path.write_text(json.dumps(plan, indent=2), encoding="utf-8")
    print(json.dumps(plan, indent=2))


if __name__ == "__main__":
    main()
