"""Finite LR1 startup: one source connection, history then record from an explicit logical boundary."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

from maintenance_lr1 import FileLock, MaintenanceLock, run_command, assert_no_backfill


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


BACKFILL_CONTAINER = "lr1-history-loader"


def command(root, *args, check=True):
    return run_command(args, root=root, cwd=root, check=check,
                       capture_output=True, text=True).stdout.strip()


def prepare_backfill(root, plan):
    # Every delayed bootstrap takes its own maintenance lock. No parent probe
    # can grant permission for a later docker up/stop.
    with MaintenanceLock(root, blocking=True):
        result = run_command(("docker", "inspect", "--format", "{{json .State}}", BACKFILL_CONTAINER),
                             root=root, cwd=root, check=False, capture_output=True, text=True)
        if result.returncode == 0:
            state = json.loads(result.stdout)
            labels = json.loads(command(root, "docker", "inspect", "--format", "{{json .Config.Labels}}",
                                        BACKFILL_CONTAINER))
            mode = json.loads(command(root, "docker", "inspect", "--format", "{{json .Config.Cmd}}",
                                      BACKFILL_CONTAINER))
            if (not labels or labels.get("com.docker.compose.project") != "bigdata-stand" or
                    labels.get("com.docker.compose.service") != "collector" or
                    not mode or mode[0] != "backfill"):
                raise RuntimeError("backfill container name belongs to another task; leave it untouched")
            if state.get("Running"):
                command(root, "docker", "compose", "stop", "--timeout", "30", "collector")
                return  # Resume waiting for the same source connection.
            if state.get("ExitCode") == 0:
                command(root, "docker", "compose", "stop", "--timeout", "30", "collector")
                return  # Finished earlier; audit before starting record.
            command(root, "docker", "rm", BACKFILL_CONTAINER)
        assert_no_backfill(root)
        command(root, "docker", "compose", "stop", "--timeout", "30", "collector")
        update_env(root / ".env", {"COLLECTOR_HISTORY_FROM": plan["history_from"],
                                  "COLLECTOR_HISTORY_TO": plan["history_to"],
                                  "COLLECTOR_RECORD_SINCE": plan["history_to"]})
        command(root, "docker", "compose", "run", "--detach", "--name", BACKFILL_CONTAINER,
                "collector", "backfill")


def bootstrap(root):
    state = root / "data/raw/state"
    state.mkdir(parents=True, exist_ok=True)
    plan_path = state / "lr1-plan.json"
    with MaintenanceLock(root, blocking=True):
        if plan_path.exists():
            plan = json.loads(plan_path.read_text(encoding="utf-8"))
        else:
            end = datetime.now(timezone.utc).replace(microsecond=0)
            plan = dict(history_from=(end-timedelta(days=7)).isoformat().replace("+00:00", "Z"),
                        history_to=end.isoformat().replace("+00:00", "Z"), status="history_pending")
            plan_path.write_text(json.dumps(plan, indent=2), encoding="utf-8")
        if plan.get("status") == "record_started":
            assert_no_backfill(root)
            command(root, "docker", "compose", "--profile", "lab1", "up", "-d", "collector")
            print(json.dumps(plan, indent=2))
            return
    prepare_backfill(root, plan)
    # Waiting does not own maintenance.lock. Health can stop this bootstrap
    # and its detached backfill container when host memory is critical.
    code = command(root, "docker", "wait", BACKFILL_CONTAINER)
    with MaintenanceLock(root, blocking=True):
        if code != "0":
            command(root, "docker", "rm", BACKFILL_CONTAINER, check=False)
            raise RuntimeError("backfill did not finish successfully; inspect its logs")
        command(root, "python3", "jobs/check_lr1.py", "--layer", "history", "--history-from", plan["history_from"],
                "--history-to", plan["history_to"], "--output", "data/history-check.json")
        command(root, "docker", "rm", BACKFILL_CONTAINER)
        command(root, "docker", "compose", "--profile", "lab1", "up", "-d")
        plan.update(status="record_started", record_service_started=datetime.now(timezone.utc).isoformat())
        plan_path.write_text(json.dumps(plan, indent=2), encoding="utf-8")
        print(json.dumps(plan, indent=2))


def main():
    root = Path(__file__).resolve().parents[1]
    # One bootstrap owner, even for simultaneous manual/systemd invocations.
    with FileLock(root / "data/raw/state/bootstrap.lock"):
        bootstrap(root)


if __name__ == "__main__":
    main()
