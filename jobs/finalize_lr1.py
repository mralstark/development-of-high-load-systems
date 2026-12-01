"""Create dated measurement evidence for human review; never rewrite course docs."""
from datetime import datetime, timezone
import json
from pathlib import Path

from measure_lr1 import measure
from acceptance import network_check_passed, restart_check_passed
from maintenance_lr1 import MaintenanceLock, run_command, stopped_collector

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "data/evidence"


def command(*args):
    return run_command(args, root=ROOT, cwd=ROOT, check=True,
                       capture_output=True, text=True).stdout.strip()


def finalize_locked():
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    marker = EVIDENCE / "finalized.json"
    if marker.exists():
        # An old, reviewed interval is immutable. It does not prove a new run.
        print(json.dumps(dict(status="existing_snapshot_preserved", path=str(marker))))
        return
    with stopped_collector(ROOT):
        result = measure(ROOT / "data/raw")
        if not result["ready_for_daily_report"]:
            raise ValueError("24 hours, raw reconciliation or history coverage not yet satisfied")
        checks = {name: json.loads((EVIDENCE / name).read_text(encoding="utf-8"))
                  for name in ("network-outage.json", "restart-audit.json", "wsl-reboot-check.json")}
        if not (network_check_passed(checks["network-outage.json"]) and
                checks["wsl-reboot-check.json"].get("passed") and
                restart_check_passed(checks["restart-audit.json"], checks["network-outage.json"])):
            raise ValueError("operational checks are incomplete")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    snapshot = EVIDENCE / ("measurement-" + stamp + ".json")
    with snapshot.open("x", encoding="utf-8") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
    backup = command("sh", "jobs/backup_raw.sh", "/mnt/e/CodexLabs/variant025/backups")
    result.update(finalized_at=datetime.now(timezone.utc).isoformat(), backup=backup,
                  snapshot=str(snapshot), status="measurements_ready_for_human_review")
    # SOURCE/CATALOG/NOTES and reports/lr1 are never rewritten by this job.
    # A complete lab defence still needs the student's explanations and the
    # formal hardware condition; automated evidence is not course acceptance.
    with marker.open("x", encoding="utf-8") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
    note = EVIDENCE / ("measurement-" + stamp + ".md")
    with note.open("x", encoding="utf-8") as output:
        output.write("# Measurement awaiting human review\n\n" +
                     "UTC interval: " + result["observation_from"] + " — " + result["observation_to"] + "\n\n" +
                     "Committed record seconds: " + str(result["committed_observation_seconds"]) + "\n" +
                     "Stream rows: " + str(result["stream"]["rows"]) + "\n" +
                     "Forecast bytes (56 days + history): " + str(result["forecast_56_days_plus_history_bytes"]) + "\n\n" +
                     "Check source coverage, conditions and interpretation before updating course documents.\n")
    print(json.dumps(dict(status=result["status"], snapshot=str(snapshot),
                          observation_seconds=result["committed_observation_seconds"])))


def main():
    with MaintenanceLock(ROOT, blocking=True):
        finalize_locked()


if __name__ == "__main__":
    main()
