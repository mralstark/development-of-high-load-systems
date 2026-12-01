"""A coordinated stop/audit/restore operation, with a new evidence file each time."""
import argparse
from datetime import datetime, timezone
from pathlib import Path

from maintenance_lr1 import MaintenanceLock, run_command, stopped_collector

ROOT = Path(__file__).resolve().parents[1]


def evidence_output(root, requested=None):
    path = Path(requested) if requested else Path("data/evidence") / (
        "audit-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + ".json")
    path = (Path(root) / path).resolve() if not path.is_absolute() else path.resolve()
    if path.is_relative_to((Path(root) / "reports").resolve()):
        raise ValueError("reports contains frozen evidence; choose a new data/evidence output")
    if path.exists():
        raise FileExistsError("refuse to overwrite an earlier audit: " + str(path))
    return path


def audit_locked(args, root):
    output = evidence_output(root, args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    command = ["python3", "jobs/measure_lr1.py" if args.measurement else "jobs/check_lr1.py",
               "--output", str(output)]
    if not args.measurement:
        command += ["--layer", args.layer]
        if args.history_from:
            command += ["--history-from", args.history_from, "--history-to", args.history_to]
    with stopped_collector(root):
        # Failure is returned only after stopped_collector restored prior state.
        completed = run_command(command, root=root, cwd=root, check=False)
    return completed.returncode


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layer", choices=("stream", "history", "both"), default="both")
    parser.add_argument("--history-from")
    parser.add_argument("--history-to")
    parser.add_argument("--measurement", action="store_true",
                        help="measure all currently retained record data, not the frozen October day")
    parser.add_argument("--output")
    args = parser.parse_args(argv)
    if bool(args.history_from) != bool(args.history_to):
        parser.error("provide both history bounds")
    with MaintenanceLock(ROOT, blocking=True):
        return audit_locked(args, ROOT)


if __name__ == "__main__":
    raise SystemExit(main())
