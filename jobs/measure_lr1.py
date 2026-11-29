"""Produce measured LR1 rates/forecast; an incomplete day is explicitly unready."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3

from check_lr1 import audit


def input_byte_measurement(observations, wall_seconds):
    """Do not turn absent old counters into fabricated zero-byte measurements."""
    names = ("source_jsonl_bytes", "source_gzip_bytes", "kept_source_jsonl_bytes", "kept_source_gzip_bytes")
    measured = []
    for begin, finish, encoded in observations:
        values = json.loads(encoded)
        if (values.get("source_byte_representation") == "canonical-source-jsonl-v1" and
                all(isinstance(values.get(k), (int, float)) and not isinstance(values[k], bool)
                    and values[k] >= 0 for k in names)):
            measured.append(values)
    status = "not_measured" if not measured else "complete" if len(measured) == len(observations) else "partial"
    complete = status == "complete" and wall_seconds > 0
    return dict(status=status, total_observations=len(observations), measured_observations=len(measured),
                representation="compact UTF-8 source JSON plus LF, without SSE or the four added contract fields",
                compression="sum of independent level-6 gzip members closed per committed observation; empty input is zero bytes",
                note="Kept-source bytes use the same source representation; raw-file bytes also include added contract fields. Partial observations are not a full-interval rate.",
                measured_bytes={k: sum(v[k] for v in measured) if measured else None for k in names},
                bytes_per_day={k: sum(v[k] for v in measured) * 86400 / wall_seconds if complete else None for k in names})


def measure(raw):
    database = raw / "state" / "collector.sqlite3"
    if not database.is_file():
        raise ValueError("no collector state; start collection first")
    plan_path = raw / "state" / "lr1-plan.json"
    plan = json.loads(plan_path.read_text(encoding="utf-8")) if plan_path.exists() else None
    db = sqlite3.connect(f"file:{database.as_posix()}?mode=ro", uri=True)
    try:
        observations = db.execute("SELECT start,end,counters FROM observations WHERE mode='record'").fetchall()
        checkpoint_complete = False
        if plan:
            checkpoint = "backfill:" + ":".join(
                datetime.fromisoformat(plan[k].replace("Z", "+00:00")).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                for k in ("history_from", "history_to"))
            row = db.execute("SELECT complete FROM checkpoints WHERE name=?", (checkpoint,)).fetchone()
            checkpoint_complete = bool(row and row[0])
    finally:
        db.close()
    counters = Counter()
    running_seconds = 0.0
    for _, _, encoded in observations:
        counters.update({k: v for k, v in json.loads(encoded).items() if isinstance(v, (int, float))})
    for begin, finish, _ in observations:
        running_seconds += (datetime.fromisoformat(finish.replace("Z", "+00:00")) -
                            datetime.fromisoformat(begin.replace("Z", "+00:00"))).total_seconds()
    start = min((o[0] for o in observations), default=None)
    end = max((o[1] for o in observations), default=None)
    seconds = ((datetime.fromisoformat(end.replace("Z", "+00:00")) -
                datetime.fromisoformat(start.replace("Z", "+00:00"))).total_seconds()) if start else 0
    stream = audit(raw, "stream", None)
    history = audit(raw, "history", None,
                    history_from=plan["history_from"] if plan else None,
                    history_to=plan["history_to"] if plan else None)
    history_covered = history["valid"] and checkpoint_complete
    factor = 86400 / seconds if seconds > 0 else 0
    daily_gzip = stream["gzip_bytes"] * factor
    forecast = daily_gzip * 56 + history["gzip_bytes"]
    aligned = counters["kept"] == stream["rows"]
    return dict(observation_from=start, observation_to=end, wall_seconds=seconds,
                committed_observation_seconds=running_seconds,
                includes_retries_and_process_downtime=True, counters=dict(counters),
                events_per_minute_before_filter=counters["got"]*60/seconds if seconds else None,
                events_per_minute_after_filter=counters["kept"]*60/seconds if seconds else None,
                stream_json_bytes_per_day=stream["json_bytes"]*factor,
                stream_gzip_bytes_per_day=daily_gzip, history_gzip_bytes=history["gzip_bytes"],
                forecast_56_days_plus_history_bytes=forecast,
                raw_limit_bytes=20_000_000_000, forecast_fits_raw_limit=forecast <= 20_000_000_000,
                counters_match_closed_files=aligned, history_covered=history_covered,
                ready_for_daily_report=bool(seconds >= 86400 and running_seconds >= 86400 and aligned and stream["valid"] and history_covered),
                stream=stream, history=history, input_byte_measurement=input_byte_measurement(observations, seconds),
                limitations=["Only closed files and committed observations are counted; stop the collector for the final snapshot.",
                             "The interval is all retained committed record observations, not an arbitrary selected calendar day.",
                             "Daily byte values are averages normalized to 86400 wall seconds of the shown interval.",
                             "Retention removes old raw files; compare counters before the first rotation.",
                             "Network/CPU/disk throughput bottlenecks require measured resource evidence."])


def validate_output(path, overwrite=False):
    frozen = Path(__file__).resolve().parents[1] / "reports" / "lr1"
    if path.resolve().is_relative_to(frozen.resolve()):
        raise ValueError("reports/lr1 contains frozen evidence; use a new output outside that directory")
    if path.exists() and not overwrite:
        raise ValueError("output already exists; choose a new name or explicitly pass --overwrite")


def write_measurement(result, output, overwrite=False):
    validate_output(output, overwrite)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w" if overwrite else "x", encoding="utf-8") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--raw", type=Path, default=Path("data/raw"))
    p.add_argument("--output", type=Path, help="new result path; default: dated data/evidence/measurement-*.json")
    p.add_argument("--overwrite", action="store_true", help="explicitly replace an ordinary output, never frozen evidence")
    args = p.parse_args()
    output = args.output or Path("data/evidence") / ("measurement-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ") + ".json")
    if output.resolve().is_relative_to(args.raw.resolve()):
        p.error("measurement output must stay outside the raw data/state directory")
    try:
        validate_output(output, args.overwrite)
        result = measure(args.raw.resolve())
        write_measurement(result, output, args.overwrite)
    except (ValueError, OSError, sqlite3.Error) as exc:
        p.error(str(exc))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["ready_for_daily_report"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
