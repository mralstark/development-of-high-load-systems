"""Produce measured LR1 rates/forecast; an incomplete day is explicitly unready."""
import argparse
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import sqlite3

from check_lr1 import audit, check_history_coverage


def measure(raw):
    database = raw / "state" / "collector.sqlite3"
    if not database.is_file():
        raise ValueError("no collector state; start collection first")
    db = sqlite3.connect(f"file:{database.as_posix()}?mode=ro", uri=True)
    observations = db.execute("SELECT start,end,counters FROM observations WHERE mode='record'").fetchall()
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
    stream, history = audit(raw, "stream", None), audit(raw, "history", None)
    plan_path = raw / "state" / "lr1-plan.json"
    history_covered = False
    if plan_path.exists():
        plan = json.loads(plan_path.read_text())
        check_history_coverage(history, plan["history_from"], plan["history_to"])
        checkpoint = "backfill:" + ":".join(
            datetime.fromisoformat(plan[k].replace("Z", "+00:00")).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            for k in ("history_from", "history_to"))
        row = db.execute("SELECT complete FROM checkpoints WHERE name=?", (checkpoint,)).fetchone()
        history_covered = history["valid"] and bool(row and row[0])
    db.close()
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
                stream=stream, history=history,
                limitations=["Only closed files and committed observations are counted; stop the collector for the final snapshot.",
                             "Daily byte values are averages normalized to 86400 wall seconds of the shown interval.",
                             "Retention removes old raw files; compare counters before the first rotation.",
                             "Network/CPU/disk throughput bottlenecks require measured resource evidence."])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--raw", type=Path, default=Path("data/raw"))
    p.add_argument("--output", type=Path, default=Path("data/lr1-measurement.json"))
    args = p.parse_args()
    result = measure(args.raw.resolve())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["ready_for_daily_report"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
