"""Host-side LR4 DuckDB loads and real EXPLAIN ANALYZE measurements.

Run only against the student's existing clean S3 layer. No source collection.
The official DuckDB container sees data/duckdb/init.sql; SQL is sent over stdin.
"""
import argparse
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
TABLE = "lake.clean.events"
CLEAN = "s3://lake/clean/events/event_date=*/*.parquet"
QUERY = "SELECT date_trunc('hour', event_time) AS hour, type, count(*) AS events FROM lake.clean.events"


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def json_results(text):
    decoder, results, offset = json.JSONDecoder(), [], 0
    while offset < len(text):
        start = text.find("[", offset)
        if start < 0:
            break
        try:
            value, length = decoder.raw_decode(text[start:])
        except json.JSONDecodeError:
            offset = start + 1
            continue
        if isinstance(value, list):
            results.append(value)
        offset = start + length
    if not results:
        raise ValueError("DuckDB did not produce JSON rows; inspect the saved output")
    return results[-1]


def safe_diagnostics(text, private_init):
    # CLI parser diagnostics may repeat an init.sql line containing credentials.
    # Remove its known secret values first, then omit connection statements.
    values = re.findall(r"\b(?:KEY_ID|SECRET|TOKEN)\s*'((?:[^']|'')*)'", private_init, re.I)
    for value in sorted(set(values), key=len, reverse=True):
        if value:
            text = text.replace(value, "<redacted>").replace(value.replace("''", "'"), "<redacted>")
    return "\n".join("[private connection statement omitted]" if re.search(
        r"CREATE\s+SECRET|\bATTACH\b", line, re.I) else line for line in text.splitlines())


def profile_stats(plan):
    text = re.sub(r"\x1b\[[0-9;]*m", "", plan)
    files = re.findall(r"Total Files Read:\s*([0-9,]+)", text, re.I)
    block = text.find("HTTPFS HTTP Stats")
    match = re.search(r"\bin:\s*([0-9.,]+)\s*(bytes|KiB|MiB|GiB|KB|MB|GB|B)\b",
                      text[block:block+2000], re.I) if block >= 0 else None
    if not files or match is None:
        raise ValueError("EXPLAIN ANALYZE lacks Total Files Read or HTTPFS in bytes; do not infer them from object sizes")
    value = float(match[1].replace(",", ""))
    unit = match[2].lower()
    scale = {"b": 1, "bytes": 1, "kb": 1000, "mb": 1000**2, "gb": 1000**3,
             "kib": 1024, "mib": 1024**2, "gib": 1024**3}[unit]
    return dict(files_read=sum(int(v.replace(",", "")) for v in files),
                http_in_display=match.group(0), http_in_bytes_from_display=value*scale,
                byte_precision="rounded value displayed by DuckDB HTTPFS HTTP Stats")


def planned_periods(days):
    selected = sorted({date.fromisoformat(d) for d in days})
    if len(selected) < 2 or any(b-a != timedelta(days=1) for a,b in zip(selected, selected[1:])):
        raise ValueError("use at least two consecutive ready clean days")
    result = []
    for day in selected[:-1]:
        start = datetime.combine(day, datetime.min.time(), timezone.utc)
        result.append((start, start+timedelta(days=1), "day"))
    start = datetime.combine(selected[-1], datetime.min.time(), timezone.utc)
    result.extend((start+timedelta(hours=h), start+timedelta(hours=h+1), "hour") for h in range(24))
    return result


class Runner:
    def __init__(self, evidence):
        self.evidence = evidence
        evidence.mkdir(parents=True, exist_ok=False)

    def duck(self, sql, tag, *, rows=False):
        command = ["docker", "compose", "run", "--rm", "-T", "duckdb", "-init", "init.sql", "-json", "-bail"]
        started = time.monotonic()
        result = subprocess.run(command, cwd=ROOT, input=sql, text=True, capture_output=True, timeout=3600)
        # Source SQL never contains credentials: they are in the private init file.
        (self.evidence / (tag+".sql")).write_text(sql, encoding="utf-8")
        if result.returncode:
            private_init = (ROOT / "data/duckdb/init.sql").read_text(encoding="utf-8")
            diagnostic = safe_diagnostics(result.stderr, private_init)
            (self.evidence / (tag+"-error.txt")).write_text(diagnostic, encoding="utf-8")
            print(diagnostic, flush=True)
            raise RuntimeError(f"DuckDB step {tag} failed (exit {result.returncode}); see sanitized {tag}-error.txt")
        (self.evidence / (tag+".txt")).write_text(result.stdout, encoding="utf-8")
        print(json.dumps(dict(step=tag, elapsed_seconds=round(time.monotonic()-started, 3))), flush=True)
        return json_results(result.stdout) if rows else result.stdout

    def repeat_hour(self, period, template):
        start, end = period["start"], period["end"]
        counts = ("WITH snapshot_info AS (SELECT arg_max(snapshot_id, sequence_number) AS snapshot_id, "
                  "count(*) AS snapshot_count FROM iceberg_snapshots(lake.clean.events)), "
                  "row_counts AS (SELECT count(*) AS rows, count(DISTINCT event_key) AS unique_keys, "
                  "count(*) FILTER (WHERE event_time >= TIMESTAMPTZ "+quote(start)+
                  " AND event_time < TIMESTAMPTZ "+quote(end)+") AS hour_rows "
                  "FROM lake.clean.events) SELECT * FROM row_counts CROSS JOIN snapshot_info;")
        before = self.duck(counts, "repeat-before", rows=True)[0]
        if not before["hour_rows"]:
            raise ValueError("idempotency proof requires an existing nonempty hour")
        prefix = (f"SET VARIABLE load_from = TIMESTAMPTZ {quote(start)};\n"
                  f"SET VARIABLE load_to = TIMESTAMPTZ {quote(end)};\n"
                  f"SET VARIABLE clean_glob = {quote(period['clean_source'])};\n")
        loaded = self.duck(prefix+template, "repeat-load", rows=True)[0]
        after = self.duck(counts, "repeat-after", rows=True)[0]
        unchanged = all(before[key] == after[key] for key in ("rows", "unique_keys", "hour_rows"))
        new_snapshot = before["snapshot_id"] != after["snapshot_id"] and after["snapshot_count"] > before["snapshot_count"]
        result = dict(start=start, end=end, clean_source=period["clean_source"], before=before,
                      repeated_load=loaded, after=after, counts_unchanged=unchanged,
                      new_snapshot=new_snapshot, idempotent=unchanged and new_snapshot)
        (self.evidence / "repeat.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        if not result["idempotent"]:
            raise ValueError("repeating the last hour did not preserve counts and publish a new snapshot")
        return result

    def load(self, days, clean, reset=False):
        if reset:
            self.duck("DROP TABLE IF EXISTS lake.clean.events;", "reset-own-table")
        self.duck((ROOT / "jobs/lab4_create.sql").read_text(encoding="utf-8"), "create")
        check = self.duck("SELECT count(*) AS n FROM lake.clean.events;", "initial-count", rows=True)[0]["n"]
        if check:
            raise ValueError("table is nonempty; use period SQL for an idempotent rerun, or explicit --reset for the complete exercise")
        template = (ROOT / "jobs/iceberg_load.sql").read_text(encoding="utf-8")
        log = []
        for index,(start,end,kind) in enumerate(planned_periods(days)):
            period_clean = clean.replace("event_date=*", "event_date="+start.date().isoformat())
            prefix = (f"SET VARIABLE load_from = TIMESTAMPTZ {quote(start.isoformat())};\n"
                      f"SET VARIABLE load_to = TIMESTAMPTZ {quote(end.isoformat())};\n"
                      f"SET VARIABLE clean_glob = {quote(period_clean)};\n")
            count = self.duck(prefix+template, f"load-{index:02}-{kind}", rows=True)[0]
            if count["period_rows"] != count["period_unique_keys"]:
                raise ValueError("period contains duplicate event_key values")
            if log and (count["snapshot_count"] <= log[-1]["snapshot_count"] or
                        count["snapshot_id"] == log[-1]["snapshot_id"]):
                raise ValueError("period did not publish a new snapshot")
            log.append(dict(start=start.isoformat(), end=end.isoformat(), kind=kind,
                            clean_source=period_clean, **count))
        check = self.duck("SELECT count(*) AS rows, count(DISTINCT event_key) AS unique_keys FROM lake.clean.events;",
                          "loaded-count", rows=True)[0]
        if check["rows"] != check["unique_keys"] or check["rows"] != sum(r["period_rows"] for r in log):
            raise ValueError("loaded row counts do not reconcile")
        last_hour = next(period for period in reversed(log) if period["kind"] == "hour" and period["period_rows"] > 0)
        repeat = self.repeat_hour(last_hour, template)
        location = self.duck("SELECT metadata_location FROM iceberg_load_table_response(lake.clean.events);",
                             "metadata-location", rows=True)[0]["metadata_location"]
        self.duck(f"SELECT * FROM iceberg_snapshots({quote(location)});", "snapshots")
        self.duck(f"SELECT * FROM iceberg_metadata({quote(location)});", "data-files")
        result = dict(days=days, clean_source=clean, periods=log, table=TABLE, metadata_location=location,
                      last_day=days[-1], row_check=check, initial_insert_periods=len(log),
                      repeated_hour=dict(start=repeat["start"], end=repeat["end"], evidence="repeat.json"),
                      hidden_partition="day(event_time)", schema_version=1)
        (self.evidence / "load-result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        return result

    def pruning(self, day):
        start = date.fromisoformat(day)
        predicate = (f" WHERE event_time >= TIMESTAMPTZ {quote(start.isoformat()+'T00:00:00+00:00')}"
                     f" AND event_time < TIMESTAMPTZ {quote((start+timedelta(days=1)).isoformat()+'T00:00:00+00:00')}")
        result = {}
        for tag,where in [("all-days", ""), ("one-day", predicate)]:
            query = QUERY+where+" GROUP BY 1,2 ORDER BY 1,2;"
            rows = self.duck("EXPLAIN ANALYZE "+query, "explain-"+tag, rows=True)
            plan = "\n".join(str(v) for row in rows for v in row.values())
            (self.evidence / ("plan-"+tag+".txt")).write_text(plan, encoding="utf-8")
            result[tag] = dict(query=query, **profile_stats(plan))
        result["day"] = day
        result["pruning_confirmed"] = (result["one-day"]["files_read"] < result["all-days"]["files_read"] and
                                        result["one-day"]["http_in_bytes_from_display"] < result["all-days"]["http_in_bytes_from_display"])
        (self.evidence / "pruning-result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        if not result["pruning_confirmed"]:
            raise ValueError("the measured query did not reduce both files and HTTP bytes")
        return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", required=True, help="comma-separated consecutive ready clean days")
    parser.add_argument("--clean-glob", default=CLEAN)
    parser.add_argument("--action", choices=("load", "pruning", "all"), default="all")
    parser.add_argument("--query-day", help="same measured UTC day as LR2; defaults to last loaded day")
    parser.add_argument("--reset", action="store_true", help="explicitly recreate only lake.clean.events")
    parser.add_argument("--evidence-dir", type=Path)
    args = parser.parse_args(argv)
    days = sorted({date.fromisoformat(d.strip()).isoformat() for d in args.days.split(",")})
    planned_periods(days)
    query_day = date.fromisoformat(args.query_day).isoformat() if args.query_day else days[-1]
    if query_day not in days:
        parser.error("query-day must be among loaded clean days")
    evidence = args.evidence_dir or ROOT / "data/evidence/lab4" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if not evidence.is_absolute():
        evidence = ROOT / evidence
    runner = Runner(evidence)
    result = {}
    if args.action in ("load", "all"):
        result["load"] = runner.load(days, args.clean_glob, args.reset)
    if args.action in ("pruning", "all"):
        result["pruning"] = runner.pruning(query_day)
    print(json.dumps(dict(evidence=str(evidence), completed=list(result))), flush=True)


if __name__ == "__main__":
    main()
