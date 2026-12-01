"""Clean saved S3 raw by event date; a terminal day without raw D+1 stays pending."""
import argparse
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import time

from lab3_common import ROOT, connect_duckdb, lake_settings, list_objects, s3_client


def raw_manifest(objects, prefix="raw"):
    pattern = re.compile(re.escape(prefix.rstrip("/")) +
                         r"/(stream|history)/dt=(\d{4}-\d{2}-\d{2})/(?:hour=(\d{2})/)?[^/]+\.jsonl\.gz$")
    result = []
    for item in objects:
        match = pattern.fullmatch(item["Key"])
        if not match:
            continue
        layer, day, hour = match.groups()
        date.fromisoformat(day)
        if layer == "stream" and (hour is None or int(hour) > 23):
            continue
        if layer == "history" and hour is not None:
            continue
        result.append(dict(key=item["Key"], bytes=item["Size"], layer=layer, day=day))
    return sorted(result, key=lambda item: item["key"])


def day_plan(manifest, requested=None):
    by_day = {}
    for item in manifest:
        by_day.setdefault(item["day"], []).append(item)
    if not by_day:
        return []
    if requested:
        days = [date.fromisoformat(requested)]
    else:
        first, last = map(date.fromisoformat, (min(by_day), max(by_day)))
        days = [first + timedelta(days=n) for n in range((last-first).days + 1)]
    plans = []
    for day in days:
        current, following = str(day), str(day + timedelta(days=1))
        reason = None
        if current not in by_day:
            reason = "raw_D_absent"
        elif following not in by_day:
            reason = "raw_Dplus1_absent"
        plans.append(dict(day=current, status="pending" if reason else "ready", reason=reason,
                          inputs=by_day.get(current, []) + by_day.get(following, [])))
    return plans


def object_digest(client, bucket, key):
    response = client.get_object(Bucket=bucket, Key=key)
    body, result = response["Body"], hashlib.sha256()
    try:
        while chunk := body.read(1024 * 1024):
            result.update(chunk)
    finally:
        body.close()
    return result.hexdigest()


def sql_block(sql, name):
    return sql.split("-- LAB3_" + name + "_BEGIN", 1)[1].split("-- LAB3_" + name + "_END", 1)[0]


def execute_clean_sql(connection, sql, files, day):
    """One S3 JSON file per scan keeps decoder/projection memory bounded.

    The cleaning logic remains in clean.sql. Only input batching is managed
    here; one complete D is deduplicated and written after every file is read.
    """
    connection.execute("DROP TABLE IF EXISTS clean_events_D; DROP TABLE IF EXISTS lake_candidates; DROP TABLE IF EXISTS lake_input_counts")
    connection.execute(sql.split("-- LAB3_INPUT_VIEW_BEGIN", 1)[0])
    for number, uri in enumerate(files):
        connection.execute("SET VARIABLE raw_files = ?", [[uri]])
        connection.execute(sql_block(sql, "INPUT_VIEW"))
        counts = sql_block(sql, "COUNTS")
        candidates = sql_block(sql, "CANDIDATES")
        if number:
            counts = counts.replace("CREATE OR REPLACE TEMP TABLE lake_input_counts AS", "INSERT INTO lake_input_counts", 1)
            candidates = candidates.replace("CREATE OR REPLACE TEMP TABLE lake_candidates AS", "INSERT INTO lake_candidates", 1)
        connection.execute(counts)
        connection.execute(candidates)
        if (number + 1) % 8 == 0 or number + 1 == len(files):
            print(json.dumps(dict(msg="clean_inputs_read", day=day, files=number+1, total_files=len(files))), flush=True)
    connection.execute(sql_block(sql, "READY"))
    connection.execute(sql_block(sql, "FINAL"))


def clean_day(connection, client, bucket, plan, sql):
    if plan["status"] != "ready":
        return plan
    key = "clean/events/event_date=" + plan["day"] + "/events.parquet"
    started = time.monotonic()
    uri = "s3://" + bucket + "/" + key
    connection.execute("SET VARIABLE day = ?", [date.fromisoformat(plan["day"])])
    files = ["s3://" + bucket + "/" + item["key"] for item in plan["inputs"]]
    connection.execute("SET VARIABLE raw_files = ?", [files])
    connection.execute("SET VARIABLE clean_output = ?", [uri])
    execute_clean_sql(connection, sql, files, plan["day"])
    cursor = connection.execute("SELECT * FROM lab3_clean_stats")
    stats = dict(zip([c[0] for c in cursor.description], cursor.fetchone()))
    stats["day"] = str(stats["day"])
    invalid = connection.execute("SELECT invalid_reason,count(*) FROM lake_candidates "
                                 "WHERE invalid_reason IS NOT NULL GROUP BY invalid_reason ORDER BY invalid_reason").fetchall()
    head = client.head_object(Bucket=bucket, Key=key)
    digest = object_digest(client, bucket, key)
    # Deterministic one-file output, with bounded cleanup of obsolete files in
    # this exact partition only. No raw or Iceberg namespace is touched.
    partition = key.rsplit("/", 1)[0] + "/"
    stale = [item["Key"] for item in list_objects(client, bucket, partition)
             if item["Key"] != key and item["Key"].endswith(".parquet")
             and item["Key"].rsplit("/", 1)[0] + "/" == partition]
    if len(stale) > 10000:
        raise ValueError("unexpectedly many stale files in one clean partition")
    for offset in range(0, len(stale), 1000):
        response = client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in stale[offset:offset+1000]]})
        if response.get("Errors"):
            raise RuntimeError("could not remove obsolete files in the clean partition")
    return dict(plan, status="cleaned", output=uri, output_bytes=head["ContentLength"], sha256=digest,
                stats=stats, invalid_reasons=dict(invalid), stale_files_removed=len(stale),
                elapsed_seconds=round(time.monotonic()-started, 6))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--day", help="UTC event day YYYY-MM-DD")
    selection.add_argument("--all", action="store_true", help="plan every accumulated raw partition day (default)")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute", action="store_true", help="write deterministic clean partition objects")
    mode.add_argument("--dry-run", action="store_true", help="list the plan only (default)")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.output and args.output.exists():
        parser.error("output already exists; choose a new evidence file")
    bucket, prefix = lake_settings()
    client = s3_client()
    manifest = raw_manifest(list_objects(client, bucket, prefix + "/"), prefix)
    plans = day_plan(manifest, args.day)
    results = plans
    if args.execute and any(p["status"] == "ready" for p in plans):
        connection = connect_duckdb()
        try:
            sql = (ROOT / "jobs/clean.sql").read_text(encoding="utf-8")
            results = []
            for plan in plans:
                day = clean_day(connection, client, bucket, plan, sql)
                results.append(day)
                print(json.dumps(dict(msg="clean_day_finished", day=day["day"], status=day["status"],
                                      rows=day.get("stats", {}).get("clean_rows")), ensure_ascii=False), flush=True)
                if args.output:
                    # Interruption leaves an explicitly incomplete checkpoint,
                    # not a misleading completed report or an invisible partial run.
                    progress = args.output.with_name(args.output.name + ".progress.json")
                    progress.parent.mkdir(parents=True, exist_ok=True)
                    temporary = progress.with_name(progress.name + ".tmp")
                    temporary.write_text(json.dumps(dict(incomplete=True, finished_days=results),
                                                     ensure_ascii=False, indent=2), encoding="utf-8")
                    os.replace(temporary, progress)
        finally:
            connection.close()
    result = dict(checked_at=datetime.now(timezone.utc).isoformat(), mode="execute" if args.execute else "dry-run",
                  bucket=bucket, raw_prefix=prefix, raw_objects=len(manifest),
                  raw_gzip_bytes=sum(item["bytes"] for item in manifest), days=results)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(result, output, ensure_ascii=False, indent=2)
        if args.execute:
            args.output.with_name(args.output.name + ".progress.json").unlink(missing_ok=True)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
