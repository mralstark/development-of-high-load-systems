"""The LR2 hourly/type query, now on clean S3 Parquet, with pruning evidence."""
import argparse
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import re
import statistics
import time

from lab3_common import connect_duckdb


BASE = "SELECT date_trunc('hour',event_time) AS event_hour,type,count(*) AS events " \
       "FROM read_parquet('s3://lake/clean/events/event_date=*/*.parquet',hive_partitioning=true,union_by_name=true) "


def file_count(plan):
    for pattern in (r"Scanning Files:\s*(\d+)\s*/\s*\d+", r"Total Files Read:\s*(\d+)"):
        match = re.search(pattern, plan)
        if match:
            return int(match.group(1))
    return None  # The saved plan remains the primary evidence, never guess.


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.output and args.output.exists():
        parser.error("output already exists; choose a new evidence file")
    day = str(date.fromisoformat(args.day))
    following = str(date.fromisoformat(day) + timedelta(days=1))
    time_filter = "event_time>=TIMESTAMPTZ '" + day + "T00:00:00Z' AND event_time<TIMESTAMPTZ '" + following + "T00:00:00Z'"
    # Both queries answer the same day. Only the explicit Hive partition
    # predicate differs; result equality can therefore be checked as well.
    queries = dict(without_partition_filter=BASE + "WHERE " + time_filter + " GROUP BY event_hour,type ORDER BY event_hour,type",
                   with_partition_filter=BASE + "WHERE event_date=DATE '" + day + "' AND " + time_filter + " GROUP BY event_hour,type ORDER BY event_hour,type")
    connection = connect_duckdb()
    result = dict(checked_at=datetime.now(timezone.utc).isoformat(), day=day, queries={})
    try:
        comparison_rows = []
        for label, query in queries.items():
            times = []
            for _ in range(3):
                start = time.perf_counter()
                rows = connection.execute(query).fetchall()
                times.append(time.perf_counter()-start)
            plan = "\n".join(str(row[-1]) for row in connection.execute("EXPLAIN ANALYZE " + query).fetchall())
            result["queries"][label] = dict(sql=query, median_seconds=statistics.median(times),
                                            runs_seconds=times, groups=len(rows), events=sum(r[2] for r in rows),
                                            files_read=file_count(plan), explain_analyze=plan)
            comparison_rows.append(rows)
        result["same_results"] = comparison_rows[0] == comparison_rows[1]
    finally:
        connection.close()
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(result, output, ensure_ascii=False, indent=2)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
