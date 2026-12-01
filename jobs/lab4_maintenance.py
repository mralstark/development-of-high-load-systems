"""Run inside the official Spark container: measured LR4 operations, no source API.

spark-submit /opt/jobs/lab4_maintenance.py --last-day 2026-10-19 --stage all
The Spark configuration is conf/spark/spark-defaults.conf, substituted by the
official entrypoint. Evidence goes to the private mounted data/spark directory.
"""
import argparse
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import re

TABLE = "lake.clean.events"


def sql_sections(text):
    parts = re.split(r"^-- @section ([a-z_]+)\s*$", text, flags=re.M)
    return {parts[i]: parts[i+1].strip() for i in range(1, len(parts), 2)}


def partition_day(partition):
    values = list(partition.values())
    if len(values) != 1:
        raise ValueError("expected exactly one hidden day transform")
    value = values[0]
    if isinstance(value, int):
        return (date(1970, 1, 1)+timedelta(days=value)).isoformat()
    return date.fromisoformat(str(value)[:10]).isoformat()


def partition_files(files):
    result = {}
    for row in files:
        result.setdefault(partition_day(row["partition"]), set()).add(row["file_path"])
    return result


class Exercise:
    def __init__(self, spark, evidence, day):
        self.spark, self.evidence = spark, Path(evidence)
        self.evidence.mkdir(parents=True, exist_ok=False)
        self.day = date.fromisoformat(day)
        self.params = dict(last_from=str(self.day)+" 00:00:00",
                           last_to=str(self.day+timedelta(days=1))+" 00:00:00")
        self.sections = sql_sections(Path(__file__).with_name("maintenance.sql").read_text(encoding="utf-8"))

    def save(self, name, value):
        (self.evidence / (name+".json")).write_text(json.dumps(value, indent=2, default=str), encoding="utf-8")

    def sql(self, name, **values):
        params = dict(self.params, **values)
        statement = re.sub(r"\$\{([a-z_]+)\}", lambda m: str(params[m[1]]), self.sections[name])
        # Spark's Iceberg CALL parser accepts one statement without the script
        # delimiter. Keep semicolons in maintenance.sql for interactive use.
        statement = statement.strip()
        if statement.endswith(";"):
            statement = statement[:-1].rstrip()
        rows = [r.asDict(recursive=True) for r in self.spark.sql(statement).collect()]
        self.save(name+"-latest", dict(sql=statement, rows=rows))
        return rows

    def iceberg_table(self):
        table = self.spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            self.spark._jsparkSession, TABLE)
        table.refresh()
        return table

    def current_snapshot(self):
        snapshot = self.iceberg_table().currentSnapshot()
        if snapshot is None:
            raise ValueError("table has no snapshot; load clean data first")
        return int(snapshot.snapshotId())

    def objects(self):
        # S3FileIO supports prefix listing. No boto3 install or guessed UUID path.
        table = self.iceberg_table()
        prefix = table.location().rstrip("/")+"/"
        iterator = table.io().listPrefix(prefix).iterator()
        objects = []
        while iterator.hasNext():
            item = iterator.next()
            objects.append(dict(location=str(item.location()), bytes=int(item.size())))
        return dict(prefix=prefix, count=len(objects), bytes=sum(o["bytes"] for o in objects), objects=objects)

    def inspect(self):
        value = dict(snapshots=self.sql("snapshots"), files=self.sql("files"),
                     partitions=self.sql("partitions"), current_snapshot=self.current_snapshot(),
                     count=self.sql("count")[0]["n"])
        self.save("inspection", value)
        return value

    def error_and_rollback(self):
        before = self.current_snapshot()
        count = self.sql("count")[0]["n"]
        period_count = self.sql("period_count")[0]["n"]
        if not period_count:
            raise ValueError("last day is empty; cannot demonstrate a real duplicate append")
        try:
            self.sql("bad_append")
            bad_snapshot = self.current_snapshot()
            after = self.sql("count")[0]["n"]
            historical = self.sql("previous_snapshot", before_snapshot=before)[0]["n"]
            if bad_snapshot == before or after != count+period_count or historical != count:
                raise ValueError("incorrect append/time-travel counts")
        finally:
            self.sql("rollback", before_snapshot=before)
        restored = self.sql("count")[0]["n"]
        if restored != count or self.current_snapshot() != before:
            raise ValueError("rollback did not restore the measured original snapshot")
        result = dict(before_snapshot=before, erroneous_snapshot=bad_snapshot,
                      before_rows=count, duplicate_day_rows=period_count,
                      after_error_rows=after, version_as_of_rows=historical,
                      restored_rows=restored, restored_snapshot=self.current_snapshot())
        self.save("error-rollback-result", result)
        return result

    def compact(self):
        before_files = self.sql("files")
        before = partition_files(before_files)
        last_day = self.day.isoformat()
        if len(before.get(last_day, ())) < 5 or any(len(v) != 1 for k,v in before.items() if k != last_day):
            raise ValueError("exercise requires >=5 files on the last day and exactly one on other days; inspect initial loading")
        count = self.sql("count")[0]["n"]
        before_stats = self.sql("partitions")
        procedure = self.sql("compact")  # Deliberately no options: default bin-pack.
        after_files = self.sql("files")
        after = partition_files(after_files)
        changed = sorted(k for k in set(before)|set(after) if before.get(k) != after.get(k))
        if changed != [last_day] or len(after[last_day]) >= len(before[last_day]):
            raise ValueError("default compaction did not rewrite only the fragmented last-day partition")
        if self.sql("count")[0]["n"] != count:
            raise ValueError("compaction changed row count")
        result = dict(before_partitions=before_stats, after_partitions=self.sql("partitions"),
                      before_files=before_files, after_files=after_files,
                      changed_partitions=changed, procedure=procedure, row_count=count)
        self.save("compaction-result", result)
        return result

    def expire(self):
        before = self.sql("snapshots")
        before_objects = self.objects()
        current = self.current_snapshot()
        # Retain the current snapshot explicitly, expire the measured past ones.
        cutoff = (datetime.now(timezone.utc)+timedelta(seconds=2)).strftime("%Y-%m-%d %H:%M:%S.%f")
        procedure = self.sql("expire", cutoff=cutoff)
        after = self.sql("snapshots")
        after_objects = self.objects()
        if len(after) != 1 or int(after[0]["snapshot_id"]) != current:
            raise ValueError("snapshot expiry did not retain exactly the current snapshot")
        result = dict(before_snapshots=before, after_snapshots=after,
                      before_objects=before_objects, after_objects=after_objects,
                      current_snapshot=current, cutoff_utc=cutoff, procedure=procedure)
        self.save("expiry-result", result)
        return result

    def evolve(self):
        if "bot" in self.spark.table(TABLE).columns:
            raise ValueError("bot already exists; preserve the earlier evidence rather than fake a new V1->V2 run")
        before = self.sql("files")
        table = self.iceberg_table()
        before_schema = int(table.schema().schemaId())
        self.sql("evolve")
        after = self.sql("files")
        old_rows = self.sql("old_rows_null")[0]
        before_set = sorted((r["file_path"], r["file_size_in_bytes"]) for r in before)
        after_set = sorted((r["file_path"], r["file_size_in_bytes"]) for r in after)
        if before_set != after_set or old_rows["non_null_bot"] != 0:
            raise ValueError("schema evolution rewrote data files or old rows unexpectedly have bot values")
        result = dict(added_column="bot BOOLEAN", before_schema_id=before_schema,
                      after_schema_id=int(self.iceberg_table().schema().schemaId()),
                      data_files_unchanged=True, before_files=before, after_files=after,
                      old_rows=old_rows)
        self.save("evolution-result", result)
        return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--last-day", required=True)
    parser.add_argument("--stage", choices=("inspect", "error-rollback", "compact", "expire", "evolve", "all"), default="all")
    parser.add_argument("--evidence-dir", type=Path)
    args = parser.parse_args(argv)
    date.fromisoformat(args.last_day)
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("lab4-variant025-maintenance").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    evidence = args.evidence_dir or Path("/home/spark/work/lab4") / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    try:
        exercise = Exercise(spark, evidence, args.last_day)
        stages = ["inspect", "error-rollback", "compact", "expire", "evolve"] if args.stage == "all" else [args.stage]
        actions = {"inspect": exercise.inspect, "error-rollback": exercise.error_and_rollback,
                   "compact": exercise.compact, "expire": exercise.expire, "evolve": exercise.evolve}
        for stage in stages:
            actions[stage]()
            print(json.dumps(dict(completed_stage=stage, evidence=str(evidence))), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
