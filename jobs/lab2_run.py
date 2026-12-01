"""Offline LR2: explicit types, mixed-schema Parquet, repeatability and measured queries."""
import argparse
from datetime import date
import hashlib
import json
from pathlib import Path
import re
import statistics
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
SQL_PATH = ROOT / "jobs/to_parquet.sql"


def sha256(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1048576), b""):
            h.update(block)
    return h.hexdigest()


def sql_string(text):
    return "'" + str(text).replace("'", "''") + "'"


def files_in(raw):
    paths = sorted(p for layer in ("history", "stream") for p in (Path(raw) / layer).rglob("*.jsonl.gz"))
    if not paths:
        raise ValueError("no closed raw history/stream files")
    return paths


def connect(temp):
    import duckdb
    temp = Path(temp).resolve()
    temp.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(config={"memory_limit": "512MB", "threads": "2"})
    con.execute("SET TimeZone='UTC'")
    con.execute("SET max_temp_directory_size='4GB'")
    con.execute("SET temp_directory=" + sql_string(temp.as_posix()))
    con.execute("SET VARIABLE lab2_temp_root=?", [temp.as_posix()])
    return con


def split_sql():
    sql = SQL_PATH.read_text(encoding="utf-8")
    prefix, rest = sql.split("-- LR2_V1_BEGIN:", 1)
    v1, rest = rest.split("-- LR2_V1_END", 1)
    _, rest = rest.split("-- LR2_V2_BEGIN:", 1)
    v2, _ = rest.split("-- LR2_V2_END", 1)
    # Include the comments following BEGIN as part of the SQL block.
    return prefix, "--" + v1, "--" + v2


def parquet_files(root):
    return sorted(Path(root).rglob("*.parquet"))


def manifest(paths, root):
    return {p.relative_to(root).as_posix(): dict(bytes=p.stat().st_size, sha256=sha256(p)) for p in paths}


def query_sql(day, parquet_root=None):
    day = date.fromisoformat(str(day)).isoformat()
    if parquet_root is None:
        # Same duplicate selection as the conversion, but execute against raw again.
        source = "(SELECT event_key,event_time,type,received_at,filename FROM lab2_raw " \
                 "QUALIFY row_number() OVER(PARTITION BY event_key ORDER BY received_at,filename)=1)"
        predicate = ""
    else:
        source = "read_parquet(" + sql_string(Path(parquet_root).as_posix() + "/**/*.parquet") + \
                 ",union_by_name=true,hive_partitioning=true)"
        predicate = "event_date=DATE " + sql_string(day) + " AND "
    return ("SELECT date_trunc('hour',event_time) AS hour,type,count(*) AS events FROM " + source +
            " WHERE " + predicate + "event_time>=TIMESTAMPTZ " + sql_string(day + " 00:00:00+00") +
            " AND event_time<TIMESTAMPTZ " + sql_string(day + " 00:00:00+00") + " + INTERVAL 1 DAY "
            "GROUP BY 1,2 ORDER BY 1,2")


def measure_query(con, sql):
    seconds, expected = [], None
    for _ in range(3):
        start = time.perf_counter()
        rows = con.execute(sql).fetchall()
        seconds.append(time.perf_counter() - start)
        if expected is not None and rows != expected:
            raise ValueError("query result changed across three repetitions")
        expected = rows
    return dict(seconds=seconds, median_seconds=statistics.median(seconds),
                result_rows=len(expected), events=sum(r[2] for r in expected),
                result=[dict(hour=str(r[0]), type=r[1], events=r[2]) for r in expected])


def metadata(con, paths):
    selected = [str(p) for p in paths]
    rows = con.execute("SELECT file_name,row_group_id,max(row_group_num_rows) AS rows,"
                       "sum(total_compressed_size) AS compressed_bytes FROM parquet_metadata(?) "
                       "GROUP BY file_name,row_group_id ORDER BY file_name,row_group_id", [selected]).fetchall()
    return [dict(file=str(p), row_group=n, rows=count, compressed_bytes=size) for p,n,count,size in rows]


def conversion(con, raw, output):
    raw, output = Path(raw).resolve(), Path(output).resolve()
    if output.name != "events" or output.parent.name != "parquet":
        raise ValueError("use a dedicated .../parquet/events output directory")
    if output.is_relative_to(raw) or raw.is_relative_to(output):
        raise ValueError("Parquet and raw must be separate, non-nested datasets")
    paths = files_in(raw)
    output.parent.mkdir(parents=True, exist_ok=True)
    con.execute("SET VARIABLE raw_files=?", [[p.as_posix() for p in paths]])
    con.execute("SET VARIABLE parquet_root=?", [output.as_posix()])
    prefix, v1, v2 = split_sql()
    start = time.perf_counter()
    con.execute(prefix)
    input_rows, unique_keys = con.execute("SELECT count(*),count(DISTINCT event_key) FROM lab2_raw").fetchone()
    selected, new_day, days = con.execute("SELECT count(*),max(event_date),count(DISTINCT event_date) FROM lab2_events").fetchone()
    if not selected or days < 2:
        raise ValueError("need at least two existing event dates to demonstrate old and new partitions")
    con.execute(v1)
    older = manifest(parquet_files(output), output)
    if not older:
        raise ValueError("V1 has no earlier-day files")
    con.execute(v2)
    if manifest([output/p for p in older], output) != older:
        raise ValueError("V2 changed an older partition")
    glob = output.as_posix() + "/**/*.parquet"
    rows, unique, old_bot = con.execute("SELECT count(*),count(DISTINCT event_key),"
            "count(bot) FILTER(WHERE event_date<?) FROM read_parquet(?,union_by_name=true,hive_partitioning=true)",
            [new_day, glob]).fetchone()
    if rows != selected or unique != rows or old_bot:
        raise ValueError("mixed-schema row/key/default reconciliation failed")
    for path in (output/p for p in older):
        cols = {r[0] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?,hive_partitioning=false)", [str(path)]).fetchall()}
        if "bot" in cols:
            raise ValueError("an old physical V1 file unexpectedly has bot")
    new_paths = parquet_files(output / ("event_date=" + str(new_day)))
    for path in new_paths:
        cols = {r[0] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?,hive_partitioning=false)", [str(path)]).fetchall()}
        if "bot" not in cols:
            raise ValueError("new V2 file lacks bot")
    # Re-run the exact writer on the already-existing dataset: no append copies.
    con.execute(v1)
    con.execute(v2)
    repeat = con.execute("SELECT count(*),count(DISTINCT event_key) FROM read_parquet(?,union_by_name=true,hive_partitioning=true)", [glob]).fetchone()
    if repeat != (rows, unique):
        raise ValueError("repeated conversion created duplicates")
    return dict(raw_files=len(paths), raw_rows=input_rows, unique_source_keys=unique_keys,
                duplicate_source_rows=input_rows-unique_keys, parquet_rows=rows, unique_parquet_keys=unique,
                parquet_files=len(parquet_files(output)), new_v2_day=str(new_day),
                older_files=len(older), older_partitions_unchanged_after_v2=True,
                old_physical_files_have_no_bot=True, old_bot_values_null=True,
                repeat_rows=repeat[0], repeat_unique_keys=repeat[1], repeat_did_not_append=True,
                elapsed_seconds=time.perf_counter()-start)


def inference_paths(paths):
    """Bound the number of JSON readers, with both raw layers represented."""
    paths = sorted(Path(p) for p in paths)
    selected = []
    for layer in ("history", "stream"):
        candidates = [p for p in paths if layer in p.parts]
        if len(candidates) <= 4:
            selected.extend(candidates)
        else:
            selected.extend(candidates[i * (len(candidates)-1) // 3] for i in range(4))
    return selected or paths[:8]


def auto_inference(con, paths):
    paths = list(paths)
    selected = inference_paths(paths)
    if not selected:
        raise ValueError("no files for automatic schema sample")
    # union_by_name=true binds a JSON reader for every input file. Even a small
    # row sample then exceeded 512MB on 366 files. The explicit <=8-file list
    # bounds those buffers; only this diagnostic uses automatic types.
    inferred = con.execute("DESCRIBE SELECT * FROM read_json_auto(?,format='newline_delimited',compression='gzip',"
                           "union_by_name=false,hive_partitioning=false,sample_size=20480,maximum_sample_files=8)",
                           [[str(p) for p in selected]]).fetchall()
    return dict(auto_inference_sample_size=20480, auto_inference_maximum_sample_files=8,
                auto_inference_union_by_name=False, auto_inference_total_source_files=len(paths),
                auto_inference_selected_files=[str(p) for p in selected],
                inference_note="Bounded automatic schema sample from at most eight explicitly selected history/stream files, without per-file schema union. This diagnostic can miss fields/types in other files; explicit-schema conversion and hourly counts still read every source row.",
                inferred_fields=[dict(field=r[0], duckdb_type=r[1], nullable=r[2]) for r in inferred])


def inspection(con, paths, inference=None):
    inferred = auto_inference(con, paths) if inference is None else inference
    hourly = con.execute("SELECT date_trunc('hour',event_time),count(*) FROM lab2_raw GROUP BY 1 ORDER BY 1").fetchall()
    return dict(inferred,
                typed_event_time="TIMESTAMP WITH TIME ZONE, UTC; values retain millisecond precision",
                hourly_counts=[dict(hour=str(h), events=n) for h,n in hourly])


def reuse_conversion(con, raw, output):
    """Read-only resume: recheck counts/schema, never invent lost prior-run hashes."""
    paths = files_in(raw)
    con.execute("SET VARIABLE raw_files=?", [[p.as_posix() for p in paths]])
    con.execute("SET VARIABLE parquet_root=?", [Path(output).resolve().as_posix()])
    prefix, _, _ = split_sql()
    con.execute(prefix.split("CREATE OR REPLACE TEMP TABLE lab2_events AS", 1)[0])
    glob = Path(output).resolve().as_posix()+"/**/*.parquet"
    con.execute("CREATE OR REPLACE TEMP VIEW lab2_events AS SELECT * FROM read_parquet("+
                sql_string(glob)+",union_by_name=true,hive_partitioning=true)")
    source_rows, source_unique = con.execute("SELECT count(*),count(DISTINCT event_key) FROM lab2_raw").fetchone()
    rows, unique, new_day = con.execute("SELECT count(*),count(DISTINCT event_key),max(event_date) FROM lab2_events").fetchone()
    if rows != source_unique or rows != unique:
        raise ValueError("existing Parquet does not reconcile with current immutable raw")
    old_bot = con.execute("SELECT count(bot) FROM lab2_events WHERE event_date<?", [new_day]).fetchone()[0]
    old_files, new_files = [], []
    for path in parquet_files(output):
        columns = {r[0] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?,hive_partitioning=false)", [str(path)]).fetchall()}
        if "event_date="+str(new_day) in path.parts:
            if "bot" not in columns:raise ValueError("existing V2 file lacks bot")
            new_files.append(path)
        else:
            if "bot" in columns:raise ValueError("existing V1 file unexpectedly has bot")
            old_files.append(path)
    if old_bot or not old_files or not new_files:
        raise ValueError("existing mixed schema/default check failed")
    return dict(mode="resume_existing_read_only",raw_files=len(paths),raw_rows=source_rows,
                unique_source_keys=source_unique,parquet_rows=rows,unique_parquet_keys=unique,
                parquet_files=len(old_files)+len(new_files),new_v2_day=str(new_day),
                old_physical_files_have_no_bot=True,old_bot_values_null=True,
                older_partitions_unchanged_after_v2=None,repeat_did_not_append=None,
                note="Read-only checks do not reconstruct a lost earlier hash/idempotency proof. Run full conversion to record those stages.")


def benchmarks(con, raw, output, day):
    raw_result = measure_query(con, query_sql(day))
    parquet_result = measure_query(con, query_sql(day, output))
    if raw_result["result"] != parquet_result["result"]:
        raise ValueError("raw and Parquet grouped results differ")
    # Attribute raw storage to the exact event-day lines; gzip physical per-hour
    # files may include multiple event days, so report both selected and full sets.
    parquet_selected = parquet_files(Path(output)/("event_date="+day))
    selected_keys = con.execute("SELECT count(*) FROM lab2_events WHERE event_date=CAST(? AS DATE)", [day]).fetchone()[0]
    return dict(day_utc=day, query="count events by UTC event hour and type for the same day",
                source_mode="same process, three complete executions per representation; warm OS cache is not cleared",
                timer_method="Python perf_counter wall time; CLI .timer on transcript is generated separately",
                raw=raw_result, parquet=parquet_result, results_equal=True, selected_unique_events=selected_keys,
                selected_parquet_bytes=sum(p.stat().st_size for p in parquet_selected),
                all_raw_gzip_bytes=sum(p.stat().st_size for p in files_in(raw)),
                all_parquet_bytes=sum(p.stat().st_size for p in parquet_files(output)),
                size_note="all_* totals use the same complete source coverage. Selected Parquet is a day; raw gzip cannot be attributed by event day without a separate materialized day selection.")


def codec_matrix(con, output, day):
    base = Path(output).parent.parent / "lab2_matrix"
    base.mkdir(parents=True, exist_ok=True)
    results = []
    for codec in ("uncompressed", "snappy", "gzip", "zstd"):
        for group in (2048, 8192, 32768):
            path = base / (codec + "-" + str(group) + ".parquet")
            con.execute("COPY (SELECT * FROM lab2_events WHERE event_date=CAST(? AS DATE)) TO " +
                        sql_string(path.as_posix()) + " (FORMAT PARQUET,COMPRESSION " + codec +
                        ",ROW_GROUP_SIZE " + str(group) + ")", [day])
            sql = ("SELECT date_trunc('hour',event_time) AS hour,type,count(*) AS events FROM read_parquet("+
                   sql_string(path.as_posix())+") GROUP BY 1,2 ORDER BY 1,2")
            result = measure_query(con, sql)
            results.append(dict(codec=codec, row_group_size=group, bytes=path.stat().st_size,
                                median_seconds=result["median_seconds"], seconds=result["seconds"],
                                rows=result["events"], metadata=metadata(con, [path])))
    return dict(day_utc=day, combinations=len(results), rows=results,
                note="One complete existing event day, identical typed V2 records and query for every combination; actual metadata reports rows and compressed bytes per group.")


def write_cli_script(path, raw, output, day):
    paths = ",".join(sql_string(p.as_posix()) for p in files_in(raw))
    # Only the required query columns are read in this independent CLI session.
    setup = "SET threads=2; SET memory_limit='512MB'; SET max_temp_directory_size='4GB'; SET TimeZone='UTC';\n"
    setup += "SET temp_directory=" + sql_string((Path(output).resolve().parent.parent/"tmp").as_posix()) + ";\n"
    setup += "CREATE TEMP VIEW lab2_raw AS SELECT * FROM read_json([" + paths + "],format='newline_delimited',compression='gzip',hive_partitioning=false,filename=true,columns={event_key:'VARCHAR',event_time:'TIMESTAMPTZ',received_at:'TIMESTAMPTZ',type:'VARCHAR'});\n"
    text = setup + ".timer on\n.print RAW_THREE_RUNS\n" + (query_sql(day)+";\n")*3
    text += ".print PARQUET_THREE_RUNS\n" + (query_sql(day, output)+";\n")*3
    path.write_text(text, encoding="utf-8")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=ROOT/"data/raw")
    parser.add_argument("--parquet", type=Path, default=ROOT/"data/duckdb/parquet/events")
    parser.add_argument("--day", default="2026-10-18")
    parser.add_argument("--report", type=Path, default=ROOT/"data/lab2/pipeline.json")
    parser.add_argument("--matrix", action="store_true")
    parser.add_argument("--duckdb-cli", type=Path)
    parser.add_argument("--overwrite-report", action="store_true")
    parser.add_argument("--skip-conversion", action="store_true", help="read-only resume from existing Parquet; does not claim a new writer/idempotency proof")
    args = parser.parse_args(argv)
    date.fromisoformat(args.day)
    if (args.report.resolve().is_relative_to(args.raw.resolve()) or
            args.report.resolve().is_relative_to(args.parquet.resolve()) or
            args.report.resolve().is_relative_to((ROOT/"reports/lr1").resolve())):
        parser.error("report must be outside raw, Parquet output and frozen LR1 evidence")
    if args.report.exists() and not args.overwrite_report:
        parser.error("report exists; use a new name or --overwrite-report")
    if args.skip_conversion and args.matrix:
        parser.error("matrix compares typed raw V2 records; omit --skip-conversion for that experiment")
    args.report.parent.mkdir(parents=True, exist_ok=True)
    con = connect(args.parquet.parent.parent/"tmp")
    report, stage = {}, "initialization"

    def checkpoint():
        partial = args.report.with_suffix(".partial.json")
        temporary = partial.with_suffix(partial.suffix+".tmp")
        temporary.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
        temporary.replace(partial)

    try:
        import duckdb
        report = dict(duckdb_version=duckdb.__version__, source_contacts=0,
                      raw=str(args.raw.resolve()), parquet=str(args.parquet.resolve()),status="in_progress")
        stage = "schema_inference"
        inference_connection = connect(args.parquet.parent.parent/"tmp")
        try:
            report["schema_inference"] = auto_inference(inference_connection,files_in(args.raw))
        finally:
            # Release sampled JSON decoder memory before the full conversion.
            inference_connection.close()
        report["completed_stage"] = stage
        checkpoint()
        stage = "conversion"
        report["conversion"] = (reuse_conversion if args.skip_conversion else conversion)(con,args.raw,args.parquet)
        report["completed_stage"] = stage
        checkpoint()
        stage = "inspection"
        report["inspection"] = inspection(con,files_in(args.raw),report["schema_inference"])
        report["completed_stage"] = stage
        checkpoint()
        stage = "benchmarks"
        report["benchmarks"] = benchmarks(con,args.raw,args.parquet,args.day)
        report["completed_stage"] = stage
        checkpoint()
        stage = "parquet_metadata"
        report["parquet_metadata"] = metadata(con,parquet_files(args.parquet))
        report["completed_stage"] = stage
        checkpoint()
        if args.matrix:
            stage = "codec_matrix"
            report["codec_matrix"] = codec_matrix(con,args.parquet,args.day)
            report["completed_stage"] = stage
            checkpoint()
        cli_script = args.report.with_suffix(".benchmark.sql")
        write_cli_script(cli_script,args.raw,args.parquet,args.day)
        report["cli_benchmark_script"] = str(cli_script)
        if args.duckdb_cli:
            stage = "cli_timer_on"
            completed = subprocess.run([str(args.duckdb_cli), "-batch"],input=cli_script.read_text(encoding="utf-8"),
                                       capture_output=True,text=True,encoding="utf-8",check=True)
            transcript = args.report.with_suffix(".timer-on.txt")
            transcript.write_text(completed.stdout+completed.stderr,encoding="utf-8")
            report["cli_timer_on_transcript"] = str(transcript)
            elapsed = [float(t) for t in re.findall(r"Run Time \(s\): real\s+([0-9.]+)", completed.stdout+completed.stderr)]
            if len(elapsed) != 6:
                raise ValueError("CLI transcript must contain exactly six .timer on measurements")
            report["cli_timer_on"] = dict(raw_seconds=elapsed[:3],parquet_seconds=elapsed[3:],
                raw_median_seconds=statistics.median(elapsed[:3]),
                parquet_median_seconds=statistics.median(elapsed[3:]))
        report["completed_stage"] = stage
        report["status"] = "complete"
        checkpoint()
    except BaseException as exc:
        report["status"] = "failed"
        report["failure"] = dict(stage=stage,error=type(exc).__name__,detail=str(exc)[:1000])
        checkpoint()
        raise
    finally:
        con.close()
    args.report.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
    print(json.dumps({k:report[k] for k in ("source_contacts","conversion")},ensure_ascii=False))


if __name__ == "__main__":
    main()
