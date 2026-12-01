"""Additional LR2 codec/row-group experiment on one saved, typed V2 event day."""
import argparse
from datetime import date
import json
from pathlib import Path
import time

from lab2_run import ROOT, connect, files_in, measure_query, metadata, split_sql, sql_string


def prepare_day(con, raw, day):
    paths = files_in(raw)
    con.execute("SET VARIABLE raw_files=?", [[p.resolve().as_posix() for p in paths]])
    con.execute("SET VARIABLE matrix_day=CAST(? AS DATE)", [day])
    prefix, _, _ = split_sql()
    marker = "CREATE OR REPLACE TEMP TABLE lab2_events AS"
    validation, materialization = prefix.split(marker, 1)
    # Keep one source of explicit field types and required-field validation.
    # Validation reads every row; only the materialized V2 table is day-bounded.
    con.execute(validation)
    needle = "FROM lab2_raw\nQUALIFY"
    if materialization.count(needle) != 1:
        raise ValueError("to_parquet.sql day-selection marker changed; review this experiment")
    materialization = materialization.replace(needle,
        "FROM lab2_raw\nWHERE CAST(event_time AS DATE)=getvariable('matrix_day')\nQUALIFY", 1)
    con.execute(marker + materialization)
    rows, unique, bots = con.execute("SELECT count(*),count(DISTINCT event_key),count(bot) FROM lab2_events").fetchone()
    if not rows or rows != unique:
        raise ValueError("selected V2 event day must be nonempty and deduplicated")
    return dict(raw_files=len(paths), all_raw_rows_validated=True,
                selected_rows=rows, selected_unique_keys=unique, selected_non_null_bot=bots,
                schema="V2 projection from jobs/to_parquet.sql; bot included",
                order="event_time,event_key")


def experiment(con, output, groups):
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    expected = None
    results = []
    for codec in ("uncompressed", "snappy", "gzip", "zstd"):
        for group in groups:
            path = output / (codec + "-" + str(group) + ".parquet")
            start = time.perf_counter()
            con.execute("COPY (SELECT * FROM lab2_events ORDER BY event_time,event_key) TO " +
                        sql_string(path.as_posix()) + " (FORMAT PARQUET,COMPRESSION " + codec +
                        ",ROW_GROUP_SIZE " + str(group) + ")")
            write_seconds = time.perf_counter()-start
            measured = measure_query(con,
                "SELECT date_trunc('hour',event_time) AS hour,type,count(*) AS events FROM read_parquet(" +
                sql_string(path.as_posix()) + ") GROUP BY 1,2 ORDER BY 1,2")
            if expected is not None and measured["result"] != expected:
                raise ValueError("codec/row-group variants returned different query results")
            expected = measured["result"]
            groups_actual = metadata(con, [path])
            if sum(item["rows"] for item in groups_actual) != measured["events"]:
                raise ValueError("Parquet row-group counts do not reconcile with the query")
            results.append(dict(codec=codec, row_group_size=group, bytes=path.stat().st_size,
                seconds=measured["seconds"], median_seconds=measured["median_seconds"],
                rows=measured["events"], result_groups=measured["result_rows"],
                write_seconds=write_seconds, actual_row_groups=len(groups_actual), metadata=groups_actual))
            print(json.dumps(dict(codec=codec,row_group_size=group,bytes=path.stat().st_size,
                                  median_seconds=measured["median_seconds"])), flush=True)
    return dict(combinations=len(results), rows=results, results_equal=True,
                query_result=expected, timer="Python perf_counter, median of three complete query executions",
                cache_policy="Same process, sequential runs; operating-system cache is not cleared",
                note="One complete existing event day, identical V2 records and event_time,event_key order in every file. Metadata reports actual groups, rows and compressed bytes; this is an additional experiment, not a rewrite of the earlier 12-combination report.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", default="2026-10-18")
    parser.add_argument("--raw", type=Path, default=ROOT/"data/raw")
    parser.add_argument("--groups", default="2048,8192,32768,122880")
    parser.add_argument("--report", type=Path, default=ROOT/"data/lab2/matrix-clean-choice.json")
    parser.add_argument("--output-dir", type=Path, default=ROOT/"data/duckdb/lab2_matrix_clean_choice")
    args = parser.parse_args(argv)
    day = date.fromisoformat(args.day).isoformat()
    groups = [int(value) for value in args.groups.split(",")]
    if not groups or len(groups) != len(set(groups)) or any(group < 2048 for group in groups):
        parser.error("groups must be distinct row-group sizes of at least 2048")
    raw, output, report_path = args.raw.resolve(), args.output_dir.resolve(), args.report.resolve()
    if output.is_relative_to(raw) or raw.is_relative_to(output) or report_path.is_relative_to(raw):
        parser.error("outputs must be separate from immutable raw")
    if report_path.is_relative_to(output) or report_path.is_relative_to((ROOT/"reports/lr1").resolve()):
        parser.error("report must be outside matrix files and frozen LR1 evidence")
    if report_path.exists() or output.exists():
        parser.error("choose a fresh report and output directory")
    report_path.parent.mkdir(parents=True, exist_ok=True)
    con = connect(ROOT/"data/duckdb/tmp")
    report = dict(day_utc=day, source_contacts=0, raw=str(raw), output=str(output), status="in_progress")
    partial = report_path.with_suffix(".partial.json")

    def save_partial():
        temporary = partial.with_suffix(partial.suffix+".tmp")
        temporary.write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf-8")
        temporary.replace(partial)

    try:
        import duckdb
        report["duckdb_version"] = duckdb.__version__
        report["input"] = prepare_day(con,raw,day)
        save_partial()
        report["matrix"] = experiment(con,output,groups)
        report["status"] = "complete"
        save_partial()
        with report_path.open("x",encoding="utf-8") as destination:
            json.dump(report,destination,ensure_ascii=False,indent=2)
    except BaseException as exc:
        report["status"] = "failed"
        report["failure"] = dict(error=type(exc).__name__,detail=str(exc)[:1000])
        save_partial()
        raise
    finally:
        con.close()
    print(json.dumps(dict(report=str(report_path),combinations=report["matrix"]["combinations"],
                          selected_rows=report["input"]["selected_rows"])), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
