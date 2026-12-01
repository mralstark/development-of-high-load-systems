"""One existing raw hour -> Avro -> typed records; also show both compatibility directions."""
import argparse
from datetime import datetime
import gzip
from itertools import zip_longest
import io
import json
from pathlib import Path
import sys

from event_model import load_schema, normalize_typed


def hour_files(raw, hour):
    try:
        selected = datetime.strptime(hour, "%Y-%m-%dT%H")
    except ValueError as exc:
        raise ValueError("hour must be UTC YYYY-MM-DDTHH, using received_at partitions") from exc
    directory = Path(raw) / "stream" / ("dt=" + selected.strftime("%Y-%m-%d")) / ("hour=" + selected.strftime("%H"))
    paths = sorted(directory.glob("*.jsonl.gz"))
    if not paths:
        raise ValueError("no closed raw stream files for the requested hour")
    return paths


def typed_rows(paths, version, stats=None):
    from fastavro.validation import validate
    schema = load_schema(version)
    for path in paths:
        with gzip.open(path, "rb") as stream:
            for number, line in enumerate(stream, 1):
                if stats is not None:
                    stats["input_rows"] += 1
                    stats["json_input_bytes"] += len(line)
                try:
                    raw = json.loads(line)
                    item = normalize_typed(raw, version)
                    validate(item, schema, raise_errors=True, strict=True)
                except (ValueError, TypeError, KeyError) as exc:
                    if stats is not None:
                        stats["invalid_rows"] += 1
                        print(json.dumps(dict(msg="invalid_event", file=str(path), line=number,
                                              reason=str(exc)), ensure_ascii=False), file=sys.stderr)
                    continue
                if stats is not None:
                    stats["accepted_rows"] += 1
                    stats["json_accepted_bytes"] += len(line)
                    if stats.get("sample") is None:
                        stats["sample"] = raw
                yield item


def compatibility(raw):
    from fastavro import reader, writer
    old, new = load_schema("v1"), load_schema("v2")
    one, two = normalize_typed(raw, "v1"), normalize_typed(raw, "v2")
    old_data = io.BytesIO()
    writer(old_data, old, [one], codec="null")
    old_data.seek(0)
    old_with_new = next(reader(old_data, reader_schema=new))
    assert old_with_new["bot"] is None
    assert {k: v for k, v in old_with_new.items() if k != "bot"} == one
    new_data = io.BytesIO()
    writer(new_data, new, [two], codec="null")
    new_data.seek(0)
    new_with_old = next(reader(new_data, reader_schema=old))
    assert new_with_old == one and "bot" not in new_with_old
    return dict(old_writer_new_reader="passed: backward compatible, bot uses default null",
                new_writer_old_reader="passed: forward compatible, reader skips bot",
                compatibility="full for this V1 -> V2 change", added_field="bot",
                default=None, sample_bot_value=two["bot"])


def check_hour(raw, hour, output, version="v2", overwrite=False):
    from fastavro import reader, writer
    raw, output = Path(raw).resolve(), Path(output).resolve()
    frozen = Path(__file__).resolve().parents[1] / "reports/lr1"
    if output.is_relative_to(raw) or output.is_relative_to(frozen.resolve()):
        raise ValueError("Avro output must be separate from immutable raw and frozen LR1 evidence")
    if output.exists() and not overwrite:
        raise FileExistsError("Avro output exists; use a new name or --overwrite")
    paths = hour_files(raw, hour)
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_name(output.name + ".part")
    stats = dict(input_rows=0, accepted_rows=0, invalid_rows=0,
                 json_input_bytes=0, json_accepted_bytes=0, sample=None)
    with temporary.open("xb") as encoded:
        writer(encoded, load_schema(version), typed_rows(paths, version, stats), codec="null", validator=True)
    temporary.replace(output)
    count = 0
    sentinel = object()
    with output.open("rb") as encoded:
        for expected, restored in zip_longest(typed_rows(paths, version), reader(encoded), fillvalue=sentinel):
            if expected is sentinel or restored is sentinel or expected != restored:
                raise ValueError("typed projection changed during Avro roundtrip")
            count += 1
    if not count:
        raise ValueError("no valid events; an empty roundtrip does not pass")
    sample = stats.pop("sample")
    report = dict(hour_utc=hour, hour_definition="received_at stream partition",
                  schema_version=version, avro_container_codec="null", fields_projection="schemas/event_model.py",
                  source_files=[str(p) for p in paths], source_gzip_bytes=sum(p.stat().st_size for p in paths),
                  **stats, avro_bytes=output.stat().st_size, roundtrip_rows=count,
                  roundtrip_matches_typed_projection=True, all_events_passed=stats["invalid_rows"] == 0,
                  event_time_logical_type="timestamp-millis", compatibility=compatibility(sample),
                  projected_v1_fields=list(normalize_typed(sample, "v1")),
                  projected_v2_fields=list(normalize_typed(sample, "v2")),
                  note="Projection is compared, not every unmodelled raw field. Raw is unchanged. JSON sizes are uncompressed selected source lines; Avro bytes include the OCF schema/header.")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=Path("data/raw"))
    parser.add_argument("--hour", required=True, help="UTC received_at hour: YYYY-MM-DDTHH")
    parser.add_argument("--version", choices=("v1", "v2"), default="v2")
    parser.add_argument("--output", type=Path, default=Path("data/lab2/hour.avro"))
    parser.add_argument("--report", type=Path, default=Path("data/lab2/avro-check.json"))
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args(argv)
    if (args.report.resolve().is_relative_to(args.raw.resolve()) or
            args.report.resolve().is_relative_to((Path(__file__).resolve().parents[1]/"reports/lr1").resolve())):
        parser.error("report must be outside raw and frozen LR1 evidence")
    if args.report.exists() and not args.overwrite:
        parser.error("report exists; use a new name or --overwrite")
    result = check_hour(args.raw, args.hour, args.output, args.version, args.overwrite)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: result[k] for k in ("hour_utc", "schema_version", "accepted_rows", "invalid_rows",
                                           "json_input_bytes", "avro_bytes", "all_events_passed", "compatibility")}, ensure_ascii=False))
    return 0 if result["all_events_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
