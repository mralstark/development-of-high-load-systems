"""Upload saved closed raw files only. This program never opens the event source."""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "collector/src"))
from lake import LakeUploader
from lab3_common import load_s3_environment


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=ROOT / "data/raw")
    parser.add_argument("--prefix", help="overrides COLLECTOR_LAKE_PREFIX for this offline upload only")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.output and args.output.exists():
        parser.error("output already exists; choose a new evidence file")
    load_s3_environment()
    uploader = LakeUploader.from_env(args.raw)
    if args.prefix is not None:
        uploader = LakeUploader(args.raw, args.prefix, uploader.bucket)
    result = uploader.sync()
    result.update(mode="upload-only", raw=str(args.raw.resolve()), prefix=uploader.prefix, bucket=uploader.bucket)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as output:
            json.dump(result, output, ensure_ascii=False, indent=2)
    print(json.dumps(result, ensure_ascii=False))
    return 1 if result["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
