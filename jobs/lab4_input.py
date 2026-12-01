"""Restore the eight saved clean Parquet objects for LR4; never collect events.

The private release asset is temporary transport. Its manifest pins SHA-256,
dates, and the query day. Tar members are checked before any file is written.
"""
import argparse
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import tarfile
from urllib.parse import urlsplit
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener


def manifest_values(path):
    value = json.loads(Path(path).read_text(encoding="utf-8"))
    if type(value.get("asset_id")) is not int or value["asset_id"] <= 0:
        raise ValueError("asset_id must be a positive release asset ID")
    if not re.fullmatch(r"[0-9a-f]{64}", value.get("sha256", "")):
        raise ValueError("sha256 must be 64 lowercase hexadecimal characters")
    days = value.get("days")
    if not isinstance(days, list) or len(days) != 8:
        raise ValueError("the saved clean input must contain exactly eight days")
    parsed = [date.fromisoformat(day) for day in days]
    if days != [day.isoformat() for day in parsed] or any(
            later-earlier != timedelta(days=1) for earlier, later in zip(parsed, parsed[1:])):
        raise ValueError("days must be eight consecutive ISO dates in ascending order")
    if value.get("last_day") != days[-1] or value.get("query_day") not in days:
        raise ValueError("last_day must be the final date; query_day must be one of the dates")
    return value


def digest_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(1024*1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class ReleaseRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, *args, **kwargs):
        redirected = super().redirect_request(request, *args, **kwargs)
        if redirected is not None and urlsplit(request.full_url).netloc != urlsplit(redirected.full_url).netloc:
            redirected.remove_header("Authorization")
        return redirected


def download_asset(manifest, target):
    repository = os.environ.get("GITHUB_REPOSITORY", "")
    token = os.environ.get("GITHUB_TOKEN", "")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository) or not token:
        raise ValueError("GitHub repository and read token are required for private release transport")
    request = Request(f"https://api.github.com/repos/{repository}/releases/assets/{manifest['asset_id']}",
                      headers={"Authorization": "Bearer "+token, "Accept": "application/octet-stream",
                               "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "variant025-lab4"})
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    # Exclusive creation protects a previous download if this command is repeated.
    with target.open("xb") as output:
        try:
            with build_opener(ReleaseRedirect()).open(request, timeout=120) as source:
                shutil.copyfileobj(source, output, length=1024*1024)
        except Exception as error:
            output.close()
            target.unlink()
            # HTTPError/URLError strings can contain signed redirect URLs.
            # Keep only a numeric status or the exception type, never its text.
            detail = "HTTP "+str(error.code) if isinstance(error, HTTPError) else type(error).__name__
            raise RuntimeError("could not download the private saved-clean release asset ("+detail+")") from None


def archive_members(archive, manifest):
    expected = {f"clean/events/event_date={day}/events.parquet" for day in manifest["days"]}
    directories = {"clean", "clean/events"} | {str(Path(key).parent).replace("\\", "/") for key in expected}
    found = set()
    with tarfile.open(archive, "r:*") as source:
        for index, member in enumerate(source):
            if index >= 32:
                raise ValueError("saved-clean archive has unexpected extra members")
            name = member.name.rstrip("/")
            if member.isdir() and name in directories:
                continue
            if not member.isfile() or name not in expected or name in found or member.size < 8:
                raise ValueError("archive may contain only one regular events.parquet file for each expected clean day")
            found.add(name)
    if found != expected:
        raise ValueError("archive is missing one or more expected clean days")
    return sorted(found)


def restore(archive, manifest, directory):
    archive, directory = Path(archive), Path(directory)
    if digest_file(archive) != manifest["sha256"]:
        raise ValueError("saved-clean archive SHA-256 differs from its manifest")
    keys = archive_members(archive, manifest)
    directory.mkdir(parents=True, exist_ok=False)
    result = []
    with tarfile.open(archive, "r:*") as source:
        for key in keys:
            destination = directory / key
            destination.parent.mkdir(parents=True, exist_ok=True)
            with source.extractfile(key) as incoming, destination.open("xb") as output:
                shutil.copyfileobj(incoming, output, length=1024*1024)
            with destination.open("rb") as parquet:
                first = parquet.read(4)
                parquet.seek(-4, 2)
                last = parquet.read(4)
            if first != b"PAR1" or last != b"PAR1":
                raise ValueError("expected a saved Parquet file, got another file format")
            result.append(dict(key=key, bytes=destination.stat().st_size, sha256=digest_file(destination)))
    return result


def upload(directory, objects, endpoint):
    from lab3_common import load_s3_environment
    load_s3_environment()
    # Host runner reaches the exact same compose S3 through its published port.
    # Credential values are used by the SDK and never placed in logs or evidence.
    from lake import s3_client
    settings = dict(os.environ, S3_ENDPOINT=endpoint)
    client = s3_client(settings)
    for item in objects:
        with (Path(directory) / item["key"]).open("rb") as source:
            client.put_object(Bucket="lake", Key=item["key"], Body=source,
                              ContentLength=item["bytes"], ContentType="application/vnd.apache.parquet",
                              Metadata={"sha256": item["sha256"]})
        head = client.head_object(Bucket="lake", Key=item["key"])
        if head["ContentLength"] != item["bytes"] or head.get("Metadata", {}).get("sha256") != item["sha256"]:
            raise ValueError("saved clean object did not pass upload size/SHA verification")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=Path("reports/lab4-input.json"))
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--download", action="store_true")
    parser.add_argument("--restore-dir", type=Path)
    parser.add_argument("--upload", action="store_true")
    parser.add_argument("--endpoint", default="http://127.0.0.1:9000")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    manifest = manifest_values(args.manifest)
    if args.output and args.output.exists():
        parser.error("output already exists; choose a fresh evidence path")
    if args.upload and args.restore_dir is None:
        parser.error("--upload requires --restore-dir")
    if args.download:
        download_asset(manifest, args.archive)
    if args.restore_dir is not None:
        objects = restore(args.archive, manifest, args.restore_dir)
        if args.upload:
            upload(args.restore_dir, objects, args.endpoint)
        result = dict(mode="actual-existing-data", archive_sha256=manifest["sha256"],
                      days=manifest["days"], query_day=manifest["query_day"], last_day=manifest["last_day"],
                      objects=objects, uploaded=args.upload)
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            with args.output.open("x", encoding="utf-8") as output:
                json.dump(result, output, indent=2)
        print(json.dumps(dict(mode=result["mode"], days=len(objects), uploaded=args.upload)))


if __name__ == "__main__":
    main()
