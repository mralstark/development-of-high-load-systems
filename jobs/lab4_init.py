"""Create a private DuckDB connection file from .env; no services or source calls."""
import argparse
import os
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
REQUIRED = {'S3_ENDPOINT', 'S3_REGION', 'S3_ACCESS_KEY', 'S3_SECRET_KEY',
            'CATALOG_URI', 'CATALOG_WAREHOUSE'}


def read_settings(path):
    settings = {}
    for line in Path(path).read_text(encoding='utf-8-sig').splitlines():
        key, separator, value = line.partition('=')
        key, value = key.strip(), value.strip()
        if separator and key in REQUIRED:
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            settings[key] = value
    if any(not settings.get(key) for key in REQUIRED):
        raise ValueError('missing or empty required S3/CATALOG settings in .env')
    return settings


def render_init(settings):
    endpoint = urlsplit(settings['S3_ENDPOINT'])
    catalog = urlsplit(settings['CATALOG_URI'])
    for name, value in [('S3_ENDPOINT', endpoint), ('CATALOG_URI', catalog)]:
        if value.scheme not in {'http', 'https'} or not value.netloc or value.username is not None \
                or value.password is not None or value.query or value.fragment:
            raise ValueError(name + ' must be an HTTP(S) URL without embedded credentials')
    if endpoint.path not in {'', '/'}:
        raise ValueError('S3_ENDPOINT must not contain a path')
    quote = lambda value: "'" + value.replace("'", "''") + "'"
    return ("-- Private: contains credentials. Do not publish this file.\n"
            "LOAD httpfs; LOAD iceberg;\nSET TimeZone='UTC';\n"
            "CREATE SECRET s3sec (TYPE s3, KEY_ID " + quote(settings['S3_ACCESS_KEY']) +
            ", SECRET " + quote(settings['S3_SECRET_KEY']) +
            ", REGION " + quote(settings['S3_REGION']) +
            ", ENDPOINT " + quote(endpoint.netloc) +
            ", URL_STYLE 'path', USE_SSL " + ('true' if endpoint.scheme == 'https' else 'false') + ");\n"
            "CREATE SECRET ic (TYPE iceberg, TOKEN '', ENDPOINT " + quote(settings['CATALOG_URI']) + ");\n"
            "ATTACH " + quote(settings['CATALOG_WAREHOUSE']) +
            " AS lake (TYPE iceberg, SECRET ic, ACCESS_DELEGATION_MODE 'none');\n")


def write_init(settings, destination, *, force=False):
    text = render_init(settings)
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.is_symlink():
        raise ValueError('refuse a symbolic link as the private connection file')
    flags = os.O_WRONLY | os.O_CREAT | (os.O_TRUNC if force else os.O_EXCL)
    descriptor = os.open(destination, flags, 0o600)
    with os.fdopen(descriptor, 'w', encoding='utf-8', newline='\n') as output:
        os.chmod(destination, 0o600)
        output.write(text)
    return destination


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--env-file', type=Path, default=ROOT / '.env')
    parser.add_argument('--output', type=Path, default=ROOT / 'data/duckdb/init.sql')
    parser.add_argument('--force', action='store_true', help='explicitly replace the existing private file')
    args = parser.parse_args(argv)
    try:
        write_init(read_settings(args.env_file), args.output, force=args.force)
    except FileExistsError:
        parser.error('init.sql already exists; preserve it or explicitly use --force')
    except (OSError, ValueError, KeyError) as error:
        # Do not echo SQL, input lines, or configuration values in diagnostics.
        parser.error('could not create private init.sql: ' + type(error).__name__)
    print('Private DuckDB init.sql created. No service or source connection was started.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
