"""Быстрый показ ЛР2/ЛР3 на сохранённых данных: чтение, без нового сбора."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
DAY = '2026-10-18'
S3_NAMES = {'S3_ENDPOINT', 'S3_REGION', 'S3_ACCESS_KEY', 'S3_SECRET_KEY', 'S3_BUCKET'}
AWS_NAMES = {'AWS_ENDPOINT_URL_S3', 'AWS_REGION', 'AWS_DEFAULT_REGION',
             'AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY'}


def saved(path):
    return json.loads((ROOT / path).read_text(encoding='utf-8'))


def require(condition):
    if not condition:
        raise ValueError('control values differ')


def type_name(value):
    if isinstance(value, list):
        return ' | '.join(type_name(item) for item in value)
    if isinstance(value, dict):
        return value.get('logicalType') or value.get('name') or value['type']
    return value


def schema_types(path):
    return [dict(field=item['name'], type=type_name(item['type']))
            for item in saved(path)['fields']]


def historical_benchmark():
    value = saved('reports/lab2/pipeline-final.json')['cli_timer_on']
    return dict(live=False, label='Сохранённый замер; сейчас не переизмерялся',
                source='reports/lab2/pipeline-final.json: cli_timer_on',
                day=DAY, raw_median_seconds=value['raw_median_seconds'],
                parquet_median_seconds=value['parquet_median_seconds'])


def connection():
    import duckdb
    # Leave headroom for Python, SDK and DuckDB's non-buffer allocations.
    result = duckdb.connect(config={'memory_limit': '256MB', 'threads': '1',
                                   'temp_directory': str(ROOT / 'data/duckdb/tmp')})
    result.execute("SET TimeZone='UTC'")
    return result


def lab2(result):
    result['stage'] = 'Готовые локальные Parquet'
    files = sorted((ROOT / 'data/duckdb/parquet/events').rglob('*.parquet'))
    require(len(files) == 10)
    source = "read_parquet(?,union_by_name=true,hive_partitioning=true)"
    paths = [path.as_posix() for path in files]
    con = connection()
    try:
        fields = con.execute('DESCRIBE SELECT * FROM ' + source, [paths]).fetchall()
        rows, unique = con.execute('SELECT count(*),count(DISTINCT event_key) FROM ' + source, [paths]).fetchone()
        days = con.execute('SELECT event_date,count(*),count(bot) FROM ' + source +
                           ' GROUP BY event_date ORDER BY event_date', [paths]).fetchall()
    finally:
        con.close()
    require(rows == unique == 2439168 and len(days) == 9)
    require(all(bots == (27760 if str(day) == '2026-10-20' else 0) for day, _, bots in days))
    result.update(parquet_files=len(files), rows=rows, unique_keys=unique,
                  parquet_types=[dict(field=row[0], type=row[1]) for row in fields],
                  bot_by_date=[dict(day=str(day), rows=n, non_null_bot=bots) for day, n, bots in days])
    result['stage'] = 'Чтение существующих Avro с другой версией схемы'
    import fastavro
    v1, v2 = saved('schemas/event_v1.avsc'), saved('schemas/event_v2.avsc')
    compatibility = {}
    for writer, reader_schema, label in [('v1', v2, 'old_writer_new_reader'),
                                         ('v2', v1, 'new_writer_old_reader')]:
        count = 0
        with (ROOT / 'data/lab2' / ('hour-' + writer + '.avro')).open('rb') as stream:
            for record in fastavro.reader(stream, reader_schema=reader_schema):
                require(record.get('bot') is None if writer == 'v1' else 'bot' not in record)
                count += 1
        require(count == 10234)
        compatibility[label] = dict(rows=count, passed=True)
    result.update(avro_compatibility=compatibility,
                  schema_v1=schema_types('schemas/event_v1.avsc'),
                  schema_v2=schema_types('schemas/event_v2.avsc'),
                  historical_benchmark=historical_benchmark())


def s3_settings():
    """Only named S3 settings are used; no shell execution or credential output."""
    allowed = S3_NAMES | AWS_NAMES
    settings = {}
    path = ROOT / '.env'
    if path.is_file():
        with path.open(encoding='utf-8') as stream:
            for line in stream:
                key, separator, value = line.partition('=')
                key = key.strip()
                if separator and key in allowed:
                    settings[key] = value.strip().strip('"\'')
    settings.update({key: os.environ[key] for key in allowed if key in os.environ})
    native = ROOT / 'data/native-env.json'
    if os.name == 'nt' and native.is_file():
        values = json.loads(native.read_text(encoding='utf-8'))
        settings.update({key: str(values[key]) for key in allowed if key in values})
    for target, sources in {'S3_ENDPOINT': ['AWS_ENDPOINT_URL_S3'],
                            'S3_REGION': ['AWS_REGION', 'AWS_DEFAULT_REGION'],
                            'S3_ACCESS_KEY': ['AWS_ACCESS_KEY_ID'],
                            'S3_SECRET_KEY': ['AWS_SECRET_ACCESS_KEY']}.items():
        if not settings.get(target):
            settings[target] = next((settings[key] for key in sources if settings.get(key)), '')
    require(all(settings.get(key) for key in S3_NAMES - {'S3_BUCKET'}))
    require(settings.get('S3_BUCKET', 'lake') == 'lake')
    address = urlsplit(settings['S3_ENDPOINT'])
    require(address.scheme in {'http', 'https'} and address.netloc and not address.username
            and not address.password and not address.query and not address.fragment)
    return settings


def connect_s3(settings):
    con = connection()
    quote = lambda value: "'" + value.replace("'", "''") + "'"
    endpoint = urlsplit(settings['S3_ENDPOINT'])
    try:
        con.execute('LOAD httpfs')  # Already installed; never INSTALL during the show.
        con.execute('CREATE SECRET defense_s3 (TYPE s3, KEY_ID ' + quote(settings['S3_ACCESS_KEY']) +
                    ', SECRET ' + quote(settings['S3_SECRET_KEY']) + ', REGION ' + quote(settings['S3_REGION']) +
                    ', ENDPOINT ' + quote(endpoint.netloc) + ", URL_STYLE 'path', USE_SSL " +
                    ('true' if endpoint.scheme == 'https' else 'false') + ')')
    except Exception:
        con.close()
        raise RuntimeError('private S3 setup failed') from None
    return con


def lab3(result):
    from lab3_common import list_objects
    from lake import s3_client
    from lab3_query import BASE, file_count
    from retention import retention
    result['stage'] = 'Сверка локального raw и объектов S3'
    settings = s3_settings()
    client = s3_client(settings)
    remote = {item['Key']: item['Size'] for prefix in ('raw/stream/', 'raw/history/')
              for item in list_objects(client, 'lake', prefix)}
    local = {'raw/' + layer + '/' + path.relative_to(ROOT / 'data/raw' / layer).as_posix(): path.stat().st_size
             for layer in ('stream', 'history') for path in (ROOT / 'data/raw' / layer).rglob('*.jsonl.gz')}
    require(local == remote and len(remote) == 366 and sum(remote.values()) == 383035860)
    clean = list(list_objects(client, 'lake', 'clean/events/'))
    require(len(clean) == 8 and sum(item['Size'] for item in clean) == 180087543)
    result.update(raw_objects=len(remote), raw_bytes=sum(remote.values()), local_s3_keys_sizes_equal=True,
                  clean_objects=len(clean), clean_bytes=sum(item['Size'] for item in clean))
    result['stage'] = 'Чтение clean и два EXPLAIN ANALYZE'
    con = connect_s3(settings)
    try:
        source = "read_parquet('s3://lake/clean/events/event_date=*/*.parquet',hive_partitioning=true,union_by_name=true)"
        days = con.execute('SELECT event_date,count(*) FROM ' + source + ' GROUP BY 1 ORDER BY 1').fetchall()
        require(len(days) == 8 and sum(n for _, n in days) == 2411408)
        predicate = "event_time>=TIMESTAMPTZ '2026-10-18T00:00:00Z' AND event_time<TIMESTAMPTZ '2026-10-19T00:00:00Z'"
        queries = {}
        answers = []
        for label, partition in [('without_partition_filter', ''),
                                  ('with_partition_filter', "event_date=DATE '2026-10-18' AND ")]:
            sql = BASE + 'WHERE ' + partition + predicate + ' GROUP BY event_hour,type ORDER BY event_hour,type'
            answer = con.execute(sql).fetchall()
            plan = '\n'.join(str(row[-1]) for row in con.execute('EXPLAIN ANALYZE ' + sql).fetchall())
            queries[label] = dict(sql=sql, groups=len(answer), events=sum(row[2] for row in answer),
                                  files_read=file_count(plan), explain_analyze=plan)
            require(len(answer) == 96 and sum(row[2] for row in answer) == 256559)
            answers.append(answer)
        require(answers[0] == answers[1] and queries['without_partition_filter']['files_read'] == 8
                and queries['with_partition_filter']['files_read'] == 1)
        result.update(clean_days=[dict(day=str(day), rows=n) for day, n in days],
                      clean_rows=sum(n for _, n in days), queries=queries, same_query_results=True)
    finally:
        con.close()
    result['stage'] = 'Сохранённое доказательство повтора и безопасный срок хранения'
    proof = saved('reports/lab3/lab3-idempotence.json')
    require(proof['all_same_sha256'] and proof['all_same_sizes'] and proof['all_same_stats'])
    result['idempotence_proof'] = dict(live=False, label='Сохранённая проверка повтора; сейчас очистка не запускалась',
                                       source='reports/lab3/lab3-idempotence.json',
                                       days=len(proof['days']), all_same_sha256=proof['all_same_sha256'])
    dry = retention(client, 'lake', 'clean.events', 2, '2026-10-20', dry_run=True)
    require(dry['selected_objects'] == 6 and dry['selected_bytes'] == 140990341 and dry['deleted_objects'] == 0)
    result['retention'] = {key: dry[key] for key in ('dry_run', 'as_of', 'retention_days', 'cutoff_exclusive',
                                                   'selected_objects', 'selected_bytes', 'deleted_objects')}


def proofs(lab):
    if lab == '2':
        converted = saved('reports/lab2/pipeline-final.json')['conversion']
        avro = saved('reports/lab2/avro-v1.json')
        return dict(parquet_files=converted['parquet_files'], rows=converted['parquet_rows'],
                    unique_keys=converted['unique_parquet_keys'], bot_by_date=saved('reports/lab2/bot-by-date.json')['rows'],
                    schema_v1=schema_types('schemas/event_v1.avsc'), schema_v2=schema_types('schemas/event_v2.avsc'),
                    avro_compatibility=avro['compatibility'], historical_benchmark=historical_benchmark())
    inventory = saved('reports/lab3/lab3-inventory.json')
    return dict(raw_objects=inventory['raw_objects'], raw_bytes=inventory['raw_bytes'],
                local_s3_keys_sizes_equal=inventory['local_s3_raw_equal'], clean_objects=inventory['clean_objects'],
                clean_bytes=inventory['clean_bytes'], clean_rows=inventory['clean_rows'],
                queries=saved('reports/lab3/lab3-query-18.json')['queries'],
                idempotence_proof=saved('reports/lab3/lab3-idempotence.json'),
                retention=saved('reports/lab3/lab3-retention-dry.json'))


def human(report):
    print('ЛР2–ЛР3, вариант 025. ' + ('СОХРАНЁННЫЕ ДОКАЗАТЕЛЬСТВА — НЕ ЖИВАЯ ПРОВЕРКА.'
          if report['mode'] == 'saved_proofs_only' else 'Живая проверка сохранённых данных, только чтение.'))
    print('Новых обращений к источнику: 0. ' + ('DuckDB и S3 не запускались: читаются только сохранённые JSON.'
          if report['mode'] == 'saved_proofs_only' else 'DuckDB: 256 МБ, один поток.'))
    for number, result in report['labs'].items():
        print('\nЛР' + number + ': ' + ('успешно' if result['success'] else 'ПРОВЕРКА НЕ ПРОШЛА'))
        if not result['success']:
            print('Этап: ' + result['failed_stage'] + '. Тип ошибки: ' + result['error_type'] + '.')
            continue
        if number == '2':
            print(f"Parquet: {result['parquet_files']} файлов, {result['rows']:,} строк, {result['unique_keys']:,} уникальных ключей.")
            if 'parquet_types' in result:
                print('Типы Parquet: ' + ', '.join(item['field'] + ':' + item['type'] for item in result['parquet_types']
                                                 if item['field'] in {'event_time', 'received_at', 'length', 'meta', 'bot'}))
            for row in result['bot_by_date']:
                print(f"  {row['day']}: строк {row['rows']:,}; bot не NULL {row['non_null_bot']:,}")
            print('Avro V1: ' + ', '.join(item['field'] + ':' + item['type'] for item in result['schema_v1']))
            print('Avro V2: ' + ', '.join(item['field'] + ':' + item['type'] for item in result['schema_v2']))
            if result['live']:
                print('Оба чтения OCF другой версией схемы: по 10 234 записи, совместимость подтверждена сейчас.')
            benchmark = result['historical_benchmark']
            print(f"СОХРАНЁННЫЙ ЗАМЕР {benchmark['day']}: JSON {benchmark['raw_median_seconds']:.3f} с; Parquet {benchmark['parquet_median_seconds']:.3f} с. Сейчас не переизмерялся.")
        else:
            print(f"Raw: {result['raw_objects']} объектов, {result['raw_bytes']:,} байт; ключи и размеры совпали с локальными.")
            print(f"Clean: {result['clean_objects']} файлов, {result['clean_rows']:,} строк, {result['clean_bytes']:,} байт. D20 остаётся pending.")
            for label, query in result['queries'].items():
                description = 'Без явного event_date' if label == 'without_partition_filter' else 'С event_date за сутки'
                print(f"  {description}: {query['groups']} групп, {query['events']:,} событий, прочитано файлов {query['files_read']}.")
            print('Идемпотентность: СОХРАНЁННОЕ доказательство SHA-повтора восьми суток; новой записи clean не было.')
            dry = result['retention']
            print(f"Dry-run на фиксированную дату {dry['as_of']}: выбрано {dry['selected_objects']} объектов / {dry['selected_bytes']:,} байт; удалено {dry['deleted_objects']}.")
    print('\nИтог: ' + ('все выбранные проверки пройдены.' if report['success'] else 'есть ошибки; сохранённые результаты не подменяют живой показ.'))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lab', choices=('2', '3', 'all'), default='all')
    parser.add_argument('--json', action='store_true', help='только агрегированный JSON вместо текста')
    parser.add_argument('--proofs-only', action='store_true', help='только старые JSON; НЕ живая проверка')
    args = parser.parse_args(argv)
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8')
    report = dict(checked_at=datetime.now(timezone.utc).isoformat(), mode='saved_proofs_only' if args.proofs_only else 'live_read_only',
                  source_contacts=0, data_writes=0, duckdb_memory_limit='256MB', threads=1, labs={})
    for number in (('2', '3') if args.lab == 'all' else (args.lab,)):
        result = dict(live=not args.proofs_only)
        try:
            if args.proofs_only:
                result.update(proofs(number))
            else:
                (lab2 if number == '2' else lab3)(result)
            result.update(success=True)
            result.pop('stage', None)
        except Exception as error:
            # SDK and SQL exception messages can contain private connection material.
            result.update(success=False, failed_stage=result.pop('stage', 'Чтение сохранённых доказательств'),
                          error_type=type(error).__name__)
        report['labs'][number] = result
    report['success'] = all(result['success'] for result in report['labs'].values())
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        human(report)
    return 0 if report['success'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
