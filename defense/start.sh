#!/bin/sh
# Linux launcher for the existing LR2/LR3 data. Never starts collector.
set -eu

usage() {
    cat <<'HELP'
Показ ЛР2/ЛР3 на уже подготовленном Linux-стенде:
  sh defense/start.sh [--lab 2|3|all] [--json] [--proofs-only] [--no-start-s3]

--proofs-only   Только сохранённые JSON, без Docker и S3; это НЕ живой показ.
--no-start-s3   Использовать уже работающий S3, не выполнять команды Docker.
               Адрес: DEFENSE_S3_ENDPOINT или S3_ENDPOINT; иначе localhost:9000.

По умолчанию для ЛР3 поднимаются только s3 и s3-init. Нужны существующие
raw, clean и состояние SeaweedFS: скрипт не копирует и не пересчитывает данные.
ЛР2 отдельно не требует Docker. Отчёт идёт в stdout, файлы не перезаписываются.
HELP
}

fail() { printf '%s\n' "$*" >&2; exit 2; }
demo_lab=all
demo_json=no
demo_proofs=no
demo_start_s3=yes
while test "$#" -gt 0; do
    case "$1" in
        --lab)
            test "$#" -ge 2 || fail 'После --lab укажи 2, 3 или all.'
            demo_lab=$2
            case "$demo_lab" in 2|3|all) ;; *) fail 'Допустимы --lab 2, 3 или all.' ;; esac
            shift 2 ;;
        --json) demo_json=yes; shift ;;
        --proofs-only) demo_proofs=yes; shift ;;
        --no-start-s3) demo_start_s3=no; shift ;;
        -h|--help) usage; exit 0 ;;
        *) fail 'Неизвестный параметр. Посмотри --help.' ;;
    esac
done

test "$(uname -s)" = Linux || fail 'Этот запуск предназначен для Linux. В Windows используй defense/start.ps1.'
demo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$demo_root"
demo_python=${DEFENSE_PYTHON:-"$demo_root/.venv/bin/python"}
test -x "$demo_python" || fail 'Не найден Linux Python в .venv/bin/python. Подготовь Linux-окружение заранее; Windows .venv/Scripts не подходит.'

set -- "$demo_root/jobs/defense_2_3.py" --lab "$demo_lab"
if test "$demo_json" = yes; then set -- "$@" --json; fi
if test "$demo_proofs" = yes; then
    # Do not check services, credentials or live data in saved-proof mode.
    exec "$demo_python" "$@" --proofs-only
fi

case "$demo_lab" in
    2|all)
        test -d data/duckdb/parquet/events && test -r data/lab2/hour-v1.avro && test -r data/lab2/hour-v2.avro ||
            fail 'Нет готовых Parquet/Avro ЛР2 в data/. Восстанови сохранённые файлы до показа; скрипт их не создаёт.'
        "$demo_python" -c 'import duckdb, fastavro' ;;
esac
if test "$demo_lab" = 2; then exec "$demo_python" "$@"; fi

test -d data/raw/stream && test -d data/raw/history || fail 'Нет локального raw для сверки ЛР3. Сначала подключи существующую копию data/.'
test -r .env || fail 'Нет подготовленного приватного .env. Для ЛР3 нужны только его настройки S3.'
"$demo_python" -c 'import duckdb, boto3'

compose_demo() {
    # Explicit axes and services prevent a default profile from starting collector.
    docker compose --project-directory "$demo_root" --env-file "$demo_root/.env" \
        -f "$demo_root/compose.yaml" -f "$demo_root/compose.s3-seaweedfs.yaml" \
        --profile lab3 "$@"
}

if test "$demo_start_s3" = yes; then
    test -d data/s3-seaweedfs && test -n "$(find data/s3-seaweedfs -mindepth 1 -maxdepth 1 -print -quit)" ||
        fail 'Нет существующего состояния SeaweedFS в data/s3-seaweedfs. Восстанови S3 заранее или используй --no-start-s3 с адресом уже работающего хранилища.'
    command -v docker >/dev/null 2>&1 || fail 'Не найден Docker в этом Linux-окружении.'
    docker compose version >/dev/null 2>&1 || fail 'Не найден плагин Docker Compose.'
    docker compose wait --help >/dev/null 2>&1 || fail 'Для запуска нужен Compose с командой wait.'
    docker info >/dev/null 2>&1 || fail 'Docker daemon недоступен. Этот скрипт не запускает и не восстанавливает WSL.'
    # Logs go to stderr, preserving a clean JSON stream when --json is selected.
    compose_demo up -d --no-build --no-recreate --pull never s3 s3-init >&2
    compose_demo wait s3-init >&2
    demo_published=$(compose_demo port s3 9000 | sed -n '1p')
    demo_port=${demo_published##*:}
    case "$demo_port" in ''|*[!0-9]*) fail 'Не удалось определить опубликованный порт S3.' ;; esac
    demo_endpoint="http://127.0.0.1:$demo_port"
else
    demo_endpoint=${DEFENSE_S3_ENDPOINT:-${S3_ENDPOINT:-http://127.0.0.1:9000}}
fi

# s3:9000 is the container DNS address; host Python uses the published port.
# No .env rewrite, and Windows native-env.json is ignored by Python on Linux.
S3_ENDPOINT="$demo_endpoint" "$demo_python" "$@"
