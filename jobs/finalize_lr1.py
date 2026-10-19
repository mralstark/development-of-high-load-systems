"""Close a >=24 h measurement, write actual evidence, restart and back up raw."""
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess

from measure_lr1 import measure
from acceptance import network_check_passed, restart_check_passed

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "data" / "evidence"


def command(*args):
    return subprocess.run(args, cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()


def update_section(path, body):
    marker = "\n<!-- LR1-ACTUAL-MEASUREMENT -->\n"
    original = path.read_text(encoding="utf-8").split(marker)[0].rstrip()
    path.write_text(original + "\n" + marker + body + "\n", encoding="utf-8")


def main():
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    maintenance = (ROOT / "data" / "raw" / "state" / "maintenance.lock").open("a+")
    fcntl.flock(maintenance, fcntl.LOCK_EX | fcntl.LOCK_NB)
    os.environ["LR1_MAINTENANCE_HELD"] = "1"
    command("docker", "compose", "stop", "--timeout", "30", "collector")
    try:
        result = measure(ROOT / "data" / "raw")
        (EVIDENCE / "measurement-24h.json").write_text(json.dumps(result, ensure_ascii=False, indent=2))
        if not result["ready_for_daily_report"]:
            raise ValueError("24 hours, raw reconciliation or history coverage not yet satisfied")
        checks = {name: json.loads((EVIDENCE / name).read_text())
                  for name in ("network-outage.json", "restart-audit.json", "wsl-reboot-check.json")}
        if not (network_check_passed(checks["network-outage.json"]) and checks["wsl-reboot-check.json"]["passed"] and
                restart_check_passed(checks["restart-audit.json"], checks["network-outage.json"])):
            raise ValueError("operational checks are incomplete")
    finally:
        command("docker", "compose", "--profile", "lab1", "up", "-d", "collector")
    forecast = result["forecast_56_days_plus_history_bytes"]
    factor = result["raw_limit_bytes"] / forecast if forecast else None
    body = f"""## Фактический замер ЛР1

Интервал UTC: {result['observation_from']} — {result['observation_to']}.
Календарная длительность: {result['wall_seconds']:.3f} с; длительность
зафиксированных наблюдений процесса: {result['committed_observation_seconds']:.3f} с.
Интервал включает повторы, сетевой опыт, перезапуски и начальное догоняющее
чтение после backfill. Суточные значения ниже — средние за указанный интервал,
приведённые к 86 400 секундам календарного времени.

- Получено до фильтра: {result['counters'].get('got', 0)};
  сохранено после фильтра и дедупликации: {result['stream']['rows']}.
- Частота до фильтра: {result['events_per_minute_before_filter']:.3f} событий/мин;
  после: {result['events_per_minute_after_filter']:.3f} событий/мин.
- Несжатый поток: {result['stream']['json_bytes']} байт за интервал,
  {result['stream_json_bytes_per_day']:.0f} байт/сутки.
- Сжатый поток: {result['stream']['gzip_bytes']} байт за интервал,
  {result['stream_gzip_bytes_per_day']:.0f} байт/сутки.
- История: {result['history']['rows']} событий,
  {result['history_gzip_bytes']} сжатых байт.
- История UTC: {result['history'].get('history_from')} — {result['history'].get('history_to')}.
  Пропущенных полных часов: {len(result['history'].get('missing_full_event_hours', []))}.
- Прогноз 56 суток + история: {forecast:.0f} байт;
  предел: {result['raw_limit_bytes']} байт; укладывается: {result['forecast_fits_raw_limit']}.
- При пропорциональном росте объёма предел raw достигается при множителе
  {factor:.3f}. Это измеренный порог дискового бюджета. Сопоставление с CPU,
  памятью и входной сетью выполняется по сохранённым resources.jsonl;
  клиентский фильтр не уменьшает общий входной SSE-поток.
- Дубли: stream={result['stream']['duplicate_rows']}, history={result['history']['duplicate_rows']}.
  Неверных строк: stream={result['stream']['invalid_rows']}, history={result['history']['invalid_rows']}.
- Счётчики и закрытые файлы согласованы: {result['counters_match_closed_files']}.
- Минутный сетевой опыт: ошибок до={checks['network-outage.json']['before']['errors']},
  во время={checks['network-outage.json']['during']['errors']};
  отключение {checks['network-outage.json']['disconnected_seconds']:.3f} с, после него запись продолжилась.
- Перезапуск контейнера и WSL: прошли проверку; сеанс init WSL изменился,
  число строк выросло, дубли отсутствуют.

Подробные результаты и исходные ресурсные замеры: data/evidence/.
Сырые файлы и .env остаются вне Git. Финальная проверка объяснения узкого места
и оформления выполняется по этим фактическим данным.
"""
    for name in ("SOURCE.md", "CATALOG.md", "NOTES.md"):
        update_section(ROOT / name, body)
    backup = command("sh", "jobs/backup_raw.sh", "/mnt/e/CodexLabs/variant025/backups")
    result.update(finalized_at=datetime.now(timezone.utc).isoformat(), backup=backup,
                  status="measurements_and_operational_checks_ready_for_review")
    (EVIDENCE / "finalized.json").write_text(json.dumps(result, ensure_ascii=False, indent=2))
    print(json.dumps(dict(status=result["status"], observation_seconds=result["committed_observation_seconds"])))


if __name__ == "__main__":
    main()
