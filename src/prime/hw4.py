
import argparse
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import json
import os
from pathlib import Path
import sqlite3
import statistics
import subprocess
import sys
import time
from typing import Any
import xml.etree.ElementTree as ET

import clickhouse_connect
from dotenv import load_dotenv
import psycopg
import requests


CURRENCIES = ("USD", "CNY", "JPY")
CBR_URL = "https://www.cbr.ru/scripts/XML_daily.asp"
DEFAULT_DB_PATH = Path("data/cbr_rates.sqlite")


@dataclass(frozen=True)
class VariantSpec:
    variant: int
    first_day: date
    last_day: date
    currency: str

    @property
    def days(self) -> list[date]:
        return [self.first_day + timedelta(days=i) for i in range(7)]


def get_variant_spec(variant: int) -> VariantSpec:
    # вычисляем даты недели и валюту по номеру варианта
    first_day = date(2025, 4, 7) + timedelta(days=variant - 1)
    last_day = first_day + timedelta(days=6)
    currency = CURRENCIES[(variant - 1) % 3]
    return VariantSpec(variant=variant, first_day=first_day, last_day=last_day, currency=currency)


def get_pg_dsn() -> str:
    # читаем строку подключения PostgreSQL из переменных окружения
    load_dotenv()
    return os.environ["PRIME_DSN"].replace("postgresql+psycopg://", "postgresql://")


def get_ch_client() -> Any:
    # создаём клиент ClickHouse с целочисленным портом и защищённым соединением TLS
    load_dotenv()
    secure = os.environ.get("CH_SECURE", "true").lower() in ("1", "true", "yes")
    return clickhouse_connect.get_client(
        host=os.environ["CH_HOST"],
        port=int(os.environ["CH_PORT"]),
        username=os.environ["CH_USER"],
        password=os.environ["CH_PASSWORD"],
        database=os.environ["CH_DATABASE"],
        secure=secure,
    )


def peak_mib() -> float:
    # измеряем пик резидентной памяти текущего процесса Python в МиБ
    if sys.platform == "win32":
        import psutil

        return psutil.Process().memory_info().peak_wset / 2**20

    import resource

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (2**20 if sys.platform == "darwin" else 2**10)


PG_REVENUE_SQL = """
SELECT
    (paid_at AT TIME ZONE 'UTC')::date AS day,
    COUNT(*)::bigint AS attempts,
    COUNT(*) FILTER (WHERE status = 'success')::bigint AS successful,
    COALESCE(SUM(CASE WHEN status = 'success' THEN ROUND(amount * 100) ELSE 0 END), 0)::bigint AS revenue_kopecks
FROM prime.payments
WHERE paid_at >= %s AND paid_at < %s
GROUP BY 1
ORDER BY 1
"""

CH_REVENUE_SQL = """
SELECT
    toDate(toTimeZone(paid_at, 'UTC')) AS day,
    count() AS attempts,
    countIf(status = 'success') AS successful,
    toInt64(coalesce(sumIf(round(amount * 100), status = 'success'), 0)) AS revenue_kopecks
FROM prime.payments
WHERE paid_at >= {start_dt:DateTime} AND paid_at < {end_dt:DateTime}
GROUP BY day
ORDER BY day
"""


def _fill_missing_days(
    first_day: date,
    last_day: date,
    rows_by_day: dict[date, tuple[int, int, int]],
) -> list[dict[str, Any]]:
    # формируем ровно все дни периода по порядку, подставляя нули за пустые дни
    result = []
    cur = first_day
    while cur <= last_day:
        attempts, successful, revenue_kopecks = rows_by_day.get(cur, (0, 0, 0))
        result.append(
            {
                "day": cur.isoformat(),
                "attempts": int(attempts),
                "successful": int(successful),
                "revenue_kopecks": int(revenue_kopecks),
            }
        )
        cur += timedelta(days=1)
    return result


def fetch_pg_revenue(conn: psycopg.Connection, first_day: date, last_day: date) -> list[dict[str, Any]]:
    # считаем выручку по UTC в PostgreSQL с передачей границ параметрами SQL
    start_dt = datetime(first_day.year, first_day.month, first_day.day, tzinfo=timezone.utc)
    end_day = last_day + timedelta(days=1)
    end_dt = datetime(end_day.year, end_day.month, end_day.day, tzinfo=timezone.utc)

    with conn.cursor() as cur:
        cur.execute(PG_REVENUE_SQL, (start_dt, end_dt))
        raw_rows = cur.fetchall()

    rows_by_day = {row[0]: (row[1], row[2], row[3]) for row in raw_rows}
    return _fill_missing_days(first_day, last_day, rows_by_day)


def fetch_ch_revenue(client: Any, first_day: date, last_day: date) -> list[dict[str, Any]]:
    # считаем выручку по UTC в ClickHouse с передачей границ параметрами SQL
    end_day = last_day + timedelta(days=1)
    params = {
        "start_dt": f"{first_day.isoformat()} 00:00:00",
        "end_dt": f"{end_day.isoformat()} 00:00:00",
    }
    res = client.query(CH_REVENUE_SQL, parameters=params)
    rows_by_day = {row[0]: (row[1], row[2], row[3]) for row in res.result_rows}
    return _fill_missing_days(first_day, last_day, rows_by_day)


def compare_revenue_rows(pg_rows: list[dict[str, Any]], ch_rows: list[dict[str, Any]]) -> None:
    # сверяем три показателя по каждой дате и останавливаемся при первом расхождении
    if len(pg_rows) != len(ch_rows):
        raise ValueError(f"Разное число строк: PostgreSQL={len(pg_rows)}, ClickHouse={len(ch_rows)}")

    for pg_row, ch_row in zip(pg_rows, ch_rows):
        if pg_row["day"] != ch_row["day"]:
            raise ValueError(f"Несовпадение дат: PostgreSQL={pg_row['day']}, ClickHouse={ch_row['day']}")
        for field in ("attempts", "successful", "revenue_kopecks"):
            if pg_row[field] != ch_row[field]:
                raise ValueError(
                    f"Расхождение за дату {pg_row['day']} по полю {field}: "
                    f"PostgreSQL={pg_row[field]}, ClickHouse={ch_row[field]}"
                )


def init_rates_db(db_path: Path) -> None:
    # создаём локальную таблицу SQLite для хранения курсов с ключом по дате запроса и валюте
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS cbr_rates (
                request_date TEXT NOT NULL,
                currency TEXT NOT NULL,
                rate_date TEXT NOT NULL,
                rate REAL NOT NULL,
                PRIMARY KEY (request_date, currency)
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def load_cached_rates(db_path: Path, days: list[date], currency: str) -> dict[str, tuple[str, float]]:
    # загружаем уже сохранённые курсы из локальной базы, чтобы не ходить в ЦБ повторно
    init_rates_db(db_path)
    day_strs = [d.isoformat() for d in days]
    placeholders = ",".join("?" for _ in day_strs)
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.execute(
            f"""
            SELECT request_date, rate_date, rate
            FROM cbr_rates
            WHERE currency = ? AND request_date IN ({placeholders})
            """,
            [currency, *day_strs],
        )
        return {row[0]: (row[1], float(row[2])) for row in cur.fetchall()}
    finally:
        conn.close()


def count_cached_rates(db_path: Path) -> int:
    # считаем общее число сохранённых записей в локальной базе курсов
    init_rates_db(db_path)
    conn = sqlite3.connect(db_path)
    try:
        return int(conn.execute("SELECT COUNT(*) FROM cbr_rates").fetchone()[0])
    finally:
        conn.close()


def save_rate(db_path: Path, request_date: str, currency: str, rate_date: str, rate: float) -> None:
    # сохраняем курс в локальную базу без создания дубликатов
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """
            INSERT OR REPLACE INTO cbr_rates (request_date, currency, rate_date, rate)
            VALUES (?, ?, ?, ?)
            """,
            (request_date, currency, rate_date, rate),
        )
        conn.commit()
    finally:
        conn.close()


def parse_cbr_xml(xml_text: str, currency: str) -> tuple[str, float]:
    # извлекаем дату действия курса и стоимость одной единицы валюты в рублях
    root = ET.fromstring(xml_text)
    raw_date = root.attrib["Date"]
    rate_date = datetime.strptime(raw_date, "%d.%m.%Y").date().isoformat()

    for valute in root.findall("Valute"):
        char_code = valute.findtext("CharCode")
        if char_code == currency:
            vunit = valute.findtext("VunitRate")
            if vunit:
                return rate_date, float(vunit.replace(",", "."))
            value = Decimal(valute.findtext("Value").replace(",", "."))
            nominal = Decimal(valute.findtext("Nominal"))
            return rate_date, float(value / nominal)

    raise ValueError(f"Валюта {currency} не найдена в ответе ЦБ за {raw_date}")


def fetch_cbr_rate_for_day(
    req_day: date,
    currency: str,
    timeout: float = 10.0,
    max_attempts: int = 3,
    retry_pause: float = 1.0,
) -> tuple[str | None, float | None, str | None, int]:
    # запрашиваем курс ЦБ с тайм-аутом, повторами при 429/5xx/сбоях сети и без повторов при 403
    params = {"date_req": req_day.strftime("%d/%m/%Y")}
    attempts = 0
    last_error = ""

    while attempts < max_attempts:
        attempts += 1
        try:
            resp = requests.get(CBR_URL, params=params, timeout=timeout)
        except requests.RequestException as exc:
            last_error = f"сетевой сбой ({type(exc).__name__})"
            if attempts < max_attempts:
                time.sleep(retry_pause)
            continue

        if resp.status_code == 200:
            try:
                rate_date, rate = parse_cbr_xml(resp.text, currency)
                return rate_date, rate, None, attempts
            except Exception as exc:
                last_error = f"ошибка разбора XML ({type(exc).__name__})"
                return None, None, last_error, attempts

        if resp.status_code == 403:
            # при отказе в доступе 403 повторные запросы не делаем
            return None, None, "HTTP 403 (отказ в доступе)", attempts

        if resp.status_code == 429 or 500 <= resp.status_code < 600:
            last_error = f"HTTP {resp.status_code}"
            if attempts < max_attempts:
                time.sleep(retry_pause)
            continue

        return None, None, f"HTTP {resp.status_code}", attempts

    return None, None, f"{last_error} после {attempts} попыток", attempts


def build_weekly_report(
    spec: VariantSpec,
    db_path: Path,
    pg_rows: list[dict[str, Any]] | None = None,
    retry_pause: float = 1.0,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    # собираем недельный отчёт: выручка в рублях плюс курсы ЦБ с дозагрузкой только недостающих дней
    if pg_rows is None:
        with psycopg.connect(get_pg_dsn()) as conn:
            pg_rows = fetch_pg_revenue(conn, spec.first_day, spec.last_day)

    cached = load_cached_rates(db_path, spec.days, spec.currency)
    total_http_requests = 0
    requested_days: list[str] = []
    errors_log: list[str] = []

    report_rows: list[dict[str, Any]] = []
    for row in pg_rows:
        day_str = row["day"]
        req_day = date.fromisoformat(day_str)
        note = ""

        if day_str in cached:
            rate_date, rate = cached[day_str]
        else:
            requested_days.append(day_str)
            rate_date, rate, err, attempts = fetch_cbr_rate_for_day(
                req_day,
                spec.currency,
                retry_pause=retry_pause,
            )
            total_http_requests += attempts
            if rate is not None and rate_date is not None:
                save_rate(db_path, day_str, spec.currency, rate_date, rate)
            else:
                note = err or "курс недоступен"
                errors_log.append(f"{day_str}: {note}")

        revenue_rub = Decimal(row["revenue_kopecks"]) / Decimal(100)
        if rate is not None:
            rev_curr = (revenue_rub / Decimal(str(rate))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            rev_curr_str = f"{rev_curr:.2f}"
            rate_str = f"{rate:.4f}"
        else:
            rev_curr_str = ""
            rate_str = ""

        report_rows.append(
            {
                "day": day_str,
                "attempts": row["attempts"],
                "successful": row["successful"],
                "revenue_kopecks": row["revenue_kopecks"],
                "revenue_rub": f"{revenue_rub:.2f}",
                "currency": spec.currency,
                "rate_date": rate_date or "",
                "rate": rate_str,
                "revenue_currency": rev_curr_str,
                "note": note,
            }
        )

    stats = {
        "total_http_requests": total_http_requests,
        "requested_days": requested_days,
        "errors_log": errors_log,
        "saved_records": count_cached_rates(db_path),
    }
    return report_rows, stats


def print_report_markdown(report_rows: list[dict[str, Any]], currency: str) -> None:
    # печатаем готовый недельный отчёт в формате таблицы Markdown
    print(f"| День (UTC) | Попытки | Успешные | Выручка, коп. | Выручка, ₽ | Валюта | Дата курса | Курс за 1 {currency} | Выручка, {currency} | Примечание |")
    print("|---|---:|---:|---:|---:|---|---|---:|---:|---|")
    for r in report_rows:
        print(
            f"| {r['day']} | {r['attempts']} | {r['successful']} | {r['revenue_kopecks']} | "
            f"{r['revenue_rub']} | {r['currency']} | {r['rate_date']} | {r['rate']} | "
            f"{r['revenue_currency']} | {r['note']} |"
        )


def run_report_command(variant: int, db_path: Path) -> None:
    # выполняем первую команду CLI: строим и выводим недельный отчёт
    spec = get_variant_spec(variant)
    print("параметры варианта", f"вариант {spec.variant}, неделя {spec.first_day} — {spec.last_day}, валюта {spec.currency}")
    rows, stats = build_weekly_report(spec, db_path)
    print_report_markdown(rows, spec.currency)
    print("запросов к ЦБ за этот запуск", stats["total_http_requests"])
    print("дней запрошено у ЦБ", stats["requested_days"])
    print("записей в локальной базе курсов", stats["saved_records"])
    if stats["errors_log"]:
        print("журнал сбоев ЦБ", stats["errors_log"])


def run_verify_cbr_command(variant: int, test_day_str: str | None) -> None:
    # проверяем все четыре обязательные ситуации с подменой ответов ЦБ через requests-mock
    import requests_mock

    spec = get_variant_spec(variant)
    chosen_day = date.fromisoformat(test_day_str) if test_day_str else spec.days[3]
    day_req = chosen_day.strftime("%d/%m/%Y")

    # один раз забираем реальную выручку из PostgreSQL, чтобы проверки были на реальных данных
    with psycopg.connect(get_pg_dsn()) as conn:
        pg_rows = fetch_pg_revenue(conn, spec.first_day, spec.last_day)

    db_503 = Path("data/test_verify_503.sqlite")
    db_403 = Path("data/test_verify_403.sqlite")
    for p in (db_503, db_403):
        if p.exists():
            p.unlink()

    print("выбранный день для проверок ЦБ", f"{chosen_day.isoformat()} (date_req={day_req})")

    # проверка 1: пустая база и ответ 503 за выбранный день
    with requests_mock.Mocker(real_http=True) as api:
        failed_503 = api.get(f"{CBR_URL}?date_req={day_req}", status_code=503)
        rows_1, stats_1 = build_weekly_report(spec, db_503, pg_rows=pg_rows, retry_pause=0.2)
    missing_1 = [r["day"] for r in rows_1 if not r["revenue_currency"]]
    print("проверка 1 (503 на пустой базе) — попыток за выбранный день", failed_503.call_count)
    print("проверка 1 — пропуски курса", missing_1)
    print("проверка 1 — строк с рублёвой выручкой", len(rows_1))
    print("проверка 1 — журнал сбоев", stats_1["errors_log"])

    # проверка 2: обычный ответ ЦБ и та же база — должна дозагрузиться только пропущенная дата
    rows_2, stats_2 = build_weekly_report(spec, db_503, pg_rows=pg_rows, retry_pause=0.2)
    missing_2 = [r["day"] for r in rows_2 if not r["revenue_currency"]]
    print("проверка 2 (дозагрузка после 503) — запрошенные дни", stats_2["requested_days"])
    print("проверка 2 — всего HTTP-запросов", stats_2["total_http_requests"])
    print("проверка 2 — пропуски курса", missing_2)
    print("проверка 2 — записей в базе", stats_2["saved_records"])

    # проверка 3: повторный запуск с заполненной базой — ноль запросов к ЦБ
    rows_3, stats_3 = build_weekly_report(spec, db_503, pg_rows=pg_rows, retry_pause=0.2)
    print("проверка 3 (повтор полной недели) — всего HTTP-запросов", stats_3["total_http_requests"])
    print("проверка 3 — записей в базе", stats_3["saved_records"])
    print("проверка 3 — отчёт совпадает с предыдущим", rows_3 == rows_2)

    # проверка 4: новая база и ответ 403 за выбранный день — ровно одна попытка
    with requests_mock.Mocker(real_http=True) as api:
        failed_403 = api.get(f"{CBR_URL}?date_req={day_req}", status_code=403)
        rows_4, stats_4 = build_weekly_report(spec, db_403, pg_rows=pg_rows, retry_pause=0.2)
    missing_4 = [r["day"] for r in rows_4 if not r["revenue_currency"]]
    print("проверка 4 (403 на новой базе) — попыток за выбранный день", failed_403.call_count)
    print("проверка 4 — пропуски курса", missing_4)
    print("проверка 4 — строк с рублёвой выручкой", len(rows_4))
    print("проверка 4 — журнал сбоев", stats_4["errors_log"])


def _bench_single_db(engine: str, first_day: date, last_day: date, repeats: int) -> None:
    # выполняем прогрев, замеры времени и пик памяти внутри изолированного процесса Python
    times_ms: list[float] = []
    rows: list[dict[str, Any]] = []

    if engine == "pg":
        with psycopg.connect(get_pg_dsn()) as conn:
            # прогреваем соединение одним запросом
            _ = fetch_pg_revenue(conn, first_day, last_day)
            for _ in range(repeats):
                t0 = time.perf_counter()
                rows = fetch_pg_revenue(conn, first_day, last_day)
                times_ms.append(round((time.perf_counter() - t0) * 1000, 2))
    elif engine == "ch":
        client = get_ch_client()
        try:
            # прогреваем соединение одним запросом
            _ = fetch_ch_revenue(client, first_day, last_day)
            for _ in range(repeats):
                t0 = time.perf_counter()
                rows = fetch_ch_revenue(client, first_day, last_day)
                times_ms.append(round((time.perf_counter() - t0) * 1000, 2))
        finally:
            client.close()
    else:
        raise ValueError(f"Неизвестный движок: {engine}")

    payload = {
        "engine": engine,
        "times_ms": times_ms,
        "median_ms": round(statistics.median(times_ms), 2),
        "peak_mib": round(peak_mib(), 2),
        "rows": rows,
    }
    print(json.dumps(payload, ensure_ascii=False))


def run_compare_command(variant: int, repeats: int) -> None:
    # запускаем замеры PostgreSQL и ClickHouse в двух отдельных процессах Python и сверяем результаты
    spec = get_variant_spec(variant)
    print("параметры сравнения баз", f"вариант {spec.variant}, период {spec.first_day} — {spec.last_day}, повторов {repeats}")

    results: dict[str, dict[str, Any]] = {}
    for engine in ("pg", "ch"):
        cmd = [
            sys.executable,
            "-m",
            "prime.hw4",
            "_bench",
            "--engine",
            engine,
            "--start",
            spec.first_day.isoformat(),
            "--end",
            spec.last_day.isoformat(),
            "--repeats",
            str(repeats),
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
        results[engine] = json.loads(proc.stdout.strip().splitlines()[-1])

    # сверяем показатели по каждой дате; при расхождении программа остановится с ошибкой
    compare_revenue_rows(results["pg"]["rows"], results["ch"]["rows"])
    print("результат сверки PostgreSQL и ClickHouse", "все 7 дней и 3 показателя совпали полностью")

    print("| Хранилище | Время каждого повтора, мс | Медиана, мс | Пик памяти клиента, МиБ |")
    print("|---|---|---:|---:|")
    for label, key in (("PostgreSQL", "pg"), ("ClickHouse", "ch")):
        r = results[key]
        times_str = ", ".join(f"{t:.2f}" for t in r["times_ms"])
        print(f"| {label} | {times_str} | {r['median_ms']:.2f} | {r['peak_mib']:.2f} |")


def main() -> None:
    parser = argparse.ArgumentParser(prog="prime-monitor", description="Утренняя выручка ПРАЙМ (ДЗ-4)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_rep = sub.add_parser("report", help="Недельный отчёт по выручке и курсам ЦБ")
    p_rep.add_argument("--variant", type=int, required=True, help="Номер варианта")
    p_rep.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH, help="Путь к локальной базе курсов SQLite")

    p_ver = sub.add_parser("verify-cbr", help="Прогнать 4 проверки ЦБ (503, дозагрузка, кэш, 403)")
    p_ver.add_argument("--variant", type=int, required=True, help="Номер варианта")
    p_ver.add_argument("--day", type=str, default=None, help="Дата проверки YYYY-MM-DD (по умолчанию середина недели)")

    p_cmp = sub.add_parser("compare", help="Сравнить PostgreSQL и ClickHouse в отдельных процессах")
    p_cmp.add_argument("--variant", type=int, required=True, help="Номер варианта")
    p_cmp.add_argument("--repeats", type=int, default=5, help="Число повторов после прогрева (минимум 3)")

    p_bench = sub.add_parser("_bench", help=argparse.SUPPRESS)
    p_bench.add_argument("--engine", choices=("pg", "ch"), required=True)
    p_bench.add_argument("--start", type=str, required=True)
    p_bench.add_argument("--end", type=str, required=True)
    p_bench.add_argument("--repeats", type=int, required=True)

    args = parser.parse_args()
    if args.command == "report":
        run_report_command(args.variant, args.db_path)
    elif args.command == "verify-cbr":
        run_verify_cbr_command(args.variant, args.day)
    elif args.command == "compare":
        run_compare_command(args.variant, args.repeats)
    elif args.command == "_bench":
        _bench_single_db(args.engine, date.fromisoformat(args.start), date.fromisoformat(args.end), args.repeats)


if __name__ == "__main__":
    main()

