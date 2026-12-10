import calendar
import csv
import json
import logging
from datetime import date, datetime, timedelta

import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, get_current_context, task

log = logging.getLogger(__name__)

API_URL = "https://archive-api.open-meteo.com/v1/archive"
DAILY_VARS = "temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max"
CITIES_FILE = "/opt/airflow/dbt/seeds/cities.csv"
DBT = (
    "cd /opt/airflow/dbt && /opt/airflow/dbt_venv/bin/dbt"
    " --no-use-colors --log-path /tmp/dbt_logs"
)
DBT_ARGS = "--profiles-dir . --target-path /tmp/dbt_target"


def load_cities():
    # справочник городов один на весь проект: его же использует dbt seed
    with open(CITIES_FILE, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def month_bounds(batch_id):
    year, month = map(int, batch_id.split("-"))
    last_day = calendar.monthrange(year, month)[1]
    return date(year, month, 1), date(year, month, last_day)


@dag(
    dag_id="weather_pipeline",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 12, 31),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    params={
        "batch_month": Param(
            None,
            type=["null", "string"],
            pattern=r"^\d{4}-\d{2}$",
            description="Месяц пакета YYYY-MM. Если пусто, берётся из интервала запуска",
        ),
        "inject_error": Param(
            False,
            type="boolean",
            description="Испортить один день в пакете, чтобы показать срабатывание проверок качества",
        ),
    },
    tags=["hw3", "open-meteo"],
)
def weather_pipeline():

    @task
    def get_batch_id():
        context = get_current_context()
        batch_id = context["params"].get("batch_month")
        if not batch_id:
            # у ручного запуска без даты интервала может не быть, тогда беру момент запуска
            moment = context.get("data_interval_start") or context["dag_run"].run_after
            batch_id = moment.strftime("%Y-%m")
        log.info("Обрабатываю пакет %s", batch_id)
        return batch_id

    @task
    def extract_to_stg(batch_id):
        start, end = month_bounds(batch_id)
        context = get_current_context()
        run_id = context["run_id"]
        inject_error = context["params"].get("inject_error")

        rows = []
        for city in load_cities():
            params = {
                "latitude": city["latitude"],
                "longitude": city["longitude"],
                "start_date": start.isoformat(),
                "end_date": end.isoformat(),
                "daily": DAILY_VARS,
                "timezone": city["timezone"],
            }
            resp = requests.get(API_URL, params=params, timeout=30)
            resp.raise_for_status()
            payload = resp.json()
            daily = payload["daily"]
            log.info("%s %s: получено %d дней", city["city"], batch_id, len(daily["time"]))

            if inject_error and not rows:
                # намеренная ошибка для демонстрации: минимум больше максимума
                daily["temperature_2m_min"][0] = daily["temperature_2m_max"][0] + 5
                log.warning("inject_error: испорчен день %s у города %s", daily["time"][0], city["city"])

            rows.append((batch_id, city["city"], start, end, resp.url, json.dumps(payload)))

        # пакет перезаписывается целиком, поэтому повтор того же месяца не плодит строки в stg
        hook = PostgresHook(postgres_conn_id="dwh")
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM stg.weather_raw WHERE batch_id = %s", (batch_id,))
            cur.executemany(
                """
                INSERT INTO stg.weather_raw (batch_id, city, period_start, period_end, request_url, payload)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                rows,
            )
            cur.execute(
                "INSERT INTO meta.load_log (batch_id, run_id, stage, rows_count) VALUES (%s, %s, 'stg', %s)",
                (batch_id, run_id, len(rows)),
            )
        log.info("В stg.weather_raw записано %d строк за %s", len(rows), batch_id)

    @task.bash
    def dbt_seed():
        return f"{DBT} seed {DBT_ARGS}"

    @task.bash
    def dbt_snapshot_cities():
        # SCD2: новая версия города появляется, только если поменялись его атрибуты
        return f"{DBT} snapshot {DBT_ARGS} --select cities_history"

    @task.bash(retries=0)
    def dbt_build_dim_city():
        # build = пересобрать view и сразу прогнать его тесты
        return f"{DBT} build {DBT_ARGS} --select dim_city"

    @task.bash
    def dbt_run_stg():
        return f"{DBT} run {DBT_ARGS} --select stg_weather_daily"

    # повторять проверки данных бессмысленно: данные от повтора не исправятся
    @task.bash(retries=0)
    def dbt_test_stg():
        return f"{DBT} test {DBT_ARGS} --select stg_weather_daily"

    @task.bash
    def dbt_run_ods(batch_id):
        # инкрементально обновляю ods только по текущему пакету
        return (
            f"{DBT} run {DBT_ARGS} --select weather_daily "
            f"--vars '{{\"batch_id\": \"{batch_id}\"}}'"
        )

    @task.bash(retries=0)
    def dbt_test_ods():
        # cautious: беру только тесты самого ODS, сверка с витриной запустится позже, в dbt_test_mart
        return f"{DBT} test {DBT_ARGS} --select weather_daily --indirect-selection cautious"

    @task
    def log_ods(batch_id):
        context = get_current_context()
        run_start = context["dag_run"].start_date
        hook = PostgresHook(postgres_conn_id="dwh")
        total, changed = hook.get_first(
            """
            SELECT count(*), count(*) FILTER (WHERE updated_at >= %s)
            FROM ods.weather_daily WHERE batch_id = %s
            """,
            parameters=(run_start, batch_id),
        )
        hook.run(
            "INSERT INTO meta.load_log (batch_id, run_id, stage, rows_count) VALUES (%s, %s, 'ods', %s)",
            parameters=(batch_id, context["run_id"], changed),
        )
        log.info("ODS, пакет %s: строк в пакете %d, вставлено/обновлено в этом запуске %d", batch_id, total, changed)

    @task.bash
    def dbt_run_mart():
        # витрина сама находит месяцы, которые поменялись в ODS, и пересчитывает только их
        return f"{DBT} run {DBT_ARGS} --select weather_city_month"

    @task.bash(retries=0)
    def dbt_test_mart():
        # сюда попадает и сверка витрины с ODS, потому что она ссылается на витрину
        return f"{DBT} test {DBT_ARGS} --select weather_city_month"

    @task
    def log_mart(batch_id):
        context = get_current_context()
        run_start = context["dag_run"].start_date
        hook = PostgresHook(postgres_conn_id="dwh")
        total, rebuilt = hook.get_first(
            "SELECT count(*), count(*) FILTER (WHERE built_at >= %s) FROM mart.weather_city_month",
            parameters=(run_start,),
        )
        hook.run(
            "INSERT INTO meta.load_log (batch_id, run_id, stage, rows_count) VALUES (%s, %s, 'mart', %s)",
            parameters=(batch_id, context["run_id"], rebuilt),
        )
        log.info("Витрина: всего строк %d, пересчитано в этом запуске %d", total, rebuilt)

    batch_id = get_batch_id()
    extracted = extract_to_stg(batch_id)
    seeded = dbt_seed()
    stg_view = dbt_run_stg()
    ods_tested = dbt_test_ods()
    dim_city = dbt_build_dim_city()
    [extracted, seeded] >> stg_view >> dbt_test_stg() >> dbt_run_ods(batch_id) >> ods_tested >> log_ods(batch_id)
    seeded >> dbt_snapshot_cities() >> dim_city
    # витрине нужны и свежий ODS, и актуальные названия городов из dim_city
    [ods_tested, dim_city] >> dbt_run_mart() >> dbt_test_mart() >> log_mart(batch_id)


weather_pipeline()
