# ДЗ-2. Слои хранилища и оркестрация пайплайна в Apache Airflow

Пайплайн из ДЗ-1 (Open-Meteo API -> Postgres) я перенесла в Apache Airflow: разбила его на задачи, разложила данные по слоям STG и ODS, сделала инкрементальную загрузку по месячным пакетам, проверки качества и SCD2-историю справочника городов. Преобразования внутри хранилища выполняет dbt, его запускает DAG.

**Точка входа ДЗ-2:** папка `hw-2/` этого репозитория. DAG - [`dags/weather_pipeline.py`](dags/weather_pipeline.py).

## Содержание

1. [Связь с ДЗ-1](#1-связь-с-дз-1)
2. [Источник данных](#2-источник-данных)
3. [Архитектура и слои](#3-архитектура-и-слои)
4. [DAG](#4-dag)
5. [Инкрементальная загрузка](#5-инкрементальная-загрузка)
6. [Повторный запуск](#6-повторный-запуск)
7. [Проверки качества](#7-проверки-качества)
8. [Дополнительно: dbt](#8-дополнительно-dbt)
9. [Дополнительно: SCD2](#9-дополнительно-scd2)
10. [Как запустить](#10-как-запустить)
11. [Как прочитать результат каждого слоя](#11-как-прочитать-результат-каждого-слоя)
12. [Evidence](#12-evidence)
13. [Структура папки](#13-структура-папки)

## 1. Связь с ДЗ-1

Решение ДЗ-1: [`hw-1/`](../hw-1) - разовый Jupyter-ноутбук, который выгружал погоду за 2020-2024 годы в одну таблицу Postgres.

Источник и города я оставила те же, а изменила вот что:

| Было в ДЗ-1 | Стало в ДЗ-2 |
| :--- | :--- |
| Ноутбук, запуск вручную | DAG Airflow из 10 задач с зависимостями и повторами |
| Одна таблица | Слои STG (сырой JSON) и ODS (типизированные данные) + история городов |
| Вся выгрузка за раз | Пакеты по месяцам (2024 год), инкремент по хешу строк |
| Города в коде ноутбука | Справочник `dbt/seeds/cities.csv`, у каждого города свой часовой пояс |
| Преобразования в pandas | Преобразования в SQL через dbt |

## 2. Источник данных

**Open-Meteo Historical Weather API** (REST, без ключа).

- Документация: https://open-meteo.com/en/docs/historical-weather-api
- Endpoint: `GET https://archive-api.open-meteo.com/v1/archive`
- Параметры одного запроса: координаты города, `start_date` / `end_date` (границы месяца), `daily=temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max`, `timezone` города.

Один запрос = один город за один месяц. Пакет месяца - 5 запросов (5 городов), около 150 строк «город x день».

**Как зафиксирован вход.** Ответ API сохраняется в STG целиком (`payload`) вместе с точным URL запроса (`request_url`) и `batch_id`. Поэтому всегда видно, на каких именно данных был построен результат. Пример сохранённого входа: [`sample_data/stg_2024-01_Moscow.json`](sample_data/stg_2024-01_Moscow.json).

## 3. Архитектура и слои

```mermaid
flowchart LR
    API[Open-Meteo API] -->|extract_to_stg<br/>город x месяц| RAW[(stg.weather_raw<br/>JSONB)]
    CSV[cities.csv] -->|dbt seed| CIT[(stg.cities)]
    RAW -->|dbt view| V[stg.stg_weather_daily<br/>город x день, типы, row_hash]
    V -->|dbt incremental<br/>по batch_id + сравнение хеша| ODS[(ods.weather_daily)]
    CIT -->|dbt snapshot| SNAP[(snapshots.cities_history<br/>SCD2)]
    SNAP -->|dbt view| DIM[ods.dim_city<br/>valid_from / valid_to / is_current]
    LOG[(meta.load_log)]
    RAW -.журнал.-> LOG
    ODS -.журнал.-> LOG
```

Хранилище - отдельный Postgres (`dwh`, порт 5433), не тот, что использует сам Airflow. Слои лежат в разных схемах одной базы.

### Слой STG - исходные данные «как пришли»

**`stg.weather_raw`** (таблица, создаётся в [`sql/init_dwh.sql`](sql/init_dwh.sql))

| Поле | Тип | Описание |
| :--- | :--- | :--- |
| `batch_id` | VARCHAR(7) | месяц пакета, `YYYY-MM` |
| `city` | VARCHAR(50) | город |
| `period_start`, `period_end` | DATE | границы запрошенного месяца |
| `request_url` | TEXT | точный URL запроса к API |
| `payload` | JSONB | ответ API без изменений |
| `loaded_at` | TIMESTAMPTZ | время записи |

- **Назначение:** сохранить вход без потерь, чтобы любой пакет можно было переобработать без обращения к API.
- **Ключ:** `(batch_id, city)`.
- **Гранулярность:** город x месяц.
- **Обновление:** пакет перезаписывается целиком (`DELETE` + `INSERT` по `batch_id` в одной транзакции). Повтор месяца заменяет его, а не добавляет копию.

**`stg.stg_weather_daily`** (dbt view) - разворачивает массивы JSON в строки, приводит типы и считает `row_hash = md5(метрики)`. Гранулярность: город x день. Это view, поэтому она всегда отражает текущее содержимое `weather_raw` и не хранит копию данных.

**`stg.cities`** (dbt seed) - справочник городов из [`dbt/seeds/cities.csv`](dbt/seeds/cities.csv): `city`, `city_ru`, `latitude`, `longitude`, `timezone`. Тот же файл задаёт список городов для выгрузки из API. Обновляется при каждом запуске (`dbt seed` перезаливает файл целиком).

### Слой ODS - очищенные типизированные данные

**`ods.weather_daily`** (dbt incremental, [`dbt/models/ods/weather_daily.sql`](dbt/models/ods/weather_daily.sql))

| Поле | Тип | Описание |
| :--- | :--- | :--- |
| `city` | VARCHAR | город |
| `date` | DATE | дата |
| `temp_max`, `temp_min` | NUMERIC(4,1) | макс./мин. температура, °C |
| `precipitation` | NUMERIC(5,1) | осадки, мм |
| `wind_speed_max` | NUMERIC(5,1) | макс. скорость ветра, км/ч |
| `row_hash` | TEXT | md5 от метрик, нужен для поиска изменений |
| `batch_id` | VARCHAR | пакет, из которого пришла текущая версия строки |
| `first_loaded_at` | TIMESTAMPTZ | когда строка появилась впервые |
| `updated_at` | TIMESTAMPTZ | когда строка последний раз менялась |

- **Назначение:** чистые данные для дальнейших витрин (ДЗ-3).
- **Ключ:** `(city, date)`, уникальность проверяется тестом.
- **Гранулярность:** город x день.
- **Обновление:** инкрементально, см. [раздел 5](#5-инкрементальная-загрузка).

**`ods.dim_city`** - SCD2-история городов, см. [раздел 9](#9-дополнительно-scd2).

### Служебная схема META

**`meta.load_log`** - журнал загрузок: `batch_id`, `run_id` Airflow, этап (`stg` / `ods`), число строк (для `ods` - сколько строк вставлено или обновлено в этом запуске), время.

## 4. DAG

![Graph DAG](evidence/03_repeat_graph.png)

```
get_batch_id -> extract_to_stg -> dbt_run_stg -> dbt_test_stg -> dbt_run_ods -> dbt_test_ods -> log_ods
dbt_seed -> dbt_run_stg
dbt_seed -> dbt_snapshot_cities -> dbt_build_dim_city
```

| Задача | Что делает |
| :--- | :--- |
| `get_batch_id` | определяет месяц пакета: параметр `batch_month` или начало интервала запуска |
| `extract_to_stg` | 5 запросов к API -> перезапись пакета в `stg.weather_raw`, запись в журнал |
| `dbt_seed` | загружает `cities.csv` в `stg.cities` |
| `dbt_run_stg` | собирает view `stg.stg_weather_daily` |
| `dbt_test_stg` | проверки качества входа; при ошибке ODS не обновляется |
| `dbt_run_ods` | инкрементальное обновление `ods.weather_daily` по текущему пакету |
| `dbt_test_ods` | проверки результата: уникальность ключа, заполненность |
| `log_ods` | считает вставленные/обновлённые строки и пишет в журнал |
| `dbt_snapshot_cities` | SCD2-snapshot справочника городов |
| `dbt_build_dim_city` | собирает `ods.dim_city` и проверяет корректность истории |

Настройки DAG:
- `schedule="@monthly"`, `start_date=2024-01-01`, `end_date=2024-12-31`, `catchup=False`: месяцы я запускаю вручную, чтобы демонстрация пакетов была управляемой. Если включить `catchup=True`, Airflow сам пройдёт по всем месяцам 2024 года, по одному запуску на месяц (`max_active_runs=1`).
- `retries=2` с паузой в минуту: например, при временной ошибке API. У задач с тестами `retries=0`, потому что повтор проверки на тех же данных даст тот же результат.
- Параметры запуска:
  - `batch_month` (`YYYY-MM`) - какой месяц обработать;
  - `inject_error` (bool) - намеренно испортить один день, чтобы показать срабатывание проверок.

Подключение к хранилищу - Airflow Connection `dwh`. Оно задаётся переменной окружения `AIRFLOW_CONN_DWH` в `docker-compose.yml`, а логин и пароль берутся из `.env`. dbt читает те же значения из переменных окружения ([`dbt/profiles.yml`](dbt/profiles.yml)).

## 5. Инкрементальная загрузка

Стратегия различается по слоям:

| Слой | Стратегия |
| :--- | :--- |
| STG | накопление пакетов; пакет с тем же `batch_id` перезаписывается целиком |
| ODS | инкремент: обрабатывается только текущий пакет, применяются только новые и изменённые строки |

**Где реализован инкремент:** модель [`weather_daily.sql`](dbt/models/ods/weather_daily.sql), `materialized='incremental'`, `unique_key=['city', 'date']`, `incremental_strategy='delete+insert'`.

- **Ключ:** `(city, date)`.
- **Граница отбора:** `batch_id`, то есть месяц. Он передаётся в dbt через `--vars '{"batch_id": "2024-02"}'`, и модель берёт из STG только этот пакет.
- **Применение изменений:** строки пакета соединяются с текущим ODS по ключу и сравниваются по `row_hash`:
  - ключа нет в ODS -> строка вставляется;
  - хеш отличается -> строка заменяется, `updated_at` обновляется, `first_loaded_at` сохраняется;
  - хеш совпадает -> строка не трогается.

  Поэтому повтор того же пакета ничего не меняет, а пересчитанные источником значения обновляются точечно.
- **Хранение прогресса:**
  - история запусков Airflow (какие месяцы обработаны и с каким результатом);
  - таблица `meta.load_log` (сколько строк и в каком запуске);
  - поля `batch_id` / `updated_at` в самой ODS.
- **Начальная загрузка:** при первом запуске dbt создаёт таблицу ODS из текущего пакета. Пересобрать ODS с нуля из всего STG можно командой `dbt run --select weather_daily --full-refresh` без `batch_id`.
- **Обновления и опоздавшие данные:** Open-Meteo уточняет свежие данные (сначала они предварительные). Чтобы подтянуть исправления, достаточно повторить нужный месяц: обновятся только изменившиеся дни. Если данные за день пришли позже, при повторе месяца они просто вставятся.
- **Удаления:** для архива погоды неприменимы, прошедший день из истории не исчезает. Если API вдруг перестанет возвращать какой-то день, строка в ODS останется: я считаю это безопаснее, чем удалять историю из-за сбоя источника.

Демонстрация (подробности в [evidence](#12-evidence)):

| Запуск | Пакет | Вставлено/обновлено в ODS | Всего в ODS |
| :--- | :--- | ---: | ---: |
| `01_batch_2024-01` | 2024-01 | 155 | 155 |
| `02_batch_2024-02` | 2024-02 | 145 | 300 |
| `03_repeat_2024-02` | 2024-02, **повтор** | **0** | 300 |
| `05_fixed_2024-03` | 2024-03 | 155 | 455 |
| `07_update_2024-02` | 2024-02, одна строка в ODS заранее испорчена | **1** | 455 |

В шаге 07 я вручную изменила одну строку в ODS (Москва, 2024-02-10: `temp_max` на 10 градусов больше, `row_hash = 'stale'`), как будто там лежит устаревшая версия. Повтор пакета нашёл расхождение по хешу и заменил ровно эту строку значением из источника (`-7.0` -> `-17.0`). Файлы: `07_before_stale_row.txt`, `07_after_stale_row.txt`.

## 6. Повторный запуск

Параметры: DAG `weather_pipeline`, conf `{"batch_month": "2024-02"}`, вход - пакет `batch_id = 2024-02` (5 ответов API в `stg.weather_raw`).

| Показатель | После 1-го запуска (`02_batch_2024-02`) | После повтора (`03_repeat_2024-02`) |
| :--- | ---: | ---: |
| Строк в `stg.weather_raw` за 2024-02 | 5 | 5 |
| Строк в ODS за 2024-02 | 145 | 145 |
| Уникальных `(city, date)` за 2024-02 | 145 | 145 |
| Всего строк в ODS / дублей | 300 / 0 | 300 / 0 |
| Вставлено/обновлено в этом запуске | 145 | 0 (`INSERT 0 0`) |
| Версий городов в SCD2 | 5 | 5 (`INSERT 0 0` в snapshot) |

Проверочные запросы лежат в [`sql/checks.sql`](sql/checks.sql), их вывод после каждого запуска - в конце файлов `evidence/0*.txt`.

## 7. Проверки качества

Проверки написаны как dbt-тесты и выполняются в каждом запуске DAG. Тест - это SQL-запрос, который ищет **плохие** строки: если нашлась хотя бы одна, dbt завершается с ошибкой и задача Airflow получает статус `failed`.

| Проверка | Слой | Уровень | Что ловит |
| :--- | :--- | :--- | :--- |
| `not_null` (city, date, temp_max, temp_min) | STG | error | пустые значения в ответе API |
| `relationships` city -> `cities` | STG | error | город, которого нет в справочнике |
| [`stg_key_unique`](dbt/tests/stg_key_unique.sql) | STG | error | несколько строк на один город и день |
| [`stg_temp_min_le_max`](dbt/tests/stg_temp_min_le_max.sql) | STG | error | минимальная температура больше максимальной |
| [`stg_values_in_range`](dbt/tests/stg_values_in_range.sql) | STG | error | температура вне -60...50 °C, отрицательные осадки или ветер |
| [`stg_extreme_wind`](dbt/tests/stg_extreme_wind.sql) | STG | **warn** | ветер > 100 км/ч: подозрительно, но возможно, поэтому только предупреждение |
| `not_null` + [`ods_key_unique`](dbt/tests/ods_key_unique.sql) | ODS | error | итоговая таблица: уникальный ключ и заполненные поля |
| [`dim_city_one_current`](dbt/tests/dim_city_one_current.sql), [`dim_city_no_overlap`](dbt/tests/dim_city_no_overlap.sql), `unique` version_id | ODS | error | корректность SCD2-истории |

Проверки входа стоят **до** загрузки в ODS: если `dbt_test_stg` падает, `dbt_run_ods` не запускается (`upstream_failed`), и плохие данные не попадают в ODS. Карантин я не делала: при критической ошибке весь пакет останавливается, а исправленный пакет загружается повторным запуском.

**Успешная проверка:** любой успешный запуск, например `03_repeat_2024-02`: `PASS=9` на STG, `PASS=4` на ODS, `PASS=6` на `dim_city`.

**Обнаружение нарушения:** запуск `04_quality_fail_2024-03` с `{"batch_month": "2024-03", "inject_error": true}`. Задача `extract_to_stg` специально делает `temp_min` больше `temp_max` у Москвы за 2024-03-01:

```
8 of 9 FAIL 1 stg_temp_min_le_max ......... [FAIL 1 in 0.03s]
  Got 1 result, configured to fail if != 0
Done. PASS=8 WARN=0 ERROR=1 SKIP=0 TOTAL=9
```

Итог: `dbt_test_stg` - **failed**, `dbt_run_ods` / `dbt_test_ods` / `log_ods` - **upstream_failed**, DAG run - **failed**, мартовских данных в ODS нет. Следующий обычный запуск марта (`05_fixed_2024-03`) перезаписал пакет корректными данными и прошёл все проверки.

![Проверка качества упала](evidence/04_quality_fail_graph.png)

## 8. Дополнительно: dbt

dbt-проект лежит в [`dbt/`](dbt). dbt установлен в образ Airflow в отдельное виртуальное окружение ([`Dockerfile`](Dockerfile), [`requirements.txt`](requirements.txt)), чтобы его зависимости не конфликтовали с Airflow. Каждая dbt-команда - отдельная задача DAG (`@task.bash`).

| Объект | Тип | Материализация | Зависит от |
| :--- | :--- | :--- | :--- |
| `stg.weather_raw` | source | - (таблица из `init_dwh.sql`) | - |
| `cities` | seed | таблица `stg.cities` | `cities.csv` |
| `stg_weather_daily` | model | **view**: лёгкое преобразование, копия данных не нужна | `source('stg', 'weather_raw')` |
| `weather_daily` | model | **incremental**: обновляется только по текущему пакету | `ref('stg_weather_daily')` |
| `cities_history` | snapshot | таблица SCD2 | `ref('cities')` |
| `dim_city` | model | **view** над snapshot | `ref('cities_history')` |

Макрос [`generate_schema_name`](dbt/macros/generate_schema_name.sql) переопределён, чтобы модели попадали ровно в схемы `stg` / `ods` / `snapshots`, а не в `public_stg` и т. п.

## 9. Дополнительно: SCD2

**Сущность:** город. **Бизнес-ключ:** `city`. **Отслеживаемые атрибуты:** `city_ru`, `latitude`, `longitude`, `timezone`.

Реализация - `dbt snapshot` со стратегией `check` ([`dbt/snapshots/cities_history.yml`](dbt/snapshots/cities_history.yml)): на каждом запуске dbt сравнивает атрибуты из `stg.cities` с актуальной версией.
- Если хоть один атрибут изменился, текущая версия закрывается, и создаётся новая.
- Если ничего не изменилось, ничего не происходит.

Представление `ods.dim_city`:

| Поле | Описание |
| :--- | :--- |
| `city` | бизнес-ключ |
| `city_ru`, `latitude`, `longitude`, `timezone` | атрибуты версии |
| `valid_from` | начало действия версии |
| `valid_to` | конец действия; у актуальной версии `9999-12-31` |
| `is_current` | признак актуальной версии |
| `version_id` | уникальный id версии |

- **Какое время задаёт границы:** у справочника нет собственной даты изменения, поэтому граница версии - время запуска snapshot, то есть момент, когда хранилище узнало об изменении (системное время, а не бизнес-время).
- **Удаления:** `hard_deletes: invalidate`. Если город убрать из `cities.csv`, его последняя версия закроется (`valid_to` = время запуска), и актуальной версии у него не останется.
- **Гарантии:** у каждого города не больше одной актуальной версии, интервалы версий не пересекаются. Это проверяют тесты `dim_city_one_current` и `dim_city_no_overlap` при каждом запуске.

**Демонстрация** (история Казани после всех запусков):

| Запуск | Что сделала | Snapshot |
| :--- | :--- | :--- |
| `01`...`05` | справочник без изменений, в том числе повторы | `INSERT 0 0`, по 1 версии на город |
| `06_scd2_kazan_2024-02` | уточнила координаты Казани: `55.79, 49.12` -> `55.80, 49.11` | `INSERT 0 1`: старая версия закрыта, новая актуальна |
| `07_update_2024-02` | вернула исходные координаты | `INSERT 0 1`: возврат к старому значению - тоже изменение, появилась третья версия |

```
 city  | latitude | longitude |  valid_from  |   valid_to   | is_current
-------+----------+-----------+--------------+--------------+-----------
 Kazan |    55.79 |     49.12 | 18:59:26     | 19:02:33     | f
 Kazan |    55.80 |     49.11 | 19:02:33     | 19:03:02     | f
 Kazan |    55.79 |     49.12 | 19:03:02     | 9999-12-31   | t
```

Интервалы стыкуются без зазоров и пересечений, актуальная версия одна. Погода по Казани в ODS после смены координат не изменилась: сдвиг на 0.01° попадает в ту же ячейку сетки погодной модели, и API вернул те же значения.

## 10. Как запустить

Нужны Docker и Docker Compose. Порты: 8081 (Airflow UI), 5433 (хранилище); их можно поменять в `.env`.

```bash
git clone https://github.com/kikoshechko/HSE_DE.git
cd HSE_DE/hw-2

# 1. переменные окружения (на Linux ещё: echo "AIRFLOW_UID=$(id -u)" >> .env)
cp .env.example .env

# 2. сборка образа Airflow с dbt и запуск всего стека
docker compose up -d --build
docker compose ps          # airflow-apiserver и dwh должны быть healthy

# 3. включить DAG
docker compose exec airflow-scheduler airflow dags unpause weather_pipeline

# 4. запустить пакеты: первый, второй и повтор второго
docker compose exec airflow-scheduler airflow dags trigger weather_pipeline -r 01_batch_2024-01  -c '{"batch_month": "2024-01"}'
docker compose exec airflow-scheduler airflow dags trigger weather_pipeline -r 02_batch_2024-02  -c '{"batch_month": "2024-02"}'
docker compose exec airflow-scheduler airflow dags trigger weather_pipeline -r 03_repeat_2024-02 -c '{"batch_month": "2024-02"}'

# 5. демонстрация проверки качества (запуск должен упасть на dbt_test_stg)
docker compose exec airflow-scheduler airflow dags trigger weather_pipeline -r 04_quality_fail_2024-03 -c '{"batch_month": "2024-03", "inject_error": true}'
```

Запускайте следующий пакет, когда предыдущий закончился (`max_active_runs=1`, лишние запуски встанут в очередь). Ход выполнения видно в UI: http://localhost:8081 -> `weather_pipeline`. Вход в UI без пароля: для локального запуска включён `SIMPLE_AUTH_MANAGER_ALL_ADMINS`.

Демонстрация SCD2: поменять координаты любого города в `dbt/seeds/cities.csv` и запустить любой пакет ещё раз.

Остановить: `docker compose down`. Удалить вместе с данными: `docker compose down -v`.

## 11. Как прочитать результат каждого слоя

```bash
# все проверки сразу (тот же вывод, что в evidence)
docker compose exec -T dwh psql -U dwh_user -d weather_dwh < sql/checks.sql

# STG: пакеты и число дней в них
docker compose exec dwh psql -U dwh_user -d weather_dwh -c \
  "SELECT batch_id, city, jsonb_array_length(payload->'daily'->'time') AS days FROM stg.weather_raw ORDER BY 1, 2;"

# ODS: число строк и уникальность ключа
docker compose exec dwh psql -U dwh_user -d weather_dwh -c \
  "SELECT count(*), count(DISTINCT (city, date)) FROM ods.weather_daily;"

# SCD2: история городов
docker compose exec dwh psql -U dwh_user -d weather_dwh -c \
  "SELECT * FROM ods.dim_city ORDER BY city, valid_from;"

# журнал загрузок
docker compose exec dwh psql -U dwh_user -d weather_dwh -c "SELECT * FROM meta.load_log ORDER BY id;"
```

## 12. Evidence

Все файлы - в [`evidence/`](evidence). В каждом `.txt`: conf запуска, `run_id`, статусы всех задач, логи ключевых задач и вывод [`sql/checks.sql`](sql/checks.sql) после запуска.

| Файл | Сценарий | Статус |
| :--- | :--- | :--- |
| [`01_batch_2024-01.txt`](evidence/01_batch_2024-01.txt) | первый пакет | success |
| [`02_batch_2024-02.txt`](evidence/02_batch_2024-02.txt) | второй пакет | success |
| [`03_repeat_2024-02.txt`](evidence/03_repeat_2024-02.txt) | повтор второго пакета, 0 изменений | success |
| [`04_quality_fail_2024-03.txt`](evidence/04_quality_fail_2024-03.txt) | `inject_error`, проверка ловит нарушение | **failed** |
| [`05_fixed_2024-03.txt`](evidence/05_fixed_2024-03.txt) | тот же месяц без ошибки | success |
| [`06_scd2_kazan_2024-02.txt`](evidence/06_scd2_kazan_2024-02.txt) | смена координат Казани, новая версия SCD2 | success |
| [`07_update_2024-02.txt`](evidence/07_update_2024-02.txt) + `07_before/after_stale_row.txt` | обновление изменённой строки | success |
| `00_runs_overview.png` | все запуски DAG в UI | - |
| `03_repeat_graph.png`, `03_repeat_tasks_*.png` | Graph и задачи успешного повтора | - |
| `04_quality_fail_graph.png`, `04_quality_fail_gantt.png`, `04_quality_fail_tasks.png` | Graph, Gantt и задачи упавшего запуска | - |

## 13. Структура папки

```
hw-2/
├── README.md
├── .env.example
├── .gitignore
├── docker-compose.yml        # Airflow (api-server, scheduler, dag-processor) + 2 Postgres
├── Dockerfile                # образ Airflow 3.4.0 + dbt в отдельном venv
├── requirements.txt          # версии dbt
├── dags/
│   └── weather_pipeline.py
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml          # подключение через переменные окружения
│   ├── seeds/cities.csv
│   ├── models/staging/       # source + stg_weather_daily
│   ├── models/ods/           # weather_daily (incremental), dim_city
│   ├── snapshots/            # cities_history (SCD2)
│   ├── tests/                # singular-тесты качества
│   └── macros/
├── sql/
│   ├── init_dwh.sql          # схемы stg/ods/snapshots/meta и таблицы STG/META
│   └── checks.sql            # проверочные запросы по слоям
├── sample_data/              # пример сохранённого ответа API
├── evidence/                 # логи, результаты запросов, скриншоты
└── logs/                     # логи Airflow (в git не попадают)
```
