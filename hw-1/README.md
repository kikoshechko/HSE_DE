# ДЗ-1. ETL-пайплайн: Open-Meteo API → Postgres

Разовый ETL-пайплайн: Jupyter Notebook забирает исторические данные о погоде из REST API Open-Meteo, приводит их к нужному виду и загружает в Postgres, поднятый в Docker.

## 1. Источник данных

**Источник:** Open-Meteo Historical Weather API (тип — REST API).

- Документация: https://open-meteo.com/en/docs/historical-weather-api
- Endpoint: `GET https://archive-api.open-meteo.com/v1/archive`
- Ключ API не нужен.

**Что за данные:** дневная погода (максимальная и минимальная температура, сумма осадков, максимальная скорость ветра) за 2020–2024 годы для 5 городов России: Москва, Санкт-Петербург, Казань, Новосибирск, Екатеринбург.

**Объём:** 5 городов × 1827 дней = **9135 строк**.

**Почему выбрала этот источник:** мне хотелось работать с настоящим REST API, а не с готовым файлом. Open-Meteo бесплатный, не требует регистрации и ключей, у него стабильный формат ответа. Данные о погоде понятные и хорошо подходят для дальнейшей аналитики. Да и просто его первым увидела, заинтересовал. 

**Как забираю данные:** отдельный запрос на каждую пару «город + год», всего 25 запросов. Это аналог пагинации: ответы небольшие, и при ошибке повторяется только один запрос, а не вся выгрузка.

Пример запроса:

```
GET https://archive-api.open-meteo.com/v1/archive?latitude=55.75&longitude=37.62&start_date=2025-01-01&end_date=2025-01-02&daily=temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max&timezone=Europe/Moscow
```

Пример ответа:

```json
{
  "latitude": 55.782074,
  "longitude": 37.576374,
  "timezone": "Europe/Moscow",
  "daily_units": {
    "time": "iso8601",
    "temperature_2m_max": "°C",
    "temperature_2m_min": "°C",
    "precipitation_sum": "mm",
    "wind_speed_10m_max": "km/h"
  },
  "daily": {
    "time": ["2025-01-01", "2025-01-02"],
    "temperature_2m_max": [1.7, 3.1],
    "temperature_2m_min": [-6.8, 1.0],
    "precipitation_sum": [3.9, 2.0],
    "wind_speed_10m_max": [19.8, 26.8]
  }
}
```

## 2. Схема данных источника

В блоке `daily` каждое поле — массив, i-й элемент соответствует i-му дню.

| Поле | Тип | Описание |
| :--- | :--- | :--- |
| `time` | string (ISO 8601, `YYYY-MM-DD`) | дата |
| `temperature_2m_max` | float | максимальная температура на высоте 2 м, °C |
| `temperature_2m_min` | float | минимальная температура на высоте 2 м, °C |
| `precipitation_sum` | float | сумма осадков за день, мм |
| `wind_speed_10m_max` | float | максимальная скорость ветра на высоте 10 м, км/ч |

Названия города в ответе нет, его я добавляю сама на этапе Extract.

Пример строки после разворота массивов:

| time | temperature_2m_max | temperature_2m_min | precipitation_sum | wind_speed_10m_max |
| :--- | :--- | :--- | :--- | :--- |
| 2020-01-01 | 1.0 | -4.8 | 0.9 | 29.0 |

## 3. Схема целевой таблицы

Таблица `raw.weather_daily` в Postgres, создаётся в `init/init.sql`.

| Поле | Тип | Описание |
| :--- | :--- | :--- |
| `city` | VARCHAR(50) NOT NULL | город |
| `date` | DATE NOT NULL | дата |
| `temp_max` | NUMERIC(4,1) | макс. температура, °C |
| `temp_min` | NUMERIC(4,1) | мин. температура, °C |
| `precipitation` | NUMERIC(5,1) | осадки, мм |
| `wind_speed_max` | NUMERIC(5,1) | макс. скорость ветра, км/ч |
| `loaded_at` | TIMESTAMP DEFAULT now() | время загрузки |

Первичный ключ — `(city, date)`.

## 4. Архитектура пайплайна

```mermaid
flowchart LR
    A[Open-Meteo Archive API] -->|HTTP GET, город × год| B[Extract<br/>requests + повторы]
    B --> C[Transform<br/>pandas: переименование,<br/>типы, очистка]
    C -->|INSERT ... ON CONFLICT DO NOTHING| D[(Postgres 15<br/>raw.weather_daily)]
```

Этапы в `notebooks/etl.ipynb`:

- **Extract** — 25 запросов к API (5 городов × 5 лет). Для каждого запроса заданы `timeout` и до 3 повторов с паузой; неудачные попытки пишутся в лог.
- **Transform** — переименование колонок, перевод даты в `date`, метрик в числа с округлением до 0.1, удаление пустых строк и дублей по `(city, date)`.
- **Load** — пакетная вставка через `execute_values` в одной транзакции.
- **Проверка** — `SELECT COUNT(*)`, разбивка по городам и первые 5 строк.

**Идемпотентность:** благодаря первичному ключу `(city, date)` и `ON CONFLICT DO NOTHING` повторный запуск не создаёт дублей:

```
1-й запуск: Новых строк вставлено: 9135 (было 0, стало 9135)
2-й запуск: Новых строк вставлено: 0 (было 9135, стало 9135)
```

**Обработка ошибок и логирование:** подключения к Postgres и запросы к API обёрнуты в `try/except` с понятными сообщениями, весь ход работы пишется через модуль `logging`. Параметры подключения читаются из `.env` через `python-dotenv`.

## 5. Как запустить

Нужны Docker (с Docker Compose) и Python 3.10+.

```bash
# 1. Склонировать репозиторий
git clone https://github.com/kikoshechko/HSE_DE.git
cd HSE_DE/hw-1

# 2. Создать .env из шаблона (при желании поменять пароль)
cp .env.example .env

# 3. Поднять Postgres; init.sql создаст схему и таблицу
docker compose up -d
docker compose ps        # статус контейнера должен стать healthy

# 4. Поставить зависимости
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 5. Открыть ноутбук и выполнить все ячейки (Run All)
jupyter notebook notebooks/etl.ipynb

# 6. Проверить результат прямо в базе
docker exec -it hw1_postgres psql -U etl_user -d weather -c "SELECT COUNT(*) FROM raw.weather_daily;"
```

Остановить стек: `docker compose down` (данные останутся в volume `pg_data`), удалить вместе с данными: `docker compose down -v`.

## 6. Результат

Вывод последней ячейки ноутбука:

```
total_rows
      9135

               city  days   date_from     date_to
0             Kazan  1827  2020-01-01  2024-12-31
1            Moscow  1827  2020-01-01  2024-12-31
2       Novosibirsk  1827  2020-01-01  2024-12-31
3  Saint Petersburg  1827  2020-01-01  2024-12-31
4     Yekaterinburg  1827  2020-01-01  2024-12-31

    city        date  temp_max  temp_min  precipitation  wind_speed_max                   loaded_at
0  Kazan  2020-01-01      -0.1      -7.5            4.0            22.3  2026-11-27 08:01:23.982744
1  Kazan  2020-01-02      -5.9      -9.5            0.0            17.7  2026-11-27 08:01:23.982744
2  Kazan  2020-01-03       0.2      -6.8            0.2            25.3  2026-11-27 08:01:23.982744
3  Kazan  2020-01-04       0.2      -2.0            0.2            24.9  2026-11-27 08:01:23.982744
4  Kazan  2020-01-05      -0.1      -1.9            0.7            18.6  2026-11-27 08:01:23.982744
```

## 7. Структура репозитория (как и требовалось, data нет)

```
hw-1/
├── README.md
├── .gitignore
├── .env.example
├── docker-compose.yml
├── init/
│   └── init.sql
├── notebooks/
│   └── etl.ipynb
└── requirements.txt
```

## 8. Что можно улучшить

- Сделать инкрементальную загрузку: брать из базы последнюю загруженную дату и докачивать только новые дни.
- Вынести список городов и период в конфиг или в отдельную таблицу-справочник, а не держать их в коде.
- Использовать `ON CONFLICT DO UPDATE`, чтобы подтягивать исправления, если Open-Meteo пересчитает архивные данные.
- Перенести код из ноутбука в Python-скрипт и запускать его по расписанию (например, Airflow).
- Добавить проверки качества данных: например, `temp_min <= temp_max` и неотрицательные осадки.
