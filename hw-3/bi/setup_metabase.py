"""
Собираю дашборд в Metabase через его API, чтобы его можно было воссоздать одной командой.

Запуск из папки hw-3 (нужен только Python 3, внешние библиотеки не нужны):
    python3 bi/setup_metabase.py

Что делает скрипт:
1. при первом запуске создаёт админа Metabase (логин и пароль из .env)
2. подключает базу weather_dwh
3. создаёт карточки на SQL к витрине mart.weather_city_month
4. собирает из них дашборд с фильтрами "Город" и "Сезон"
Повторный запуск пересоздаёт карточки и дашборд, дублей не будет.
"""

import json
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ENV_FILE = Path(__file__).resolve().parent.parent / ".env"
DASHBOARD_NAME = "Погода 2024: города и сезоны"
CARD_PREFIX = "[hw3] "


def read_env():
    env = {}
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            env[key] = value
    return env


def read_cities():
    import csv
    path = Path(__file__).resolve().parent.parent / "dbt" / "seeds" / "cities.csv"
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


ENV = read_env()
MB_URL = f"http://localhost:{ENV.get('METABASE_PORT', '3000')}"
SESSION = None


def api(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(MB_URL + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if SESSION:
        req.add_header("X-Metabase-Session", SESSION)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            text = resp.read().decode()
            return json.loads(text) if text else None
    except urllib.error.HTTPError as e:
        raise SystemExit(f"Metabase ответил {e.code} на {method} {path}: {e.read().decode()[:500]}")


def login():
    global SESSION
    props = api("GET", "/api/session/properties")
    if props.get("setup-token") and not props.get("has-user-setup"):
        print("Metabase запущен впервые, создаю админа")
        res = api("POST", "/api/setup", {
            "token": props["setup-token"],
            "user": {
                "email": ENV["MB_ADMIN_EMAIL"],
                "password": ENV["MB_ADMIN_PASSWORD"],
                "first_name": "Admin",
                "last_name": "HW3",
                "site_name": "HW3 weather",
            },
            "prefs": {"site_name": "HW3 weather", "allow_tracking": False},
        })
    else:
        res = api("POST", "/api/session", {
            "username": ENV["MB_ADMIN_EMAIL"],
            "password": ENV["MB_ADMIN_PASSWORD"],
        })
    SESSION = res["id"]


def get_database():
    for db in api("GET", "/api/database")["data"]:
        if db["name"] == "weather_dwh":
            return db["id"]
    print("Подключаю базу weather_dwh")
    # внутри docker-сети база доступна по имени сервиса dwh и порту 5432
    db = api("POST", "/api/database", {
        "engine": "postgres",
        "name": "weather_dwh",
        "details": {
            "host": "dwh",
            "port": 5432,
            "dbname": ENV["DWH_DB"],
            "user": ENV["DWH_USER"],
            "password": ENV["DWH_PASSWORD"],
            "ssl": False,
        },
    })
    return db["id"]


def wait_for_mart(db_id):
    api("POST", f"/api/database/{db_id}/sync_schema")
    for _ in range(30):
        tables = api("GET", f"/api/database/{db_id}/metadata").get("tables", [])
        if any(t["schema"] == "mart" and t["name"] == "weather_city_month" for t in tables):
            return
        time.sleep(2)
    raise SystemExit("Metabase не видит mart.weather_city_month, проверь, что витрина построена")


def remove_old():
    for card in api("GET", "/api/card"):
        if card["name"].startswith(CARD_PREFIX) and not card.get("archived"):
            api("PUT", f"/api/card/{card['id']}", {"archived": True})
    for dash in api("GET", "/api/dashboard"):
        if dash["name"] == DASHBOARD_NAME and not dash.get("archived"):
            api("PUT", f"/api/dashboard/{dash['id']}", {"archived": True})


# фильтры дашборда превращаются в переменные {{city}} и {{season}} в SQL каждой карточки
FILTERS = """
where 1 = 1
  [[and city_ru = {{city}}]]
  [[and season = {{season}}]]
"""

TEMPLATE_TAGS = {
    "city": {"id": str(uuid.uuid4()), "name": "city", "display-name": "Город", "type": "text"},
    "season": {"id": str(uuid.uuid4()), "name": "season", "display-name": "Сезон", "type": "text"},
}

CARDS = [
    {
        "name": "Средняя температура, °C",
        "description": "Сумма дневных средних температур / число дней. Не среднее из месячных средних.",
        "display": "scalar",
        "sql": "select round(sum(temp_sum) / sum(days_count), 1) as avg_temp_c\nfrom mart.weather_city_month" + FILTERS,
        "settings": {},
        "size": (6, 3),
    },
    {
        "name": "Доля морозных дней, %",
        "description": "Морозные дни (минимум ниже 0) / все дни выбранных городов и месяцев x 100.",
        "display": "scalar",
        "sql": "select round(100.0 * sum(frost_days) / sum(days_count), 1) as frost_share_pct\nfrom mart.weather_city_month" + FILTERS,
        "settings": {},
        "size": (6, 3),
    },
    {
        "name": "Осадки на город, мм",
        "description": "Сумма осадков за выбранные месяцы / число выбранных городов.",
        "display": "scalar",
        "sql": "select round(sum(precipitation_sum) / count(distinct city), 1) as precip_per_city_mm\nfrom mart.weather_city_month" + FILTERS,
        "settings": {},
        "size": (6, 3),
    },
    {
        "name": "Максимальный ветер, км/ч",
        "description": "Самый сильный дневной порыв среди выбранных городов и месяцев.",
        "display": "scalar",
        "sql": "select max(wind_max) as wind_max_kmh\nfrom mart.weather_city_month" + FILTERS,
        "settings": {},
        "size": (6, 3),
    },
    {
        "name": "Средняя температура по месяцам, °C",
        "description": "Динамика: средняя температура месяца по каждому городу.",
        "display": "line",
        "sql": "select month, city_ru, temp_avg\nfrom mart.weather_city_month" + FILTERS + "order by month, city_ru",
        "settings": {
            "graph.dimensions": ["month", "city_ru"],
            "graph.metrics": ["temp_avg"],
            "graph.x_axis.title_text": "Месяц",
            "graph.y_axis.title_text": "°C",
        },
        "size": (24, 7),
    },
    {
        "name": "Морозные и дождливые дни по городам, дней",
        "description": "Сравнение городов: сколько дней с минимумом ниже 0 и с осадками от 1 мм.",
        "display": "bar",
        "sql": "select city_ru, sum(frost_days) as frost_days, sum(rainy_days) as rainy_days\nfrom mart.weather_city_month"
               + FILTERS + "group by city_ru\norder by frost_days desc",
        "settings": {
            "graph.dimensions": ["city_ru"],
            "graph.metrics": ["frost_days", "rainy_days"],
            "graph.x_axis.title_text": "Город",
            "graph.y_axis.title_text": "дней",
        },
        "size": (12, 7),
    },
    {
        "name": "Осадки по сезонам, мм",
        "description": "Сумма осадков по сезонам для каждого города.",
        "display": "bar",
        "sql": "select season, city_ru, sum(precipitation_sum) as precipitation_mm\nfrom mart.weather_city_month"
               + FILTERS + "group by season, city_ru\norder by season, city_ru",
        "settings": {
            "graph.dimensions": ["season", "city_ru"],
            "graph.metrics": ["precipitation_mm"],
            "graph.x_axis.title_text": "Сезон",
            "graph.y_axis.title_text": "мм",
        },
        "size": (12, 7),
    },
    {
        "name": "Детальная таблица витрины",
        "description": "Строки витрины: один город за один месяц.",
        "display": "table",
        "sql": "select city_ru as \"Город\", month as \"Месяц\", season as \"Сезон\", days_count as \"Дней\",\n"
               "       temp_avg as \"t ср., °C\", temp_min as \"t мин, °C\", temp_max as \"t макс, °C\",\n"
               "       precipitation_sum as \"Осадки, мм\", rainy_days as \"Дождливых дней\",\n"
               "       frost_days as \"Морозных дней\", wind_max as \"Ветер макс, км/ч\"\n"
               "from mart.weather_city_month" + FILTERS + "order by city_ru, month",
        "settings": {},
        "size": (24, 9),
    },
]


def create_cards(db_id):
    created = []
    for c in CARDS:
        card = api("POST", "/api/card", {
            "name": CARD_PREFIX + c["name"],
            "description": c["description"],
            "display": c["display"],
            "visualization_settings": {**c["settings"], "card.title": c["name"]},
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {"query": c["sql"], "template-tags": TEMPLATE_TAGS},
            },
        })
        created.append((card["id"], c["size"]))
        print("Карточка:", c["name"])
    return created


def create_dashboard(cards):
    # списки значений для выпадающих фильтров
    cities = [r["city_ru"] for r in read_cities()]
    seasons = ["зима", "весна", "лето", "осень"]
    params = [
        {"id": "city", "name": "Город", "slug": "city", "type": "string/=", "sectionId": "string",
         "values_source_type": "static-list", "values_source_config": {"values": cities}},
        {"id": "season", "name": "Сезон", "slug": "season", "type": "string/=", "sectionId": "string",
         "values_source_type": "static-list", "values_source_config": {"values": seasons}},
    ]
    dash = api("POST", "/api/dashboard", {
        "name": DASHBOARD_NAME,
        "description": "Витрина mart.weather_city_month: погода по городам и месяцам 2024 года.",
        "parameters": params,
    })

    # раскладываю карточки по сетке шириной 24 слева направо
    dashcards, row, col, row_height = [], 0, 0, 0
    for i, (card_id, (w, h)) in enumerate(cards):
        if col + w > 24:
            row, col, row_height = row + row_height, 0, 0
        dashcards.append({
            "id": -(i + 1),
            "card_id": card_id,
            "row": row,
            "col": col,
            "size_x": w,
            "size_y": h,
            "parameter_mappings": [
                {"parameter_id": p["id"], "card_id": card_id, "target": ["variable", ["template-tag", p["id"]]]}
                for p in params
            ],
        })
        col += w
        row_height = max(row_height, h)

    api("PUT", f"/api/dashboard/{dash['id']}", {"dashcards": dashcards, "parameters": params})
    return dash["id"]


def main():
    login()
    db_id = get_database()
    wait_for_mart(db_id)
    remove_old()
    cards = create_cards(db_id)
    dash_id = create_dashboard(cards)
    print(f"Готово: {MB_URL}/dashboard/{dash_id}")
    print(f"Логин: {ENV['MB_ADMIN_EMAIL']}, пароль из .env (MB_ADMIN_PASSWORD)")


if __name__ == "__main__":
    main()
