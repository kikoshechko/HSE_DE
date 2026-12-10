"""
Сверяю цифры на дашборде с независимым SQL-запросом к ODS.

Значения KPI беру у самого дашборда через API Metabase (тот же запрос, что делает браузер,
с теми же фильтрами), а контрольные значения считаю по ods.weather_daily напрямую,
мимо витрины. Если хоть одно число не совпало, скрипт падает с кодом 1.

Запуск из папки hw-3 после setup_metabase.py:
    python3 bi/check_bi_vs_sql.py
"""

import subprocess
import sys

import setup_metabase as mb

# какие комбинации фильтров проверяю
SCENARIOS = [
    {},
    {"city": "Казань"},
    {"city": "Москва", "season": "лето"},
]

# контрольный расчёт по дням из ODS, витрину не трогаю
CONTROL_SQL = """
with days as (
    select d.*, c.city_ru,
           case
               when extract(month from d.date) in (12, 1, 2) then 'зима'
               when extract(month from d.date) in (3, 4, 5) then 'весна'
               when extract(month from d.date) in (6, 7, 8) then 'лето'
               else 'осень'
           end as season
    from ods.weather_daily d
    join ods.dim_city c on c.city = d.city and c.is_current
    where d.temp_max is not null and d.temp_min is not null
)
select
    round(avg((temp_max + temp_min) / 2.0), 1),
    round(100.0 * count(*) filter (where temp_min < 0) / count(*), 1),
    round(sum(precipitation) / count(distinct city), 1),
    max(wind_speed_max)
from days
where 1 = 1 {where}
"""

KPI_NAMES = [
    "Средняя температура, °C",
    "Доля морозных дней, %",
    "Осадки на город, мм",
    "Максимальный ветер, км/ч",
]


def control_values(filters):
    where = "".join(f" and {col} = '{val}'" for col, val in
                    (("city_ru", filters.get("city")), ("season", filters.get("season"))) if val)
    sql = CONTROL_SQL.format(where=where)
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "dwh", "psql", "-U", mb.ENV["DWH_USER"], "-d", mb.ENV["DWH_DB"],
         "-At", "-F", "|", "-c", sql],
        capture_output=True, text=True, check=True, cwd=mb.ENV_FILE.parent,
    ).stdout.strip()
    return [float(x) for x in out.split("|")]


def find_dashboard():
    for dash in mb.api("GET", "/api/dashboard"):
        if dash["name"] == mb.DASHBOARD_NAME and not dash.get("archived"):
            return mb.api("GET", f"/api/dashboard/{dash['id']}")
    raise SystemExit("Дашборд не найден, сначала запусти bi/setup_metabase.py")


def bi_value(dash, dashcard, filters):
    params = [
        {"id": key, "type": "string/=", "value": [value], "target": ["variable", ["template-tag", key]]}
        for key, value in filters.items()
    ]
    res = mb.api("POST", f"/api/dashboard/{dash['id']}/dashcard/{dashcard['id']}/card/{dashcard['card_id']}/query",
                 {"parameters": params})
    return float(res["data"]["rows"][0][0])


def main():
    mb.login()
    dash = find_dashboard()
    by_name = {dc["card"]["name"].removeprefix(mb.CARD_PREFIX): dc for dc in dash["dashcards"]}

    errors = 0
    print(f"Дашборд: {mb.MB_URL}/dashboard/{dash['id']}\n")
    print(f"{'фильтры':<28} {'карточка':<28} {'BI':>8} {'SQL':>8}  итог")
    for filters in SCENARIOS:
        expected = control_values(filters)
        label = ", ".join(f"{k}={v}" for k, v in filters.items()) or "без фильтров"
        for name, exp in zip(KPI_NAMES, expected):
            got = bi_value(dash, by_name[name], filters)
            ok = abs(got - exp) < 1e-9
            errors += not ok
            print(f"{label:<28} {name:<28} {got:>8} {exp:>8}  {'OK' if ok else 'РАСХОЖДЕНИЕ'}")

    print("\nВсё сошлось" if errors == 0 else f"\nРасхождений: {errors}")
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
