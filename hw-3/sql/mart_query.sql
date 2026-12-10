-- запрос к сохранённой витрине: структура, ключи и все строки
-- запуск: docker compose exec -T dwh psql -U dwh_user -d weather_dwh -e < sql/mart_query.sql

\d mart.weather_city_month

SELECT count(*) AS rows, count(DISTINCT (city, month)) AS unique_keys,
       count(DISTINCT city) AS cities, min(month) AS first_month, max(month) AS last_month
FROM mart.weather_city_month;

SELECT city, city_ru, month, season, days_count, is_full_month, temp_sum, temp_avg,
       temp_min, temp_max, precipitation_sum, rainy_days, frost_days, wind_max
FROM mart.weather_city_month
ORDER BY city, month;
