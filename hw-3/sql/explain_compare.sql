-- сравниваю, сколько работы делает база для одного и того же вопроса дашборда:
-- "до" - считаю на лету по дневному ODS (как пришлось бы без витрины),
-- "после" - беру готовые суммы из витрины mart.weather_city_month.
-- запуск: docker compose exec -T dwh psql -U dwh_user -d weather_dwh < sql/explain_compare.sql

\echo '===== 1. График "Средняя температура по месяцам": ДО, на лету по ODS'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT date_trunc('month', d.date)::date AS month, c.city_ru,
       round(avg((d.temp_max + d.temp_min) / 2.0), 1) AS temp_avg
FROM ods.weather_daily d
JOIN ods.dim_city c ON c.city = d.city AND c.is_current
WHERE d.temp_max IS NOT NULL AND d.temp_min IS NOT NULL
GROUP BY 1, 2
ORDER BY 1, 2;

\echo '===== 1. График "Средняя температура по месяцам": ПОСЛЕ, из витрины'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT month, city_ru, temp_avg
FROM mart.weather_city_month
ORDER BY month, city_ru;

\echo '===== 2. KPI "Средняя температура" с фильтром Город = Казань: ДО, на лету по ODS'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT round(avg((d.temp_max + d.temp_min) / 2.0), 1)
FROM ods.weather_daily d
JOIN ods.dim_city c ON c.city = d.city AND c.is_current
WHERE d.temp_max IS NOT NULL AND d.temp_min IS NOT NULL
  AND c.city_ru = 'Казань';

\echo '===== 2. KPI "Средняя температура" с фильтром Город = Казань: ПОСЛЕ, из витрины'
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT round(sum(temp_sum) / sum(days_count), 1)
FROM mart.weather_city_month
WHERE city_ru = 'Казань';

\echo '===== Размеры таблиц'
SELECT 'ods.weather_daily' AS table_name, count(*) AS rows,
       pg_size_pretty(pg_total_relation_size('ods.weather_daily')) AS size
FROM ods.weather_daily
UNION ALL
SELECT 'mart.weather_city_month', count(*),
       pg_size_pretty(pg_total_relation_size('mart.weather_city_month'))
FROM mart.weather_city_month;
