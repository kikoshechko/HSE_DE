-- проверочные запросы по всем слоям, их результат сохраняю в evidence/

\echo '== STG: пакеты в stg.weather_raw'
SELECT batch_id, count(*) AS cities, sum(jsonb_array_length(payload -> 'daily' -> 'time')) AS days_total
FROM stg.weather_raw GROUP BY batch_id ORDER BY batch_id;

\echo '== ODS: строки по пакетам и уникальность ключа (city, date)'
SELECT batch_id, count(*) AS rows, count(DISTINCT (city, date)) AS unique_keys
FROM ods.weather_daily GROUP BY batch_id ORDER BY batch_id;

SELECT count(*) AS ods_total, count(DISTINCT (city, date)) AS ods_unique_keys,
       count(*) - count(DISTINCT (city, date)) AS duplicates
FROM ods.weather_daily;

\echo '== ODS: пример строк'
SELECT city, date, temp_max, temp_min, precipitation, wind_speed_max, batch_id, first_loaded_at, updated_at
FROM ods.weather_daily ORDER BY city, date LIMIT 5;

\echo '== META: журнал загрузок'
SELECT id, batch_id, stage, rows_count, run_id, logged_at FROM meta.load_log ORDER BY id;

\echo '== SCD2: история городов'
SELECT city, latitude, longitude, valid_from, valid_to, is_current
FROM ods.dim_city ORDER BY city, valid_from;

\echo '== MART: размер витрины и уникальность ключа (city, month)'
SELECT count(*) AS mart_rows, count(DISTINCT (city, month)) AS mart_unique_keys,
       min(month) AS first_month, max(month) AS last_month
FROM mart.weather_city_month;

\echo '== MART: когда пересобиралась каждая строка (сколько строк в каждой сборке)'
SELECT date_trunc('second', built_at) AS built_at, count(*) AS rows, string_agg(DISTINCT to_char(month, 'YYYY-MM'), ', ') AS months
FROM mart.weather_city_month GROUP BY 1 ORDER BY 1;

\echo '== MART: сверка с ODS (должно быть 0 расхождений)'
WITH o AS (
    SELECT city, date_trunc('month', date)::date AS month, count(*) AS days_count,
           sum(precipitation) AS precipitation_sum
    FROM ods.weather_daily WHERE temp_max IS NOT NULL AND temp_min IS NOT NULL
    GROUP BY 1, 2
)
SELECT count(*) AS mismatches
FROM o FULL JOIN mart.weather_city_month m USING (city, month)
WHERE o.days_count IS DISTINCT FROM m.days_count
   OR o.precipitation_sum IS DISTINCT FROM m.precipitation_sum;
