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
