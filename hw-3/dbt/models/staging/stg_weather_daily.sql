-- разворачиваю массивы из JSON в строки "город x день" и привожу типы
with raw as (
    select batch_id, city, payload -> 'daily' as daily
    from {{ source('stg', 'weather_raw') }}
),

days as (
    select
        r.batch_id,
        r.city,
        d.day::date as date,
        (r.daily -> 'temperature_2m_max' ->> (d.idx - 1)::int)::numeric(4, 1) as temp_max,
        (r.daily -> 'temperature_2m_min' ->> (d.idx - 1)::int)::numeric(4, 1) as temp_min,
        (r.daily -> 'precipitation_sum'  ->> (d.idx - 1)::int)::numeric(5, 1) as precipitation,
        (r.daily -> 'wind_speed_10m_max' ->> (d.idx - 1)::int)::numeric(5, 1) as wind_speed_max
    from raw r
    cross join lateral jsonb_array_elements_text(r.daily -> 'time') with ordinality as d(day, idx)
)

select
    *,
    md5(concat_ws('|', temp_max, temp_min, precipitation, wind_speed_max)) as row_hash
from days
