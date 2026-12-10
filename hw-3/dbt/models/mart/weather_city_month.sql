{{
    config(
        materialized='incremental',
        unique_key=['city', 'month'],
        incremental_strategy='delete+insert'
    )
}}

-- витрина "город x месяц" для аналитика сезонного спроса

{% if is_incremental() %}
-- пересчитываю только те месяцы, где в ODS что-то поменялось после прошлой сборки
with changed as (
    select distinct city, date_trunc('month', date)::date as month
    from {{ ref('weather_daily') }}
    where updated_at > (select coalesce(max(source_updated_at), '1900-01-01') from {{ this }})
),
{% else %}
with
{% endif %}

days as (
    select
        d.city,
        date_trunc('month', d.date)::date as month,
        d.date,
        (d.temp_max + d.temp_min) / 2.0 as temp_day_avg,
        d.temp_max,
        d.temp_min,
        d.precipitation,
        d.wind_speed_max,
        d.updated_at
    from {{ ref('weather_daily') }} d
    {% if is_incremental() %}
    join changed c on c.city = d.city and c.month = date_trunc('month', d.date)::date
    {% endif %}
    -- день без температуры в среднее не беру, иначе оно уедет
    where d.temp_max is not null and d.temp_min is not null
),

cities as (
    select city, city_ru
    from {{ ref('dim_city') }}
    where is_current
)

select
    d.city,
    coalesce(c.city_ru, d.city) as city_ru,
    d.month,
    extract(year from d.month)::int as year,
    extract(month from d.month)::int as month_num,
    case
        when extract(month from d.month) in (12, 1, 2) then 'зима'
        when extract(month from d.month) in (3, 4, 5) then 'весна'
        when extract(month from d.month) in (6, 7, 8) then 'лето'
        else 'осень'
    end as season,

    count(*) as days_count,
    count(*) = extract(day from (d.month + interval '1 month' - interval '1 day'))::int as is_full_month,

    -- сумму храню отдельно, чтобы в BI правильно считать среднее за несколько месяцев
    round(sum(d.temp_day_avg), 2) as temp_sum,
    round(avg(d.temp_day_avg), 1) as temp_avg,
    min(d.temp_min) as temp_min,
    max(d.temp_max) as temp_max,

    sum(d.precipitation) as precipitation_sum,
    count(*) filter (where d.precipitation >= 1.0) as rainy_days,
    count(*) filter (where d.temp_min < 0) as frost_days,
    max(d.wind_speed_max) as wind_max,

    max(d.updated_at) as source_updated_at,
    now() as built_at
from days d
left join cities c on c.city = d.city
group by d.city, c.city_ru, d.month
