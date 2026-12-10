{{
    config(
        materialized='incremental',
        unique_key=['city', 'date'],
        incremental_strategy='delete+insert'
    )
}}

with src as (
    select * from {{ ref('stg_weather_daily') }}
    {% if var('batch_id', none) %}
    where batch_id = '{{ var("batch_id") }}'
    {% endif %}
)

select
    s.city,
    s.date,
    s.temp_max,
    s.temp_min,
    s.precipitation,
    s.wind_speed_max,
    s.row_hash,
    s.batch_id,
    {% if is_incremental() %}
    coalesce(t.first_loaded_at, now()) as first_loaded_at,
    {% else %}
    now() as first_loaded_at,
    {% endif %}
    now() as updated_at
from src s
{% if is_incremental() %}
-- беру только новые дни и дни, у которых поменялись значения
left join {{ this }} t on t.city = s.city and t.date = s.date
where t.row_hash is null or t.row_hash <> s.row_hash
{% endif %}
