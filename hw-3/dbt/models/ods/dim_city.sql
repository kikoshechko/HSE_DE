{{ config(materialized='view') }}

-- удобное представление истории городов: интервалы действия и признак актуальной версии
select
    city,
    city_ru,
    latitude,
    longitude,
    timezone,
    dbt_valid_from as valid_from,
    dbt_valid_to   as valid_to,
    dbt_valid_to = '9999-12-31'::timestamp as is_current,
    dbt_scd_id     as version_id
from {{ ref('cities_history') }}
