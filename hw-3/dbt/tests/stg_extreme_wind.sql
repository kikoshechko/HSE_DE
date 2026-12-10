-- ураганный ветер возможен, поэтому это только предупреждение, а не ошибка
{{ config(severity='warn') }}

select city, date, wind_speed_max
from {{ ref('stg_weather_daily') }}
where wind_speed_max > 100
