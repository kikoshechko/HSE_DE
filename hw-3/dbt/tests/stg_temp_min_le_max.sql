select city, date, temp_min, temp_max
from {{ ref('stg_weather_daily') }}
where temp_min > temp_max
