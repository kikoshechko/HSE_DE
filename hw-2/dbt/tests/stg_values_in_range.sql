-- физически правдоподобные границы для городов России
select city, date, temp_max, temp_min, precipitation, wind_speed_max
from {{ ref('stg_weather_daily') }}
where temp_max not between -60 and 50
   or temp_min not between -60 and 50
   or precipitation < 0
   or wind_speed_max < 0
