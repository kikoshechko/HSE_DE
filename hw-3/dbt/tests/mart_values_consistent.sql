-- внутренняя логика показателей: счётчики дней не больше дней в месяце, среднее между минимумом и максимумом
select city, month, days_count, rainy_days, frost_days, temp_min, temp_avg, temp_max
from {{ ref('weather_city_month') }}
where rainy_days > days_count
   or frost_days > days_count
   or days_count > 31
   or temp_avg < temp_min
   or temp_avg > temp_max
   or precipitation_sum < 0
