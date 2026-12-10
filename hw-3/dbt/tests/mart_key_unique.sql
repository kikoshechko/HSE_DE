-- одна строка на город и месяц
select city, month, count(*) as cnt
from {{ ref('weather_city_month') }}
group by city, month
having count(*) > 1
