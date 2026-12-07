-- в одном пакете не должно быть двух строк на один город и день
select city, date, count(*) as cnt
from {{ ref('stg_weather_daily') }}
group by city, date
having count(*) > 1
