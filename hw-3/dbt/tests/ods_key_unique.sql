select city, date, count(*) as cnt
from {{ ref('weather_daily') }}
group by city, date
having count(*) > 1
