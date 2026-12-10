-- независимый пересчёт из ODS: дни, осадки, морозные дни и сумма температур должны сойтись с витриной
with ods as (
    select
        city,
        date_trunc('month', date)::date as month,
        count(*) as days_count,
        sum(precipitation) as precipitation_sum,
        count(*) filter (where temp_min < 0) as frost_days,
        round(sum((temp_max + temp_min) / 2.0), 2) as temp_sum
    from {{ ref('weather_daily') }}
    where temp_max is not null and temp_min is not null
    group by 1, 2
)

select
    coalesce(o.city, m.city) as city,
    coalesce(o.month, m.month) as month,
    o.days_count as ods_days, m.days_count as mart_days,
    o.precipitation_sum as ods_precip, m.precipitation_sum as mart_precip,
    o.frost_days as ods_frost, m.frost_days as mart_frost,
    o.temp_sum as ods_temp_sum, m.temp_sum as mart_temp_sum
from ods o
full join {{ ref('weather_city_month') }} m on m.city = o.city and m.month = o.month
where o.city is null
   or m.city is null
   or o.days_count <> m.days_count
   or o.precipitation_sum <> m.precipitation_sum
   or o.frost_days <> m.frost_days
   or o.temp_sum <> m.temp_sum
