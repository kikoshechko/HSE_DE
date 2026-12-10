-- у каждого города не больше одной актуальной версии
select city, count(*) as current_versions
from {{ ref('dim_city') }}
where is_current
group by city
having count(*) > 1
