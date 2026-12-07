-- интервалы действия версий одного города не пересекаются
select a.city, a.valid_from, a.valid_to, b.valid_from as other_from, b.valid_to as other_to
from {{ ref('dim_city') }} a
join {{ ref('dim_city') }} b
  on a.city = b.city
 and a.version_id <> b.version_id
 and a.valid_from < b.valid_to
 and b.valid_from < a.valid_to
