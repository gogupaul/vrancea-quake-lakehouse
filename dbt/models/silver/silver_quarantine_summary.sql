select
    reject_reason,
    (year(event_time) // 10) * 10 as decade,
    count(*) as events
from {{ ref('silver_quarantine') }}
group by all
order by all
