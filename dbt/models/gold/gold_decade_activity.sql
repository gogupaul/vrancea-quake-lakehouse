select
    (year(event_time) // 10) * 10 as decade,
    count(*) filter (zone = 'vrancea_intermediate' and magnitude >= 4) as vrancea_intermediate_m4,
    count(*) filter (zone = 'vrancea_shallow' and magnitude >= 4) as vrancea_shallow_m4,
    count(*) filter (zone = 'elsewhere' and magnitude >= 4) as elsewhere_m4,
    count(*) filter (magnitude < 4) as all_zones_below_m4
from {{ ref('silver_events') }}
group by decade
order by decade
