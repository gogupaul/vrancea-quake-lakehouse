select
    zone,
    count(*) as events,
    count(*) filter (magnitude >= 4) as events_m4,
    min(event_time)::date as first_event,
    max(event_time)::date as last_event,
    median(depth_km) as median_depth_km,
    max(magnitude) as max_magnitude
from {{ ref('silver_events') }}
group by zone
order by zone
