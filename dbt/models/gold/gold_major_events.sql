select event_time, magnitude, magnitude_type, depth_km, zone, place, event_id
from {{ ref('silver_events') }}
where magnitude >= 6
order by event_time
