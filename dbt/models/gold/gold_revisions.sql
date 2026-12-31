-- Changes USGS made to an event between two versions that this pipeline stored.
-- Empty after a first load: only revisions observed by later runs can be shown.
with ordered as (
    select
        event_id,
        updated_at,
        magnitude,
        depth_km,
        status,
        lag(magnitude) over history as previous_magnitude,
        lag(depth_km) over history as previous_depth_km,
        lag(status) over history as previous_status,
        row_number() over history as version
    from {{ ref('stg_event_versions') }}
    window history as (partition by event_id order by updated_ms, ingested_at)
)

select
    event_id,
    updated_at,
    previous_magnitude,
    magnitude,
    previous_depth_km,
    depth_km,
    previous_status,
    status
from ordered
where version > 1
order by updated_at
