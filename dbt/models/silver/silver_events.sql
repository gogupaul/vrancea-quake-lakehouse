-- The trusted table: one row per real earthquake, newest revision only.
select
    event_id,
    event_time,
    updated_at,
    magnitude,
    magnitude_type,
    latitude,
    longitude,
    depth_km,
    place,
    status,
    case
        when latitude not between {{ var('vrancea_min_lat') }} and {{ var('vrancea_max_lat') }}
            or longitude not between {{ var('vrancea_min_lon') }} and {{ var('vrancea_max_lon') }}
            then 'elsewhere'
        when depth_km >= {{ var('intermediate_depth_km') }} then 'vrancea_intermediate'
        else 'vrancea_shallow'
    end as zone
from {{ ref('silver_event_current') }}
where reject_reason is null
