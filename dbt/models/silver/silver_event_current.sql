-- Latest version of every event, labelled with what should happen to it.
with latest as (
    select *
    from {{ ref('stg_event_versions') }}
    qualify row_number() over (
        partition by event_id order by updated_ms desc, ingested_at desc, payload_hash
    ) = 1
),

-- USGS can change which network id is "preferred" for one earthquake. The newer
-- record then lists the old id among its aliases, and the old one must go.
superseded as (
    select distinct old.event_id
    from latest as old
    inner join latest as new
        on old.event_id != new.event_id
        and contains(new.alias_ids, ',' || old.event_id || ',')
        and (new.updated_ms, new.ingested_at, new.event_id)
            > (old.updated_ms, old.ingested_at, old.event_id)
    where new.status is distinct from 'deleted'
)

select
    latest.*,
    case
        when status = 'deleted' then 'deleted'
        when event_id in (select event_id from superseded) then 'superseded'
        when event_type is distinct from 'earthquake' then 'not_earthquake'
        when event_time is null then 'missing_time'
        when magnitude is null then 'no_magnitude'
        when magnitude not between -1 and 10 then 'bad_magnitude'
        when latitude is null or latitude not between -90 and 90 then 'bad_latitude'
        when longitude is null or longitude not between -180 and 180 then 'bad_longitude'
        when depth_km is null or depth_km not between -10 and 700 then 'bad_depth'
    end as reject_reason
from latest
