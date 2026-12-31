-- Each event id in bronze must end up in exactly one of silver or quarantine.
with placed as (
    select event_id from {{ ref('silver_events') }}
    union all
    select event_id from {{ ref('silver_quarantine') }}
),

expected as (
    select distinct event_id from {{ ref('stg_event_versions') }}
),

counted as (
    select event_id, count(*) as times from placed group by event_id
)

select event_id
from expected
full join counted using (event_id)
where times is distinct from 1
