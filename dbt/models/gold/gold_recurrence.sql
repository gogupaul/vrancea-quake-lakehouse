-- Average spacing of events at or above a magnitude. Descriptive, not a forecast.
with period as (
    select
        cast('{{ var("recurrence_start") }}' as date) as start_date,
        (select max(ingested_at) from {{ ref('stg_event_versions') }})::date as end_date
),

thresholds as (
    select unnest([4.0, 4.5, 5.0, 5.5, 6.0])::double as min_magnitude
),

zones as (
    select distinct zone from {{ ref('silver_events') }}
)

select
    zones.zone,
    thresholds.min_magnitude,
    count(events.event_id) as events,
    round(date_diff('day', period.start_date, period.end_date) / 365.25, 1) as years_observed,
    round(
        date_diff('day', period.start_date, period.end_date) / 365.25
        / nullif(count(events.event_id), 0), 2
    ) as mean_years_between
from zones
cross join thresholds
cross join period
left join {{ ref('silver_events') }} as events
    on events.zone = zones.zone
    and events.magnitude >= thresholds.min_magnitude
    and events.event_time >= period.start_date
group by zones.zone, thresholds.min_magnitude, period.start_date, period.end_date
order by zones.zone, thresholds.min_magnitude
