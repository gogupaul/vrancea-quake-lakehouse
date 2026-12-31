-- Everything kept out of silver_events, with the reason. Nothing is silently lost.
select * from {{ ref('silver_event_current') }}
where reject_reason is not null
