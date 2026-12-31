-- Where in depth do M4+ events inside the Vrancea box happen?
select
    case
        when depth_km < 30 then '1: 0-30 km'
        when depth_km < 60 then '2: 30-60 km'
        when depth_km < 100 then '3: 60-100 km'
        when depth_km < 140 then '4: 100-140 km'
        when depth_km < 180 then '5: 140-180 km'
        else '6: 180+ km'
    end as depth_band,
    count(*) as events_m4,
    count(*) filter (magnitude >= 5) as events_m5,
    max(magnitude) as max_magnitude
from {{ ref('silver_events') }}
where zone != 'elsewhere' and magnitude >= 4
group by depth_band
order by depth_band
