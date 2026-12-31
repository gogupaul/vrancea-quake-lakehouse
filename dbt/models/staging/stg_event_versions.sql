-- One row per stored version of an event, with the raw JSON typed.
-- try_cast turns unreadable values into nulls, which silver then quarantines.
select
    event_id,
    payload_hash,
    cast(ingested_at as timestamptz) as ingested_at,
    updated_ms,
    make_timestamp(updated_ms * 1000) as updated_at,
    make_timestamp(try_cast(payload ->> '$.properties.time' as bigint) * 1000) as event_time,
    try_cast(payload ->> '$.properties.mag' as double) as magnitude,
    lower(payload ->> '$.properties.magType') as magnitude_type,
    try_cast(payload ->> '$.geometry.coordinates[0]' as double) as longitude,
    try_cast(payload ->> '$.geometry.coordinates[1]' as double) as latitude,
    try_cast(payload ->> '$.geometry.coordinates[2]' as double) as depth_km,
    payload ->> '$.properties.place' as place,
    payload ->> '$.properties.status' as status,
    payload ->> '$.properties.type' as event_type,
    payload ->> '$.properties.ids' as alias_ids
from read_parquet('{{ env_var("QUAKE_DATA_DIR") }}/bronze/*.parquet')
