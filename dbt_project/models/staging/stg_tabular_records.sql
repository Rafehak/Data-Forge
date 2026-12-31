with source_records as (
    select
        record_id,
        run_id,
        source_name,
        source_file,
        row_number,
        record_data,
        ingested_at
    from {{ source('dataforge_raw', 'tabular_records') }}
),

runs as (
    select
        run_id,
        status as run_status,
        started_at as run_started_at
    from {{ source('dataforge_audit', 'ingestion_runs') }}
)

select
    r.record_id,
    r.run_id,
    rn.run_status,
    r.source_name,
    r.source_file,
    r.row_number,
    nullif(regexp_replace(trim(r.record_data ->> 'id'), '\.0$', ''), '') as record_key,
    nullif(trim(r.record_data ->> 'name'), '') as record_name,
    case
        when coalesce(r.record_data ->> 'amount', '') ~ '^-?[0-9]+(\.[0-9]+)?$'
        then (r.record_data ->> 'amount')::numeric
    end as amount,
    r.record_data,
    r.ingested_at,
    rn.run_started_at
from source_records as r
left join runs as rn
    on r.run_id = rn.run_id