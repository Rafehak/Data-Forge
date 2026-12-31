with staged as (
    select
        record_id,
        run_id,
        run_status,
        source_name,
        source_file,
        row_number,
        record_key,
        record_name,
        amount,
        record_data,
        ingested_at,
        run_started_at
    from {{ ref('stg_tabular_records') }}
)

select
    record_id,
    run_id,
    run_status,
    source_name,
    source_file,
    row_number,
    record_key,
    record_name,
    amount,
    coalesce(amount, 0::numeric) as amount_or_zero,
    ingested_at,
    run_started_at
from staged