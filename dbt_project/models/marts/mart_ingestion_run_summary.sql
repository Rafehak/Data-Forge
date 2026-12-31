with runs as (
    select
        run_id,
        source_name,
        status,
        rows_received,
        rows_accepted,
        rows_quarantined,
        started_at
    from {{ source('dataforge_audit', 'ingestion_runs') }}
),

staged_counts as (
    select
        run_id,
        count(*) as staged_rows,
        sum(coalesce(amount, 0::numeric)) as total_amount
    from {{ ref('stg_tabular_records') }}
    group by run_id
),

quarantine_counts as (
    select
        run_id,
        count(*) as quarantined_rows
    from {{ source('dataforge_audit', 'quarantine_records') }}
    group by run_id
)

select
    r.run_id,
    r.source_name,
    r.status,
    r.rows_received,
    r.rows_accepted,
    coalesce(s.staged_rows, 0) as staged_rows,
    coalesce(q.quarantined_rows, r.rows_quarantined, 0) as quarantined_rows,
    coalesce(s.total_amount, 0::numeric) as total_amount,
    r.started_at
from runs as r
left join staged_counts as s
    on r.run_id = s.run_id
left join quarantine_counts as q
    on r.run_id = q.run_id