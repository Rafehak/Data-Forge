{{ config(severity = 'warn') }}

select
    record_id,
    amount
from {{ ref('stg_tabular_records') }}
where amount is not null
  and amount < 0