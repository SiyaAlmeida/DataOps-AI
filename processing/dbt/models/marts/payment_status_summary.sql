select
    status,
    count(*)::bigint as payment_count,
    sum(amount)::numeric(14, 2) as amount
from {{ ref('stg_payments') }}
group by status
