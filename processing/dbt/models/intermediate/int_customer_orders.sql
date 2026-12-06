select
    customer_id,
    count(*)::bigint as order_count,
    sum(total_amount)::numeric(14, 2) as lifetime_revenue,
    avg(total_amount)::numeric(14, 2) as average_order_value,
    min(ordered_at) as first_order_at,
    max(ordered_at) as last_order_at
from {{ ref('int_order_details') }}
where status <> 'cancelled'
group by customer_id
