select
    order_id,
    count(*)::bigint as item_count,
    coalesce(sum(quantity), 0)::bigint as quantity_total,
    coalesce(sum(line_total), 0)::numeric(14, 2) as item_revenue
from {{ ref('stg_order_items') }}
group by order_id
