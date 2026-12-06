select
    customers.customer_id,
    coalesce(orders.order_count, 0)::bigint as order_count,
    coalesce(orders.lifetime_revenue, 0)::numeric(14, 2) as lifetime_revenue,
    coalesce(orders.average_order_value, 0)::numeric(14, 2) as average_order_value,
    orders.first_order_at,
    orders.last_order_at
from {{ ref('dim_customers') }} as customers
left join {{ ref('int_customer_orders') }} as orders
    on customers.customer_id = orders.customer_id
