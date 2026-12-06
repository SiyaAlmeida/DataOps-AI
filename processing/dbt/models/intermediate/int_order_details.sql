select
    orders.order_id,
    orders.customer_id,
    orders.status,
    orders.subtotal,
    orders.tax_amount,
    orders.shipping_amount,
    orders.total_amount,
    orders.ordered_at,
    orders.created_at,
    orders.updated_at,
    coalesce(items.item_count, 0)::integer as item_count,
    coalesce(items.quantity_total, 0)::integer as quantity_total,
    coalesce(items.item_revenue, 0)::numeric(14, 2) as item_revenue
from {{ ref('stg_orders') }} as orders
left join {{ ref('int_order_item_totals') }} as items
    on orders.order_id = items.order_id
