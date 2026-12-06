select
    ordered_at::date as sales_date,
    count(*)::bigint as order_count,
    sum(quantity_total)::bigint as item_quantity,
    sum(subtotal)::numeric(14, 2) as subtotal,
    sum(tax_amount)::numeric(14, 2) as tax_amount,
    sum(shipping_amount)::numeric(14, 2) as shipping_amount,
    sum(total_amount)::numeric(14, 2) as gross_revenue
from {{ ref('int_order_details') }}
where status <> 'cancelled'
group by ordered_at::date
