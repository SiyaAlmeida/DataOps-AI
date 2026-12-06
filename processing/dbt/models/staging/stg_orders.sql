select
    id as order_id,
    customer_id,
    lower(trim(status)) as status,
    subtotal::numeric(12, 2) as subtotal,
    tax_amount::numeric(12, 2) as tax_amount,
    shipping_amount::numeric(12, 2) as shipping_amount,
    total_amount::numeric(12, 2) as total_amount,
    ordered_at,
    created_at,
    updated_at
from {{ cdc_overlay(source('ecommerce', 'orders'), 'orders', ['id']) }}
