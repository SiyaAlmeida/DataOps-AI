select
    id as order_item_id,
    order_id,
    product_id,
    quantity::integer as quantity,
    unit_price::numeric(12, 2) as unit_price,
    line_total::numeric(12, 2) as line_total,
    created_at,
    updated_at
from {{ cdc_overlay(source('ecommerce', 'order_items'), 'order_items', ['id']) }}
