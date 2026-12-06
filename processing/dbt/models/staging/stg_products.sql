select
    id as product_id,
    sku,
    trim(name) as product_name,
    lower(regexp_replace(trim(category), '[^a-zA-Z0-9]+', '_', 'g')) as category,
    price::numeric(12, 2) as price,
    cost::numeric(12, 2) as cost,
    is_active,
    created_at,
    updated_at
from {{ cdc_overlay(source('ecommerce', 'products'), 'products', ['id']) }}
