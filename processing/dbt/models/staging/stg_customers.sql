select
    id as customer_id,
    trim(full_name) as full_name,
    lower(trim(email)) as email,
    phone,
    created_at,
    updated_at
from {{ cdc_overlay(source('ecommerce', 'customers'), 'customers', ['id']) }}
