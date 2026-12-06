select
    id as payment_id,
    order_id,
    amount::numeric(12, 2) as amount,
    lower(trim(method)) as method,
    lower(trim(status)) as status,
    paid_at,
    created_at,
    updated_at
from {{ cdc_overlay(source('ecommerce', 'payments'), 'payments', ['id']) }}
