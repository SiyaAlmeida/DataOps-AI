select
    customers.customer_id,
    customers.full_name,
    customers.email,
    customers.created_at,
    customers.updated_at
from {{ ref('stg_customers') }} as customers
