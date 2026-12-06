select order_id, total_amount
from {{ ref('fact_orders') }}
where subtotal < 0
   or tax_amount < 0
   or shipping_amount < 0
   or total_amount < 0
