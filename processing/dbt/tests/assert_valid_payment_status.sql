select payment_id, status
from {{ ref('fact_payments') }}
where status not in ('authorized', 'captured', 'failed', 'refunded')
