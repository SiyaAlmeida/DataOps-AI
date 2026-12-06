{{
    config(
        materialized='incremental',
        unique_key='payment_id',
        incremental_strategy='delete+insert',
        pre_hook="{{ cdc_delete_hook('payments', 'payment_id', 'id') }}"
    )
}}

select
    payment_id,
    order_id,
    status,
    method,
    amount,
    paid_at,
    created_at,
    updated_at
from {{ ref('stg_payments') }} as stg_payments
{% if is_incremental() %}
where updated_at >= (
    select coalesce(max(updated_at), '1900-01-01'::timestamptz)
    from {{ this }}
)
or exists (
    select 1
    from dataops.cdc_current_state as change
    where change.dataset_name = 'payments'
      and not change.is_deleted
      and change.updated_at >= (
          select coalesce(max(updated_at), '1900-01-01'::timestamptz)
          from {{ this }}
      )
      and change.record_key::jsonb = jsonb_build_object('id', stg_payments.payment_id)
)
{% endif %}
