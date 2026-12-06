{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert',
        pre_hook="{{ cdc_delete_hook('orders', 'order_id', 'id') }}"
    )
}}

select
    order_id,
    customer_id,
    status,
    subtotal,
    tax_amount,
    shipping_amount,
    total_amount,
    item_count,
    quantity_total,
    item_revenue,
    ordered_at,
    created_at,
    updated_at
from {{ ref('int_order_details') }} as int_order_details
{% if is_incremental() %}
where updated_at >= (
    select coalesce(max(updated_at), '1900-01-01'::timestamptz)
    from {{ this }}
)
or exists (
    select 1
    from dataops.cdc_current_state as change
    where change.dataset_name = 'orders'
      and not change.is_deleted
      and change.updated_at >= (
          select coalesce(max(updated_at), '1900-01-01'::timestamptz)
          from {{ this }}
      )
      and change.record_key::jsonb = jsonb_build_object('id', int_order_details.order_id)
)
or exists (
    select 1
    from dataops.cdc_current_state as change
    where change.dataset_name = 'order_items'
      and change.updated_at >= (
          select coalesce(max(updated_at), '1900-01-01'::timestamptz)
          from {{ this }}
      )
      and change.row_data->>'order_id' = int_order_details.order_id::text
)
{% endif %}
