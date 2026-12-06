{% macro cdc_overlay(source_relation, dataset_name, primary_key_columns) -%}
(
    select base.*
    from {{ source_relation }} as base
    where not exists (
        select 1
        from dataops.cdc_current_state as change
        where change.dataset_name = '{{ dataset_name }}'
          and change.record_key::jsonb = jsonb_build_object(
              {%- for column in primary_key_columns -%}
                  '{{ column }}', base.{{ column }}{% if not loop.last %}, {% endif %}
              {%- endfor -%}
          )
    )
    union all
    select (jsonb_populate_record(null::{{ source_relation }}, change.row_data)).*
    from dataops.cdc_current_state as change
    where change.dataset_name = '{{ dataset_name }}'
      and not change.is_deleted
)
{%- endmacro %}

{% macro cdc_delete_hook(dataset_name, model_key, source_key='id') -%}
    {%- if is_incremental() -%}
        delete from {{ this }} as existing
        using dataops.cdc_current_state as change
        where change.dataset_name = '{{ dataset_name }}'
          and change.is_deleted
          and change.record_key::jsonb = jsonb_build_object(
              '{{ source_key }}', existing.{{ model_key }}
          )
    {%- else -%}
        select 1
    {%- endif -%}
{%- endmacro %}
