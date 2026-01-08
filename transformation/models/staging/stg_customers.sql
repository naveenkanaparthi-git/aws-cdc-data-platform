{{
    config(
        materialized='incremental',
        unique_key='record_id',
        incremental_strategy='merge',
        merge_update_columns=['new_data', 'change_timestamp', 'captured_at'],
        on_schema_change='append_new_columns'
    )
}}

with source_data as (
    select
        change_log_id,
        table_name,
        operation,
        record_id,
        old_data,
        new_data,
        change_timestamp,
        captured_at,
        source
    from {{ source('raw_cdc', 'cdc_events') }}
    where table_name = 'customers'
    {% if is_incremental() %}
        and change_timestamp > (select max(change_timestamp) from {{ this }})
    {% endif %}
),

parsed as (
    select
        change_log_id,
        operation,
        record_id,
        change_timestamp,
        captured_at,
        json_extract_path_text(new_data, 'id')::int as customer_id,
        json_extract_path_text(new_data, 'name') as name,
        json_extract_path_text(new_data, 'email') as email,
        json_extract_path_text(new_data, 'created_at')::timestamp as created_at,
        json_extract_path_text(new_data, 'updated_at')::timestamp as updated_at,
        json_extract_path_text(old_data, 'name') as old_name,
        json_extract_path_text(old_data, 'email') as old_email
    from source_data
)

select
    change_log_id,
    operation,
    record_id as customer_id,
    change_timestamp,
    captured_at,
    name,
    email,
    created_at,
    updated_at,
    old_name,
    old_email,
    case
        when operation = 'INSERT' then 'new'
        when operation = 'UPDATE' then 'updated'
        when operation = 'DELETE' then 'deleted'
    end as change_type
from parsed
