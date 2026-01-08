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
    where table_name = 'orders'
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
        json_extract_path_text(new_data, 'id')::int as order_id,
        json_extract_path_text(new_data, 'customer_id')::int as customer_id,
        json_extract_path_text(new_data, 'product_id')::int as product_id,
        json_extract_path_text(new_data, 'quantity')::int as quantity,
        json_extract_path_text(new_data, 'total_amount')::decimal(10,2) as total_amount,
        json_extract_path_text(new_data, 'order_date')::timestamp as order_date,
        json_extract_path_text(new_data, 'status') as status,
        json_extract_path_text(new_data, 'created_at')::timestamp as created_at,
        json_extract_path_text(new_data, 'updated_at')::timestamp as updated_at,
        json_extract_path_text(old_data, 'status') as old_status
    from source_data
)

select
    change_log_id,
    operation,
    record_id as order_id,
    change_timestamp,
    captured_at,
    customer_id,
    product_id,
    quantity,
    total_amount,
    order_date,
    status,
    created_at,
    updated_at,
    old_status,
    case
        when operation = 'INSERT' then 'new'
        when operation = 'UPDATE' then 'updated'
        when operation = 'DELETE' then 'deleted'
    end as change_type
from parsed
