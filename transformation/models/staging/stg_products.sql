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
    where table_name = 'products'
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
        json_extract_path_text(new_data, 'id')::int as product_id,
        json_extract_path_text(new_data, 'name') as name,
        json_extract_path_text(new_data, 'price')::decimal(10,2) as price,
        json_extract_path_text(new_data, 'category') as category,
        json_extract_path_text(new_data, 'stock_quantity')::int as stock_quantity,
        json_extract_path_text(new_data, 'created_at')::timestamp as created_at,
        json_extract_path_text(new_data, 'updated_at')::timestamp as updated_at,
        json_extract_path_text(old_data, 'price')::decimal(10,2) as old_price,
        json_extract_path_text(old_data, 'stock_quantity')::int as old_stock_quantity
    from source_data
)

select
    change_log_id,
    operation,
    record_id as product_id,
    change_timestamp,
    captured_at,
    name,
    price,
    category,
    stock_quantity,
    created_at,
    updated_at,
    old_price,
    old_stock_quantity,
    case
        when operation = 'INSERT' then 'new'
        when operation = 'UPDATE' then 'updated'
        when operation = 'DELETE' then 'deleted'
    end as change_type
from parsed
