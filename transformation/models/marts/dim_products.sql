{{
    config(
        materialized='table',
        sort=['product_id', 'valid_from'],
        dist='product_id'
    )
}}

-- SCD Type 2 implementation for products dimension
with staging as (
    select * from {{ ref('stg_products') }}
    where operation != 'DELETE'
),

scd_logic as (
    select
        product_id,
        name,
        price,
        category,
        stock_quantity,
        created_at,
        updated_at,
        change_timestamp as valid_from,
        lead(change_timestamp) over (
            partition by product_id 
            order by change_timestamp
        ) as valid_to,
        row_number() over (
            partition by product_id 
            order by change_timestamp desc
        ) as rn
    from staging
    where operation in ('INSERT', 'UPDATE')
)

select
    product_id,
    name,
    price,
    category,
    stock_quantity,
    created_at,
    updated_at,
    valid_from,
    valid_to,
    case 
        when valid_to is null then 1 
        else 0 
    end as is_current,
    current_timestamp as dbt_updated_at
from scd_logic
where rn = 1 or valid_to is not null
