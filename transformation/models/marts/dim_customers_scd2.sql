{{
    config(
        materialized='table',
        sort=['customer_id', 'valid_from'],
        dist='customer_id'
    )
}}

-- SCD Type 2 implementation for customers dimension
with staging as (
    select * from {{ ref('stg_customers') }}
    where operation != 'DELETE'  -- Handle deletes separately if needed
),

scd_logic as (
    select
        customer_id,
        name,
        email,
        created_at,
        updated_at,
        change_timestamp as valid_from,
        lead(change_timestamp) over (
            partition by customer_id 
            order by change_timestamp
        ) as valid_to,
        row_number() over (
            partition by customer_id 
            order by change_timestamp desc
        ) as rn
    from staging
    where operation in ('INSERT', 'UPDATE')
)

select
    customer_id,
    name,
    email,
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
where rn = 1 or valid_to is not null  -- Include all historical versions
