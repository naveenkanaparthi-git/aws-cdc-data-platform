{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        sort='order_date',
        dist='order_id'
    )
}}

-- Fact table for orders
with orders as (
    select * from {{ ref('stg_orders') }}
    where operation = 'INSERT'  -- Only new orders in fact table
    {% if is_incremental() %}
        and order_date > (select max(order_date) from {{ this }})
    {% endif %}
),

customers as (
    select 
        customer_id,
        name as customer_name,
        email as customer_email
    from {{ ref('dim_customers_scd2') }}
    where is_current = 1
),

products as (
    select 
        product_id,
        name as product_name,
        category,
        price as current_price
    from {{ ref('dim_products') }}
    where is_current = 1
)

select
    o.order_id,
    o.customer_id,
    c.customer_name,
    c.customer_email,
    o.product_id,
    p.product_name,
    p.category as product_category,
    o.quantity,
    o.total_amount,
    o.order_date,
    o.status,
    p.current_price,
    o.total_amount / nullif(o.quantity, 0) as unit_price,
    case 
        when o.status = 'completed' then 1 
        else 0 
    end as is_completed,
    o.created_at,
    o.updated_at
from orders o
left join customers c on o.customer_id = c.customer_id
left join products p on o.product_id = p.product_id
