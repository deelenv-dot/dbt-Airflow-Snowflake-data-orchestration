{{ config(
    materialized='table'
) }}

select 
    seller_id,
    count(distinct order_id) as order_count,
    sum(price) as total_sales_value
from {{ ref('int_orders_items_sales') }}
group by seller_id
