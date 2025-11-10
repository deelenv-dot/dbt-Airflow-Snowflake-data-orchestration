with orders as (
    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
    from {{ ref('stg_orders') }}
    where ORDER_STATUS in ('shipped','approved','delivered')
),

customers as (
    select
        customer_id,
        customer_city,
        customer_state
    from {{ ref('stg_customers') }}
)

select
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    c.customer_city,
    c.customer_state
from orders o join customers c
on o.customer_id = c.customer_id