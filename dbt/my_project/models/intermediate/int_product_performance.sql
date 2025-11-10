with orders as (
    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_delivered_customer_date
    from {{ ref('stg_orders') }}
    where ORDER_STATUS in ('shipped','approved','delivered')
),

order_items_sales as (
    select
        order_id,
        product_id,
        seller_id,
        price,
        freight_value,
        shipping_limit_date
    from {{ ref('stg_order_items') }}
    where price is not NULL
)

SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_delivered_customer_date,
    oi.product_id,
    oi.seller_id,
    oi.price,
    oi.freight_value,
    oi.shipping_limit_date,
    datediff('day', o.order_purchase_timestamp, o.order_delivered_customer_date) as delivery_time_days
FROM orders o
JOIN order_items_sales oi
    ON o.order_id = oi.order_id
