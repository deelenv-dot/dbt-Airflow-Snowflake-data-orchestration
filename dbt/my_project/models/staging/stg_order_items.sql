with order_items as (
    select
        order_id,
        order_item_id,
        product_id,
        seller_id,
        cast(shipping_limit_date as TIMESTAMP) as shipping_limit_date,
        price,
        freight_value
    from {{ source('olist', 'OLIST_ORDER_ITEMS_DATASET') }}
)

select * from order_items