with order_items_sales as (
    select
        order_id,
        seller_id,
        price
    from {{ ref('stg_order_items') }}
    where price is not NULL
)

select * from order_items_sales