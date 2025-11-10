{{ config(
    materialized='table'
) }}

with products as (
    select
        product_id,
        product_category_name,
        product_weight_g,
        product_photos_qty
    from {{ ref('int_products') }}
),

product_performance as (
    select
        pp.order_id,
        p.product_id,
        p.product_category_name,
        pp.price,
        pp.freight_value as freight,
        pp.delivery_time_days,
        p.product_weight_g,
        p.product_photos_qty
    from {{ ref('int_product_performance') }} pp
    join products p
        on pp.product_id = p.product_id
)

SELECT
    pp.product_category_name,
    count(distinct pp.order_id) as total_orders,
    sum(pp.price) + sum(pp.freight) as total_sales,
    avg(pp.delivery_time_days) as avg_delivery_time_days,
    avg(pp.product_weight_g) as avg_product_weight_g,
    avg(pp.product_photos_qty) as avg_product_photos_qty
FROM product_performance pp
GROUP BY
    pp.product_category_name