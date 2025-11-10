{%SNAPSHOT order_snapshot.sql%}

{{ config(
    target_database='SNOWFLAKE_LEARNING_DB',
    target_schema='snapshots',
    unique_key='order_id',
    strategy='timestamp',
    updated_at='order_purchase_timestamp'
) }}

SELECT
    order_id,
    customer_id,
    order_status,
    cast(order_purchase_timestamp as timestamp) as order_purchase_timestamp
from {{ source('olist', 'OLIST_ORDERS_DATASET') }}