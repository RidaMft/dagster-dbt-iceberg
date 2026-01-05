{{ config(
    materialized='table', 
    table_format='iceberg',
    incremental_strategy='merge',
    schema='silver'
) }}

select
    inventory_id,
    product_id,
    quantity as stock_quantity,
    cast(last_updated as date) as snapshot_date
from {{ source('retail_raw', 'inventory') }}