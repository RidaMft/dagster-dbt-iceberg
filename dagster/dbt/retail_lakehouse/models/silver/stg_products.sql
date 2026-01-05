{{ config(
    materialized='table',
    table_format='iceberg',
    incremental_strategy='merge',
    schema='silver'
) }}

select
    product_id,
    name as product_name,
    category,
    brand,
    cost_price,
    list_price,
    list_price - cost_price as theoretical_margin,
    case
        when list_price < cost_price then true
        else false
    end as is_negative_margin
from {{ source('retail_raw', 'products') }}