{{ config(
    materialized='table',
    table_format='iceberg',
    incremental_strategy='merge',
    schema='gold'
) }}

select
    product_id,
    product_name,
    category,
    brand,
    cost_price,
    list_price,
    theoretical_margin,
    is_negative_margin
from {{ ref('stg_products') }}
