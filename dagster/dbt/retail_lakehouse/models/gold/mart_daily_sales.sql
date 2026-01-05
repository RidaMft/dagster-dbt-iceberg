{{ config(
    materialized='table',
    table_format='iceberg',
    incremental_strategy='merge',
    schema='gold'
) }}

select
    sale_date,
    store_id,
    count(distinct sale_id) as transactions,
    sum(quantity) as total_quantity,
    sum(total_amount) as revenue,
    sum(realized_margin) as margin
from {{ ref('fct_sales') }}
group by 1,2
