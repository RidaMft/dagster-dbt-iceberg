{{ config(
    materialized='incremental',
    table_format='iceberg',
    file_format='iceberg',
    incremental_strategy='merge',
    unique_key='sale_id',
    schema='silver'
) }}

select
    sale_id,
    store_id,
    product_id,
    employee_id,
    cast(sale_date as date) as sale_date,
    quantity,
    unit_price,
    quantity * unit_price as total_amount
from {{ source('retail_raw', 'sales') }}

{% if is_incremental() %}
where sale_date >= (select max(sale_date) from {{ this }})
{% endif %}
