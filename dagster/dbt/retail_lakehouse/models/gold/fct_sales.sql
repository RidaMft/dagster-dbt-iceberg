{{ config(
  materialized='incremental', 
  unique_key='sale_id', 
  table_format='iceberg',
  file_format='iceberg',
  incremental_strategy='merge',
    schema='gold'
) }}

select
    s.sale_id,
    s.sale_date,
    s.store_id,
    s.product_id,
    s.employee_id,
    s.quantity,
    s.total_amount,
    p.cost_price,
    (s.unit_price - p.cost_price) * s.quantity as realized_margin
from {{ ref('stg_sales') }} s
join {{ ref('stg_products') }} p
  on s.product_id = p.product_id

{% if is_incremental() %}
where s.sale_date >= (select max(sale_date) from {{ this }})
{% endif %}
