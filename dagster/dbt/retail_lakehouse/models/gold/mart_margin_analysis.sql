{{ config(
  materialized='table',
  table_format='iceberg',
  incremental_strategy='merge',
    schema='gold'
) }}

select
    p.category,
    p.brand,
    count(*) as sales_count,
    sum(f.realized_margin) as total_margin,
    sum(case when f.realized_margin < 0 then 1 else 0 end) as loss_sales
from {{ ref('fct_sales') }} f
join {{ ref('dim_product') }} p
  on f.product_id = p.product_id
group by 1,2
