{{ config(
    materialized='table',
    table_format='iceberg',
    incremental_strategy='merge',
    schema='gold'
) }}

select
    s.store_id,
    s.store_name,
    s.city,
    s.surface_m2,
    count(e.employee_id) as employee_count
from {{ ref('stg_stores') }} s
left join {{ ref('stg_employees') }} e
    on s.store_id = e.store_id
group by 1,2,3,4
