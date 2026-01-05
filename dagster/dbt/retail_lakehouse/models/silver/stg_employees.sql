{{ config(
    materialized='table',
    table_format='iceberg',
    incremental_strategy='merge',
    schema='silver'
) }}

select
    employee_id,
    store_id,
    first_name,
    last_name,
    job_title,
    cast(hire_date as date) as hire_date,
    case
        when job_title in ('Vendeur', 'Caissier') then true
        else false
    end as is_novice
from {{ source('retail_raw', 'employees') }}