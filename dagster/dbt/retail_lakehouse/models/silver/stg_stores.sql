{{ config(
    materialized='table',
    table_format='iceberg',
    incremental_strategy='merge',
    schema='silver'
) }}

select
    store_id,
    name as store_name,
    city,
    country,
    cast(opening_date as date) as opening_date,
    surface_m2
from {{ source('retail_raw', 'stores') }}
where country = 'France'
