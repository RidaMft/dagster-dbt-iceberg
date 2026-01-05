-- raw/stores.sql
-- Description: Store master data from Iceberg table retail.raw.stores
-- Columns:
--   store_id     : Unique identifier for each store (PK)
--   name   : Name of the store
--   city         : City where the store is located
--   country      : Country where the store is located
--   opening_date      : Opening date of the store

{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        unique_key="store_id"
    )
}}
SELECT
    store_id, 
    name, 
    country, 
    city, 
    opening_date
FROM retail.raw.stores

-- 🔒 Tests inline
-- WHERE store_id IS NOT NULL