-- raw/products.sql
-- Description: Product master data from Iceberg table `retail.raw.products`
-- Columns:
--   product_id   : Unique identifier for each product (PK)
--   name : Name of the product
--   category     : Category of the product
--   cost_price   : Cost price of the product
{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        unique_key="product_id"
    )
}}
SELECT
    product_id,
    name,
    category,
    brand,
    cost_price,
    list_price
FROM retail.raw.products

-- 🔒 Tests inline
-- WHERE product_id IS NOT NULL