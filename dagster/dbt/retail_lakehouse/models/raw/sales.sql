-- raw/sales.sql
-- Description: Raw sales transactions from Iceberg table `retail.raw.sales`
-- Columns:
--   sale_id      : Unique identifier for each sale (PK)
--   store_id     : Store where the sale occurred
--   product_id   : Product sold
--   employee_id  : Employee who processed the sale
--   sale_date    : Date of the sale
--   quantity     : Quantity of products sold
--   unit_price   : Price per unit
{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        unique_key="sale_id"
    )
}}
SELECT
    sale_id,
    store_id,
    product_id,
    employee_id,
    sale_date,
    quantity,
    unit_price
FROM retail.raw.sales

-- 🔒 Tests inline (décommentez pour debug)
-- WHERE sale_id IS NOT NULL
--   AND sale_date IS NOT NULL