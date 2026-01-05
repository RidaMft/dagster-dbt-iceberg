-- raw/inventory.sql
-- Description: Inventory data from Iceberg table `retail.raw.inventory`
-- Columns:
--   inventory_id : Unique identifier for each inventory record (PK)
--   product_id   : Product ID
--   stock_quantity : Current stock quantity
--   last_updated : Last update timestamp
{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        unique_key="inventory_id"
    )
}}
SELECT
    inventory_id,
    product_id,
    quantity,
    last_updated
FROM retail.raw.inventory

-- 🔒 Tests inline
-- WHERE inventory_id IS NOT NULL