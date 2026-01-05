-- raw/employees.sql
-- Description: Employee master data from Iceberg table `retail.raw.employees`
-- Columns:
--   employee_id  : Unique identifier for each employee (PK)
--   first_name   : First name of the employee
--   last_name    : Last name of the employee
{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        unique_key="employee_id"
    )
}}
SELECT
    employee_id,
    first_name,
    last_name,
    job_title,
    store_id,
    hire_date
FROM retail.raw.employees

-- 🔒 Tests inline
-- WHERE employee_id IS NOT NULL