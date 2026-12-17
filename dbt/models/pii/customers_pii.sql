{{ config(materialized='table') }}

select customer_id, first_name, last_name, email, phone
from {{ ref('snap_customers') }}
where dbt_valid_to is null
