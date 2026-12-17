{{ config(materialized='table') }}

select
    customer_id,
    {{ mask_name('first_name', 'last_name') }} as display_name,
    {{ hash_pii('lower(trim(email))') }} as email_hash,
    {{ hash_pii("regexp_replace(phone, '[^0-9+]', '', 'g')") }} as phone_hash,
    split_part(email, '@', 2) as email_domain,
    is_test,
    created_at,
    updated_at,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    dbt_valid_to is null as is_current
from {{ ref('snap_customers') }}
