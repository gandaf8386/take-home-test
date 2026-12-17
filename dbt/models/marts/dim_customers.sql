select
    {{ dbt_utils.generate_surrogate_key(['customer_id', 'valid_from']) }}::text as customer_sk,
    customer_id::bigint as customer_id,
    display_name::text as display_name,
    email_hash::text as email_hash,
    phone_hash::text as phone_hash,
    email_domain::text as email_domain,
    is_test::boolean as is_test,
    valid_from::timestamptz as valid_from,
    valid_to::timestamptz as valid_to,
    is_current::boolean as is_current
from {{ ref('customers_history') }}

union all

select
    'unknown'::text,
    null::bigint,
    'Unknown'::text,
    null::text,
    null::text,
    null::text,
    false::boolean,
    '1900-01-01'::timestamptz,
    null::timestamptz,
    true::boolean
