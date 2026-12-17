select
    id::bigint as customer_id,
    first_name,
    last_name,
    lower(trim(email)) as email,
    phone,
    created_at::timestamptz as created_at,
    updated_at::timestamptz as updated_at,
    is_test::boolean as is_test
from {{ source('raw', 'customers') }}
