select
    event_id,
    kafka_offset::bigint as kafka_offset,
    op,
    lsn::bigint as lsn,
    source_ts::timestamptz as source_ts,
    ingested_at::timestamptz as ingested_at,
    id::bigint as order_id,
    user_id::bigint as customer_id,
    status,
    created_at::timestamptz as created_at,
    updated_at::timestamptz as updated_at,
    (op = 'd') as is_delete
from {{ source('raw', 'cdc_orders') }}
