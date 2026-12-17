select
    event_id,
    kafka_offset::bigint as kafka_offset,
    op,
    lsn::bigint as lsn,
    source_ts::timestamptz as source_ts,
    ingested_at::timestamptz as ingested_at,
    id::bigint as payment_id,
    order_id::bigint as order_id,
    payment_method,
    amount::integer as amount_cents,
    status,
    {{ column_or_null(source('raw', 'cdc_payments'), 'gateway', 'text') }},
    created_at::timestamptz as created_at,
    updated_at::timestamptz as updated_at,
    (op = 'd') as is_delete
from {{ source('raw', 'cdc_payments') }}
