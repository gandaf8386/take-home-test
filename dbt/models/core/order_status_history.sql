{{ config(materialized='table') }}

with events as (

    select
        order_id,
        status,
        updated_at,
        lsn,
        lag(status) over (partition by order_id order by lsn) as prev_status
    from {{ ref('orders_events') }}
    where not is_delete

),

periods as (

    select
        order_id,
        status,
        updated_at as valid_from,
        lsn as _lsn
    from events
    where prev_status is distinct from status

)

select
    order_id,
    status,
    valid_from,
    lead(valid_from) over (partition by order_id order by _lsn) as valid_to,
    lead(valid_from) over (partition by order_id order by _lsn) is null as is_current,
    _lsn
from periods
