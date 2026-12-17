{{ config(warn_if='>0', error_if='>50') }}
-- Threshold: any row warns; more than 50 fails the build (many illegal transitions means the app's state machine or the CDC feed broke).
-- Order lifecycle: placed -> shipped -> completed -> return_pending -> returned.
-- An order's first period may start at any status (initial snapshot `r` events, D13),
-- but every later change must be one forward step. Warn: an illegal transition is a
-- source-system issue to raise with the app team, not a pipeline failure.
with periods as (
    select order_id, status, valid_from,
           lag(status) over (partition by order_id order by _lsn) as previous_status
    from {{ ref('order_status_history') }}
),

allowed (previous_status, status) as (
    values ('placed', 'shipped'),
           ('shipped', 'completed'),
           ('completed', 'return_pending'),
           ('return_pending', 'returned')
)

select p.order_id, p.previous_status, p.status, p.valid_from
from periods as p
left join allowed as a
    on a.previous_status = p.previous_status and a.status = p.status
where p.previous_status is not null
  and a.status is null
