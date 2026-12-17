{{ config(warn_if='>0', error_if='>10') }}
-- Threshold: any row warns; more than 10 fails the build (repeated regressions would silently remove revenue).
-- Payment lifecycle: pending -> success | failed. Once a payment is success or failed it must
-- not change status again (a success turning into anything else would silently remove revenue).
with ordered as (
    select payment_id, lsn, status,
           lag(status) over (partition by payment_id order by lsn) as previous_status
    from {{ ref('payments_events') }}
    where not is_delete
)

select payment_id, lsn, previous_status, status
from ordered
where previous_status in ('success', 'failed')
  and status is distinct from previous_status
