{{ config(warn_if='>0', error_if='>24') }}
-- Threshold: any row warns; more than 24 fails the build (a full day of hours without payments means the payments feed is down, not a blip).
-- Hours with created orders but no created payments, scanned between the first and last payment CREATE event.
with bounds as (
    select min(created_at) as min_ts, max(created_at) as max_ts
    from {{ ref('payments_events') }}
    where op = 'c'
),

hours as (
    select generate_series(date_trunc('hour', min_ts), date_trunc('hour', max_ts), interval '1 hour') as hour_ts
    from bounds
),

order_hours as (
    select distinct date_trunc('hour', created_at) as hour_ts
    from {{ ref('orders_events') }}
    where op = 'c'
),

payment_hours as (
    select distinct date_trunc('hour', created_at) as hour_ts
    from {{ ref('payments_events') }}
    where op = 'c'
)

select h.hour_ts
from hours as h
inner join order_hours as o on o.hour_ts = h.hour_ts
left join payment_hours as p on p.hour_ts = h.hour_ts
where p.hour_ts is null
