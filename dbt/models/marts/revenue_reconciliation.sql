{#- Our daily revenue next to Finance's, for Finance's date range. One row per day and payment method
    found on either side; a side with no row counts as 0. -#}
{{ config(materialized='table') }}

with finance as (
    select
        order_date::date as order_date,
        payment_method::text as payment_method,
        order_count::integer as order_count,
        amount::numeric(12,2) as amount_usd
    from {{ ref('finance_daily_revenue') }}
),

ours as (
    select order_date, payment_method, order_count, amount_usd
    from {{ ref('daily_revenue') }}
    where order_date between (select min(order_date) from finance) and (select max(order_date) from finance)
),

joined as (
    select
        coalesce(o.order_date, f.order_date) as order_date,
        coalesce(o.payment_method, f.payment_method) as payment_method,
        coalesce(o.order_count, 0) as our_order_count,
        coalesce(f.order_count, 0) as finance_order_count,
        coalesce(o.amount_usd, 0) as our_amount_usd,
        coalesce(f.amount_usd, 0) as finance_amount_usd
    from ours as o
    full outer join finance as f
        on o.order_date = f.order_date and o.payment_method = f.payment_method
)

select
    order_date::date as order_date,
    payment_method::text as payment_method,
    our_order_count::bigint as our_order_count,
    finance_order_count::integer as finance_order_count,
    our_amount_usd::numeric(12,2) as our_amount_usd,
    finance_amount_usd::numeric(12,2) as finance_amount_usd,
    (our_order_count - finance_order_count)::bigint as delta_order_count,
    (our_amount_usd - finance_amount_usd)::numeric(12,2) as delta_amount_usd,
    (our_order_count = finance_order_count and our_amount_usd = finance_amount_usd) as is_match
from joined
