select
    order_date::date as order_date,
    payment_method::text as payment_method,
    count(distinct order_id)::bigint as order_count,
    sum(amount_usd)::numeric(12,2) as amount_usd
from {{ ref('fct_payments') }}
where is_revenue
group by order_date, payment_method
