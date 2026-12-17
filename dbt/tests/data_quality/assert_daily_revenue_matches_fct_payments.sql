-- daily_revenue must be exactly the aggregate of fct_payments where is_revenue:
-- no day/method missing, none extra, counts and amounts identical.
with expected as (
    select order_date, payment_method,
           count(distinct order_id) as order_count,
           sum(amount_usd) as amount_usd
    from {{ ref('fct_payments') }}
    where is_revenue
    group by order_date, payment_method
),

actual as (
    select order_date, payment_method, order_count, amount_usd
    from {{ ref('daily_revenue') }}
)

select coalesce(e.order_date, a.order_date) as order_date,
       coalesce(e.payment_method, a.payment_method) as payment_method,
       e.order_count as expected_order_count, a.order_count,
       e.amount_usd as expected_amount_usd, a.amount_usd
from expected as e
full join actual as a
    on a.order_date = e.order_date and a.payment_method = e.payment_method
where e.order_count is distinct from a.order_count
   or e.amount_usd is distinct from a.amount_usd
