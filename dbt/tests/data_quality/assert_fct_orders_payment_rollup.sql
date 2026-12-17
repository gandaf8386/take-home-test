-- fct_orders.payment_count / paid_amount_usd must equal a re-aggregation of fct_payments.
with rollup as (
    select order_id,
           count(*) as payment_count,
           coalesce(sum(amount_usd) filter (where status = 'success'), 0) as paid_amount_usd
    from {{ ref('fct_payments') }}
    group by order_id
)

select o.order_id,
       o.payment_count, coalesce(r.payment_count, 0) as expected_payment_count,
       o.paid_amount_usd, coalesce(r.paid_amount_usd, 0) as expected_paid_amount_usd
from {{ ref('fct_orders') }} as o
left join rollup as r on r.order_id = o.order_id
where o.payment_count <> coalesce(r.payment_count, 0)
   or o.paid_amount_usd <> coalesce(r.paid_amount_usd, 0)
