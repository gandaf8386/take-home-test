with payments as (select * from {{ ref('payments') }}),

orders as (select * from {{ ref('fct_orders') }})

select
    p.payment_id::bigint as payment_id,
    p.order_id::bigint as order_id,
    o.customer_id::bigint as customer_id,
    o.order_date::date as order_date,
    p.payment_method::text as payment_method,
    p.gateway::text as gateway,
    p.status::text as status,
    p.amount_cents::integer as amount_cents,
    (p.amount_cents / 100.0)::numeric(12,2) as amount_usd,
    p.created_at::timestamptz as created_at,
    (p.status = 'success' and not p.is_deleted and coalesce(o.is_revenue_eligible, false))::boolean as is_revenue
from payments p
left join orders o on o.order_id = p.order_id
