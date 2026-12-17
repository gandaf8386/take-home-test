with orders as (
    select * from {{ ref('orders') }}
),

customers as (
    select customer_id, is_test from {{ ref('customers_current') }}
),

dim as (
    select customer_id, customer_sk, valid_from, valid_to
    from {{ ref('dim_customers') }}
    where customer_id is not null
),

payment_totals as (
    select
        order_id,
        count(*) as payment_count,
        coalesce(sum(case when status = 'success' then (amount_cents / 100.0)::numeric(12,2) end), 0) as paid_amount_usd
    from {{ ref('payments') }}
    group by order_id
),

earliest_version as (
    select distinct on (customer_id) customer_id, customer_sk
    from dim
    order by customer_id, valid_from
),

joined as (
    select
        o.order_id,
        o.customer_id,
        coalesce(pit.customer_sk, ev.customer_sk, 'unknown') as customer_sk,
        o.status,
        o.created_at,
        o.is_deleted,
        coalesce(c.is_test, false) as is_test_customer,
        coalesce(p.payment_count, 0) as payment_count,
        coalesce(p.paid_amount_usd, 0) as paid_amount_usd
    from orders o
    left join dim pit
        on pit.customer_id = o.customer_id
        and pit.valid_from <= o.created_at
        and o.created_at < coalesce(pit.valid_to, 'infinity'::timestamptz)
    left join earliest_version ev on ev.customer_id = o.customer_id
    left join customers c on c.customer_id = o.customer_id
    left join payment_totals p on p.order_id = o.order_id
)

select
    order_id::bigint as order_id,
    customer_id::bigint as customer_id,
    customer_sk::text as customer_sk,
    status::text as status,
    created_at::timestamptz as created_at,
    (created_at at time zone 'UTC')::date as order_date,
    is_deleted::boolean as is_deleted,
    is_test_customer::boolean as is_test_customer,
    payment_count::bigint as payment_count,
    paid_amount_usd::numeric(12,2) as paid_amount_usd,
    (not is_deleted and status <> 'returned' and not is_test_customer)::boolean as is_revenue_eligible
from joined
