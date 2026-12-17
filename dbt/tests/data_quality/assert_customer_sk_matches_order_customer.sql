-- The point-in-time customer key on fct_orders must belong to the order's own customer, and
-- 'unknown' is only allowed when the customer really is missing from dim_customers.
with orders as (
    select order_id, customer_id, customer_sk from {{ ref('fct_orders') }}
),

dim as (
    select customer_sk, customer_id from {{ ref('dim_customers') }}
)

select o.order_id, o.customer_id, o.customer_sk, d.customer_id as dim_customer_id
from orders as o
left join dim as d on d.customer_sk = o.customer_sk
where (o.customer_sk <> 'unknown' and d.customer_id is distinct from o.customer_id)
   or (o.customer_sk = 'unknown' and exists (
           select 1 from dim as d2 where d2.customer_id = o.customer_id))
