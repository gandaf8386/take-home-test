{{ config(warn_if='>0', error_if='>150') }}
-- Threshold: any row warns; more than 150 fails the build (about 5% of orders unpaid means a payments outage bigger than D14).
-- Business rule: an order that progressed past 'placed' (shipped, completed, return_pending, returned)
-- was paid, so it should have at least one successful payment. Missing payments mean lost revenue
-- in the warehouse; today these are the orders hit by the 13 Apr payments CDC outage (D14).
select o.order_id, o.status, o.created_at
from {{ ref('fct_orders') }} as o
where not o.is_deleted
  and not coalesce(o.is_test_customer, false)
  and o.status <> 'placed'
  and not exists (
      select 1 from {{ ref('fct_payments') }} as p
      where p.order_id = o.order_id and p.status = 'success'
  )
