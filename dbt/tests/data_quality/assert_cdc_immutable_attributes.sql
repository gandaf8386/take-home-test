{{ config(warn_if='>0', error_if='>10') }}
-- Threshold: any row warns; more than 10 fails the build (repeated re-keying would shift revenue between days or methods).
-- Attributes that must never change after creation. A change means the source
-- re-keyed a record (e.g. a payment moved to another order), which would shift revenue
-- between days or methods without any status change.
select 'order' as entity, order_id as entity_id, 'created_at' as attribute
from {{ ref('orders_events') }} where not is_delete
group by order_id having count(distinct created_at) > 1
union all
select 'order', order_id, 'customer_id'
from {{ ref('orders_events') }} where not is_delete
group by order_id having count(distinct customer_id) > 1
union all
select 'payment', payment_id, 'order_id'
from {{ ref('payments_events') }} where not is_delete
group by payment_id having count(distinct order_id) > 1
union all
select 'payment', payment_id, 'amount_cents'
from {{ ref('payments_events') }} where not is_delete
group by payment_id having count(distinct amount_cents) > 1
union all
select 'payment', payment_id, 'payment_method'
from {{ ref('payments_events') }} where not is_delete
group by payment_id having count(distinct payment_method) > 1
