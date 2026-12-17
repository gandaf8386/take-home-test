-- The current-state models must agree with an independent LSN-ordered replay of the event logs
-- (spec section 9): per id, the winner is the event with the highest lsn (then kafka_offset).
-- Returns offending (id, is_deleted, _lsn) rows found on either side only.
with orders_expected as (
    select distinct on (order_id) order_id as id, is_delete as is_deleted, lsn as _lsn
    from {{ ref('orders_events') }}
    order by order_id, lsn desc, kafka_offset desc
),
orders_actual as (
    select order_id as id, is_deleted, _lsn from {{ ref('orders') }}
),
payments_expected as (
    select distinct on (payment_id) payment_id as id, is_delete as is_deleted, lsn as _lsn
    from {{ ref('payments_events') }}
    order by payment_id, lsn desc, kafka_offset desc
),
payments_actual as (
    select payment_id as id, is_deleted, _lsn from {{ ref('payments') }}
)

(select 'orders' as model, 'missing_or_wrong_in_model' as issue, * from (select * from orders_expected except select * from orders_actual) d)
union all
(select 'orders', 'unexpected_in_model', * from (select * from orders_actual except select * from orders_expected) d)
union all
(select 'payments', 'missing_or_wrong_in_model', * from (select * from payments_expected except select * from payments_actual) d)
union all
(select 'payments', 'unexpected_in_model', * from (select * from payments_actual except select * from payments_expected) d)
