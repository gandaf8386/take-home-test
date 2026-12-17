-- SCD2 / status-history integrity: every key has exactly one current row,
-- and is_current is true exactly when valid_to is null.
with customers as (
    select 'customers_history' as model, customer_id::text as entity_id,
           count(*) filter (where is_current) as current_rows,
           count(*) filter (where is_current <> (valid_to is null)) as flag_mismatches
    from {{ ref('customers_history') }}
    group by customer_id
),

order_status as (
    select 'order_status_history' as model, order_id::text as entity_id,
           count(*) filter (where is_current) as current_rows,
           count(*) filter (where is_current <> (valid_to is null)) as flag_mismatches
    from {{ ref('order_status_history') }}
    group by order_id
)

select * from customers where current_rows <> 1 or flag_mismatches > 0
union all
select * from order_status where current_rows <> 1 or flag_mismatches > 0
