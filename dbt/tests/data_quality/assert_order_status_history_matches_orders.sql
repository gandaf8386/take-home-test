-- order_status_history and fct_orders are built separately from the same events; they must agree:
-- every order has a history, and the current period's status equals the order's status.
select o.order_id, o.status as order_status, h.status as history_status
from {{ ref('fct_orders') }} as o
left join {{ ref('order_status_history') }} as h
    on h.order_id = o.order_id and h.is_current
where h.order_id is null
   or h.status is distinct from o.status
