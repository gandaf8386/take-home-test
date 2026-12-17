{{ config(materialized='incremental', incremental_strategy='merge', unique_key='order_id', on_schema_change='append_new_columns') }}

{{ cdc_current_state(ref('orders_events'), 'order_id', ['customer_id', 'status', 'created_at', 'updated_at']) }}
