{{ config(materialized='incremental', incremental_strategy='merge', unique_key='payment_id', on_schema_change='append_new_columns') }}

{{ cdc_current_state(ref('payments_events'), 'payment_id', ['order_id', 'payment_method', 'amount_cents', 'status', 'gateway', 'created_at', 'updated_at']) }}
