{{ config(materialized='incremental', incremental_strategy='append', on_schema_change='append_new_columns') }}

{{ cdc_event_log(ref('stg_cdc__payments')) }}
