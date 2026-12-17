{# Return timestamptz so hard-delete timestamps match the timestamptz updated_at columns (avoids a dbt type warning). #}
{% macro postgres__snapshot_get_time() -%}
    now()
{%- endmacro %}
