{% macro column_or_null(relation, column_name, data_type) %}
    {#- Selects the column if it exists on the relation at run time, else a typed null.
        Guarded by execute so it compiles during `dbt parse`. -#}
    {%- set found = false -%}
    {%- if execute -%}
        {%- set existing = adapter.get_columns_in_relation(relation) | map(attribute='name') | map('lower') | list -%}
        {%- set found = column_name | lower in existing -%}
    {%- endif -%}
    {%- if found -%}
        {{ column_name }}::{{ data_type }} as {{ column_name }}
    {%- else -%}
        null::{{ data_type }} as {{ column_name }}
    {%- endif -%}
{% endmacro %}
