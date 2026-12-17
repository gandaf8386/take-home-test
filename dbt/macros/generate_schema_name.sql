{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set base = custom_schema_name | trim if custom_schema_name is not none else target.schema -%}
    {%- if target.name == 'shadow' -%}
        {{ base }}_shadow
    {%- else -%}
        {{ base }}
    {%- endif -%}
{%- endmacro %}
