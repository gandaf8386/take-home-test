{#- Masked display name: upper-case first initial and last initial, e.g. "J. M.".
    Only one character of each name is kept, so a full surname from the source can never leak. -#}
{% macro mask_name(first_name, last_name) -%}
upper(left(trim({{ first_name }}), 1)) || '. ' || upper(left(trim({{ last_name }}), 1)) || '.'
{%- endmacro %}
