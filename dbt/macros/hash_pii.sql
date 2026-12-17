{% macro hash_pii(expr) -%}
encode(sha256(convert_to('{{ var("pii_hash_salt") }}' || {{ expr }}, 'UTF8')), 'hex')
{%- endmacro %}
