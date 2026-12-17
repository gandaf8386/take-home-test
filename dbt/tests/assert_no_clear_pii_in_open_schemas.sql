-- Fails if any text column in analyst-facing models (core, marts) holds a whole-value email or phone number.
-- The email pattern matches case-insensitively (~*), so upper-case addresses are caught too.
-- Returns (relation, column_name, n) rows. A missing relation, or nothing scanned at all, is also a failure row.
-- depends_on: {{ ref('orders_events') }}
-- depends_on: {{ ref('payments_events') }}
-- depends_on: {{ ref('orders') }}
-- depends_on: {{ ref('payments') }}
-- depends_on: {{ ref('customers_history') }}
-- depends_on: {{ ref('customers_current') }}
-- depends_on: {{ ref('order_status_history') }}
-- depends_on: {{ ref('dim_customers') }}
-- depends_on: {{ ref('fct_orders') }}
-- depends_on: {{ ref('fct_payments') }}
-- depends_on: {{ ref('daily_revenue') }}
-- depends_on: {{ ref('revenue_reconciliation') }}
{% if execute %}
{% set checks = [] %}
{% for node in graph.nodes.values() if node.resource_type == 'model' and node.config.schema in ['core', 'marts'] %}
    {% set relation = adapter.get_relation(database=node.database, schema=node.schema, identifier=node.alias) %}
    {% if relation is none %}
        {% do checks.append("select '" ~ node.name ~ "' as relation, '<missing relation>' as column_name, 1 as n") %}
    {% else %}
        {% for col in adapter.get_columns_in_relation(relation) if col.is_string() %}
            {% do checks.append(
                "select '" ~ relation ~ "' as relation, '" ~ col.name ~ "' as column_name, count(*) as n from " ~ relation
                ~ " where \"" ~ col.name ~ "\" ~* '^[^@\s]+@[^@\s]+\.[a-z]{2,}$' or \"" ~ col.name ~ "\" ~ '^\+?[0-9]{9,15}$'"
            ) %}
        {% endfor %}
    {% endif %}
{% endfor %}
select * from (
    {% if checks | length > 0 %}{{ checks | join(' union all ') }}{% else %}select '<none>' as relation, '<no relations scanned>' as column_name, 1 as n{% endif %}
) leaks
where n > 0
{% else %}
select 1 where false
{% endif %}
