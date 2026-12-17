{#-
    Equivalence check: incremental build (dev, <schema>.<identifier>) vs full refresh (<schema>_shadow.<identifier>).
    Returns offending rows (a passing test returns none):
      side = 'only_incremental'  - row in dev, not in shadow
      side = 'only_full_refresh' - row in shadow, not in dev
      side = 'empty'             - either side has 0 rows (an empty comparison must not pass vacuously)
    Columns come from the dev relation minus exclude_columns (names the relation doesn't have are ignored).
    A missing relation on either side is a compilation error.
-#}
{% macro assert_relations_equal(schema, identifier, exclude_columns=[]) %}
    {%- if not execute -%}
        select null as side where false
    {%- else -%}
        {%- set shadow_schema = schema ~ '_shadow' -%}
        {%- set incremental = adapter.get_relation(database=target.database, schema=schema, identifier=identifier) -%}
        {%- set full_refresh = adapter.get_relation(database=target.database, schema=shadow_schema, identifier=identifier) -%}
        {%- if incremental is none -%}
            {{ exceptions.raise_compiler_error("assert_relations_equal: relation " ~ schema ~ "." ~ identifier ~ " does not exist") }}
        {%- endif -%}
        {%- if full_refresh is none -%}
            {{ exceptions.raise_compiler_error("assert_relations_equal: relation " ~ shadow_schema ~ "." ~ identifier ~ " does not exist") }}
        {%- endif -%}
        {%- set excluded = exclude_columns | map('lower') | list -%}
        {%- set cols = [] -%}
        {%- for col in adapter.get_columns_in_relation(incremental) -%}
            {%- if col.name | lower not in excluded -%}
                {%- do cols.append(adapter.quote(col.name)) -%}
            {%- endif -%}
        {%- endfor -%}
        {%- set col_list = cols | join(', ') -%}

with incremental as (
    select {{ col_list }} from {{ incremental }}
),

full_refresh as (
    select {{ col_list }} from {{ full_refresh }}
),

only_incremental as (
    select {{ col_list }} from incremental
    except all
    select {{ col_list }} from full_refresh
),

only_full_refresh as (
    select {{ col_list }} from full_refresh
    except all
    select {{ col_list }} from incremental
)

select 'only_incremental' as side, {{ col_list }} from only_incremental
union all
select 'only_full_refresh' as side, {{ col_list }} from only_full_refresh
union all
select 'empty' as side, i.*
from (select 1) as one
left join incremental as i on false
where not exists (select 1 from incremental) or not exists (select 1 from full_refresh)
    {%- endif -%}
{% endmacro %}
