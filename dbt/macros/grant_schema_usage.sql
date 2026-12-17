{#-
    on-run-end hook. dbt `+grants` issue GRANT SELECT on relations only; a role also needs USAGE on the schema
    to read them. Grants USAGE on the schemas of the current target (`_shadow` suffix on the shadow target)
    that exist at the end of the run:
      core, marts      -> analyst, pii_reader
      pii, snapshots   -> pii_reader
    raw, staging and seeds get no role grants (internal layers).
-#}
{% macro grant_schema_usage() %}
    {%- set suffix = '_shadow' if target.name == 'shadow' else '' -%}
    {%- set plan = [
        ('core', 'analyst, pii_reader'),
        ('marts', 'analyst, pii_reader'),
        ('pii', 'pii_reader'),
        ('snapshots', 'pii_reader'),
    ] -%}
    do $grant_usage$
    begin
    {%- for schema, roles in plan %}
        if exists (select 1 from pg_namespace where nspname = '{{ schema ~ suffix }}') then
            grant usage on schema {{ schema ~ suffix }} to {{ roles }};
        end if;
    {%- endfor %}
    end
    $grant_usage$;
{% endmacro %}
