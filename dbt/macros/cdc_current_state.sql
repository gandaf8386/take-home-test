{#- Current state per id from a CDC event log (spec section 9, "Core: current state", steps 1-5).
    State (is_deleted, deleted_at, _lsn, _last_event_id) comes from the highest-LSN candidate; business values come
    from the highest-_values_lsn candidate that carries values. Incremental runs add the stored row of each touched id
    as one more candidate, so a late or stale event gives the same result as a full refresh.
    Output: id_column, value_columns, is_deleted, deleted_at, _lsn, _values_lsn, _last_event_id, _last_ingested_at,
    _dbt_updated_at. -#}
{% macro cdc_current_state(events_relation, id_column, value_columns) %}
with new_events as (
    select
        {{ id_column }},
        {%- for c in value_columns %}
        {{ c }},
        {%- endfor %}
        is_delete,
        case when is_delete then source_ts end as deleted_at,
        lsn,
        kafka_offset,
        event_id,
        ingested_at,
        case when is_delete then null else lsn end as values_lsn
    from {{ events_relation }}
    {% if is_incremental() %}
    where ingested_at > coalesce((select max(_last_ingested_at) from {{ this }}), '-infinity'::timestamptz) - interval '{{ var("cdc_lookback_days") }} days'
    {% endif %}
),

candidates as (
    {%- set candidate_columns = [id_column] + value_columns + ['is_delete', 'deleted_at', 'lsn', 'kafka_offset', 'event_id', 'ingested_at', 'values_lsn'] %}
    select {{ candidate_columns | join(', ') }}
    from new_events
    {% if is_incremental() %}
    union all
    -- stored state of each touched id, as one more candidate (column names match new_events one for one)
    select
        {{ id_column }} as {{ id_column }},
        {%- for c in value_columns %}
        {{ c }} as {{ c }},
        {%- endfor %}
        is_deleted as is_delete,
        deleted_at as deleted_at,
        _lsn as lsn,
        null::bigint as kafka_offset,
        _last_event_id as event_id,
        _last_ingested_at as ingested_at,
        _values_lsn as values_lsn
    from {{ this }}
    where {{ id_column }} in (select {{ id_column }} from new_events)
    {% endif %}
),

state as (
    -- winner per id: highest lsn, then kafka_offset (never source_ts / ingested_at)
    select distinct on ({{ id_column }})
        {{ id_column }},
        is_delete,
        deleted_at,
        lsn,
        event_id
    from candidates
    order by {{ id_column }}, lsn desc, kafka_offset desc nulls last
),

vals as (
    -- latest business values per id, among candidates that carry values
    select distinct on ({{ id_column }})
        {{ id_column }},
        {%- for c in value_columns %}
        {{ c }},
        {%- endfor %}
        values_lsn
    from candidates
    where values_lsn is not null
    order by {{ id_column }}, values_lsn desc, kafka_offset desc nulls last
),

agg as (
    select {{ id_column }}, max(ingested_at) as last_ingested_at
    from candidates
    group by {{ id_column }}
)

select
    state.{{ id_column }},
    {%- for c in value_columns %}
    vals.{{ c }},
    {%- endfor %}
    state.is_delete as is_deleted,
    state.deleted_at,
    state.lsn as _lsn,
    vals.values_lsn as _values_lsn,
    state.event_id as _last_event_id,
    agg.last_ingested_at as _last_ingested_at,
    now() as _dbt_updated_at
from state
join agg on agg.{{ id_column }} = state.{{ id_column }}
left join vals on vals.{{ id_column }} = state.{{ id_column }}
{% endmacro %}
