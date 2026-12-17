{#- Deduplicated CDC event log body (spec section 9). One row per event_id, first delivery wins.
    Incremental runs only append event_ids not already stored (never a merge). -#}
{% macro cdc_event_log(staging_relation) %}
with src as (
    select * from {{ staging_relation }}
    {% if is_incremental() %}
    where ingested_at > coalesce((select max(ingested_at) from {{ this }}), '-infinity'::timestamptz) - interval '{{ var("cdc_lookback_days") }} days'
    {% endif %}
),

deduped as (
    -- (ranked.r).* expands back to exactly the staging columns, without the helper rank column
    select (ranked.r).*
    from (
        select
            src as r,
            row_number() over (partition by src.event_id order by src.ingested_at, src.kafka_offset) as rn
        from src
    ) ranked
    where ranked.rn = 1
)

select * from deduped
{% if is_incremental() %}
where not exists (select 1 from {{ this }} t where t.event_id = deduped.event_id)
{% endif %}
{% endmacro %}
