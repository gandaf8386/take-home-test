{{ config(tags=['equivalence']) }}
{{ assert_relations_equal('core', 'payments_events', exclude_columns=['_dbt_updated_at']) }}
