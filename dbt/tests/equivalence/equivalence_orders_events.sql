{{ config(tags=['equivalence']) }}
{{ assert_relations_equal('core', 'orders_events', exclude_columns=['_dbt_updated_at']) }}
