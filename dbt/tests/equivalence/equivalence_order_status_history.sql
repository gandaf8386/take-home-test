{{ config(tags=['equivalence']) }}
{{ assert_relations_equal('core', 'order_status_history', exclude_columns=['_dbt_updated_at']) }}
