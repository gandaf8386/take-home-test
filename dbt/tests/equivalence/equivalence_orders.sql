{{ config(tags=['equivalence']) }}
{{ assert_relations_equal('core', 'orders', exclude_columns=['_dbt_updated_at']) }}
