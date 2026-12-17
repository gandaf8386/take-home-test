{{ config(tags=['equivalence']) }}
{{ assert_relations_equal('core', 'payments', exclude_columns=['_dbt_updated_at']) }}
