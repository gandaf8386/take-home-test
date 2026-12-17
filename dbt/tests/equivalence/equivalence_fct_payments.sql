{{ config(tags=['equivalence']) }}
{{ assert_relations_equal('marts', 'fct_payments', exclude_columns=['_dbt_updated_at']) }}
