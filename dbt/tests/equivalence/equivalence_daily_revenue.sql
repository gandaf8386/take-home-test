{{ config(tags=['equivalence']) }}
{{ assert_relations_equal('marts', 'daily_revenue', exclude_columns=['_dbt_updated_at']) }}
