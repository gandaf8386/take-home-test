{{ config(tags=['equivalence']) }}
{{ assert_relations_equal('marts', 'fct_orders', exclude_columns=['_dbt_updated_at', 'customer_sk']) }}
