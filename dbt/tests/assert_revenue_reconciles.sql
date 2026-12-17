-- Every day and payment method where we differ from Finance. Warn, not error: the known differences
-- (the 13 Apr payments outage, see README) are reported on every run without blocking the build.
{{ config(severity='warn') }}
select * from {{ ref('revenue_reconciliation') }} where not is_match
