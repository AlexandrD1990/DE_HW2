{{ config(
    materialized='incremental',
    unique_key=['rate_date', 'base_currency', 'quote_currency'],
    on_schema_change='sync_all_columns'
) }}

SELECT
    rate_date,
    base_currency,
    quote_currency,
    rate,
    NOW() AS updated_at
FROM {{ ref('stg_exchange_rates') }}

{% if is_incremental() %}
WHERE rate_date > (SELECT COALESCE(MAX(rate_date), '1900-01-01') FROM {{ this }})
{% endif %}