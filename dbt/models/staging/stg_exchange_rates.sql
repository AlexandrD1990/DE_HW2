{{ config(materialized='view') }}

SELECT
    rate_date,
    base_currency,
    quote_currency,
    rate,
    batch_id,
    loaded_at
FROM {{ source('raw', 'exchange_rates_raw') }}