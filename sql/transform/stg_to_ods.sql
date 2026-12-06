INSERT INTO ods.exchange_rates
    (rate_date, base_currency, quote_currency, rate, updated_at)
SELECT rate_date, base_currency, quote_currency, rate, NOW()
FROM stg.exchange_rates_raw
WHERE batch_id = :batch_id
  AND (:watermark::date IS NULL OR rate_date > :watermark::date)
ON CONFLICT (rate_date, base_currency, quote_currency)
DO UPDATE SET
    rate = EXCLUDED.rate,
    updated_at = NOW()
WHERE ods.exchange_rates.rate IS DISTINCT FROM EXCLUDED.rate;