CREATE TABLE IF NOT EXISTS ods.exchange_rates_history (
    id              BIGSERIAL PRIMARY KEY,
    rate_date       DATE          NOT NULL,
    base_currency   VARCHAR(3)    NOT NULL,
    quote_currency  VARCHAR(3)    NOT NULL,
    rate            NUMERIC(18,6) NOT NULL,
    valid_from      TIMESTAMP     NOT NULL DEFAULT NOW(),
    valid_to        TIMESTAMP,
    is_current      BOOLEAN       NOT NULL DEFAULT TRUE,
    CONSTRAINT uq_ods_history_current UNIQUE (rate_date, base_currency, quote_currency, is_current)
        DEFERRABLE INITIALLY DEFERRED
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_ods_history_one_current
    ON ods.exchange_rates_history (rate_date, base_currency, quote_currency)
    WHERE is_current = TRUE;

CREATE INDEX IF NOT EXISTS idx_ods_history_key
    ON ods.exchange_rates_history (rate_date, base_currency, quote_currency);