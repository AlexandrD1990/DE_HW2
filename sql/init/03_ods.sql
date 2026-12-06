CREATE TABLE IF NOT EXISTS ods.exchange_rates (
    rate_date      DATE          NOT NULL,
    base_currency  VARCHAR(3)    NOT NULL,
    quote_currency VARCHAR(3)    NOT NULL,
    rate           NUMERIC(18,6) NOT NULL,
    updated_at     TIMESTAMP     NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_ods_exchange_rates PRIMARY KEY (rate_date, base_currency, quote_currency)
);

CREATE INDEX IF NOT EXISTS idx_ods_rate_date ON ods.exchange_rates (rate_date);