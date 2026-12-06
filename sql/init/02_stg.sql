CREATE TABLE IF NOT EXISTS stg.exchange_rates_raw (
    id             BIGSERIAL PRIMARY KEY,
    rate_date      DATE          NOT NULL,
    base_currency  VARCHAR(3)    NOT NULL,
    quote_currency VARCHAR(3)    NOT NULL,
    rate           NUMERIC(18,6) NOT NULL,
    batch_id       TEXT          NOT NULL,
    loaded_at      TIMESTAMP     NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_stg_batch UNIQUE (rate_date, base_currency, quote_currency, batch_id)
);

CREATE INDEX IF NOT EXISTS idx_stg_rate_date ON stg.exchange_rates_raw (rate_date);
CREATE INDEX IF NOT EXISTS idx_stg_batch    ON stg.exchange_rates_raw (batch_id);