CREATE TABLE IF NOT EXISTS meta.etl_watermark (
    pipeline       TEXT PRIMARY KEY,
    last_rate_date DATE,
    updated_at     TIMESTAMP NOT NULL DEFAULT NOW()
);

INSERT INTO meta.etl_watermark (pipeline, last_rate_date)
VALUES ('frankfurter_rates', NULL)
ON CONFLICT (pipeline) DO NOTHING;