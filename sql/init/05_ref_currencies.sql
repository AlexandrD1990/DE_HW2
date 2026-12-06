CREATE TABLE IF NOT EXISTS ref.currencies (
    code VARCHAR(3) PRIMARY KEY,
    name TEXT NOT NULL
);

INSERT INTO ref.currencies (code, name) VALUES
    ('USD','US Dollar'), ('EUR','Euro'), ('GBP','British Pound'),
    ('JPY','Japanese Yen'), ('CNY','Chinese Yuan'), ('CHF','Swiss Franc'),
    ('CAD','Canadian Dollar'), ('AUD','Australian Dollar')
ON CONFLICT (code) DO NOTHING;