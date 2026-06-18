-- PostgreSQL initialization script for World Bank OLTP database
-- Database: worldbank_oltp

CREATE TABLE IF NOT EXISTS countries (
    country_code        TEXT PRIMARY KEY,
    country_name        TEXT NOT NULL,
    region_code         TEXT,
    region_name         TEXT,
    income_level_code   TEXT,
    income_level_name   TEXT,
    lending_type_code   TEXT,
    lending_type_name   TEXT,
    capital_city        TEXT,
    longitude           DOUBLE PRECISION,
    latitude            DOUBLE PRECISION,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS indicators (
    indicator_code  TEXT PRIMARY KEY,
    indicator_name  TEXT NOT NULL,
    source_id       TEXT,
    source_name     TEXT,
    created_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS indicator_values (
    id              BIGSERIAL PRIMARY KEY,
    country_code    TEXT NOT NULL REFERENCES countries(country_code),
    indicator_code  TEXT NOT NULL REFERENCES indicators(indicator_code),
    year            INTEGER NOT NULL,
    value           DOUBLE PRECISION NULL,
    unit            TEXT NULL,
    obs_status      TEXT NULL,
    decimal_places  INTEGER NULL,
    fetched_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (country_code, indicator_code, year)
);

CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id           BIGSERIAL PRIMARY KEY,
    source_name      TEXT NOT NULL,
    api_url          TEXT NOT NULL,
    date_range       TEXT NULL,
    started_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    finished_at      TIMESTAMP NULL,
    status           TEXT NOT NULL,
    records_fetched  INTEGER DEFAULT 0,
    records_inserted INTEGER DEFAULT 0,
    failed_step      INTEGER NULL,
    error_message    TEXT NULL
);

-- Index to speed up analytics queries
CREATE INDEX IF NOT EXISTS idx_indicator_values_country ON indicator_values (country_code);
CREATE INDEX IF NOT EXISTS idx_indicator_values_indicator ON indicator_values (indicator_code);
CREATE INDEX IF NOT EXISTS idx_indicator_values_year ON indicator_values (year);
CREATE INDEX IF NOT EXISTS idx_indicator_values_country_indicator ON indicator_values (country_code, indicator_code);
