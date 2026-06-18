-- ClickHouse initialization script for World Bank analytics database
-- Database: worldbank_analytics

CREATE DATABASE IF NOT EXISTS worldbank_analytics;

CREATE TABLE IF NOT EXISTS worldbank_analytics.raw_worldbank_indicator_values
(
    country_code        String,
    country_name        String,
    region_code         String,
    region_name         String,
    income_level_code   String,
    income_level_name   String,
    indicator_code      String,
    indicator_name      String,
    year                UInt16,
    value               Nullable(Float64),
    fetched_at          DateTime,
    replicated_at       DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY year
ORDER BY (indicator_code, country_code, year)
SETTINGS index_granularity = 8192;
