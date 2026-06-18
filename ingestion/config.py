"""Central configuration loaded from environment variables."""

import os

# World Bank API
WB_BASE_URL = os.environ.get(
    "WB_BASE_URL",
    "https://api.worldbank.org/v2"
)
WB_INDICATORS = [
    "SP.POP.TOTL",
    "NY.GDP.MKTP.CD",
    "FP.CPI.TOTL.ZG",
    "SL.UEM.TOTL.ZS",
    "NY.GDP.PCAP.CD",
]
WB_DATE_RANGE = os.environ.get("WB_DATE_RANGE", "2000:2024")
WB_PER_PAGE = int(os.environ.get("WB_PER_PAGE", "20000"))
WB_SOURCE_ID = os.environ.get("WB_SOURCE_ID", "2")
WB_REQUEST_TIMEOUT = int(os.environ.get("WB_REQUEST_TIMEOUT", "60"))
WB_MAX_RETRIES = int(os.environ.get("WB_MAX_RETRIES", "5"))
# How many years back to re-fetch in incremental mode (covers revisions to prior year)
WB_INCREMENTAL_LOOKBACK_YEARS = int(os.environ.get("WB_INCREMENTAL_LOOKBACK_YEARS", "2"))

# PostgreSQL
PG_HOST = os.environ.get("POSTGRES_HOST", "postgres")
PG_PORT = int(os.environ.get("POSTGRES_PORT", "5432"))
PG_DB = os.environ.get("POSTGRES_DB", "worldbank_oltp")
PG_USER = os.environ.get("POSTGRES_USER", "worldbank")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "worldbank_pass")

# dbt
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/dbt")
DBT_PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", "/dbt")

# ClickHouse
CH_HOST = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", "9000"))
CH_DB = os.environ.get("CLICKHOUSE_DB", "worldbank_analytics")
CH_USER = os.environ.get("CLICKHOUSE_USER", "default")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "")
CH_HTTP_PORT = int(os.environ.get("CLICKHOUSE_HTTP_PORT", "8123"))
