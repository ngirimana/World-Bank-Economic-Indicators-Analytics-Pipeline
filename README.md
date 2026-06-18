# World Bank Economic Indicators Analytics Pipeline

An end-to-end analytics engineering pipeline that ingests World Bank economic data,
loads it into PostgreSQL, replicates it into ClickHouse, and transforms it using dbt,
all orchestrated by Dagster and containerised with Docker Compose.

---

## Architecture Overview

```text
World Bank REST API
        │
        ▼
  Python Ingestion  ──────────►  PostgreSQL (OLTP)
                                       │
                                       ▼
                               Python Replication
                                       │
                                       ▼
                              ClickHouse (OLAP)
                                       │
                              ┌────────┴────────┐
                              ▼                 ▼
                       dbt Staging         dbt Marts
                     (stg_worldbank_   (mart_country_year_economy,
                    indicator_values)   mart_economic_growth_features)
                              │
                              ▼
                   Analytics / ML-ready datasets

Dagster orchestrates every step above.
```

---

## Data Source

| Field | Value |
| --- | --- |
| Provider | World Bank World Development Indicators (WDI) |
| Authentication | **None required** (public REST API) |
| Base URL | `https://api.worldbank.org/v2` |
| Full URL | `https://api.worldbank.org/v2/country/all/indicator/SP.POP.TOTL;NY.GDP.MKTP.CD;FP.CPI.TOTL.ZG;SL.UEM.TOTL.ZS;NY.GDP.PCAP.CD?format=json&per_page=20000&date=2000:2024&source=2` |
| Date range | 2000 – 2024 |
| Indicators | SP.POP.TOTL, NY.GDP.MKTP.CD, FP.CPI.TOTL.ZG, SL.UEM.TOTL.ZS, NY.GDP.PCAP.CD |
| Expected volume | ~33,250 records (≈ 266 entities × 25 years × 5 indicators, with NULLs for missing observations) |

---

## Prerequisites

- Docker ≥ 24
- Docker Compose ≥ 2.20
- Internet access (to reach `api.worldbank.org`)

---

## Quick Start

### 1. Clone and configure

```bash
git clone <repo-url>
cd worldbank-pipeline

cp .env.example .env   # defaults work out of the box
```

### 2. Run everything with one command

```bash
docker compose up --build
```

This will:

1. Start PostgreSQL and ClickHouse (with schema initialisation).
2. Build and run the ingestion container which executes the full pipeline:
   - **Step 1**: Fetch World Bank API and load into PostgreSQL (33,250 rows)
   - **Step 2**: Replicate PostgreSQL to ClickHouse
   - **Step 3**: Run dbt staging and mart models
3. Start the Dagster web server on <http://localhost:3000>.

> **Note:** The `ingestion` service exits after the pipeline completes. That is expected. Watch its logs:
>
> ```bash
> docker compose logs -f ingestion
> ```

### 3. Re-run the pipeline manually

```bash
# Full reload (safe to repeat, all steps are idempotent)
docker compose run --rm ingestion python run_pipeline.py

# Incremental: only fetch the last 2 years, replicate those years, rebuild marts
docker compose run --rm ingestion python run_pipeline.py --incremental

# Auto-resume: reads ingestion_runs to find where the last run failed and picks up there
docker compose run --rm ingestion python run_pipeline.py --resume

# Manual step override (when you know which step to start from)
docker compose run --rm ingestion python run_pipeline.py --from-step 2   # skip API fetch
docker compose run --rm ingestion python run_pipeline.py --from-step 3   # dbt only

# Combine incremental with resume
docker compose run --rm ingestion python run_pipeline.py --incremental --from-step 2
```

| Flag | What it does |
| --- | --- |
| *(none)* | Full load: all years 2000–2024 |
| `--incremental` | Fetches last 2 years only (set `WB_INCREMENTAL_LOOKBACK_YEARS` in `.env` to change) |
| `--resume` | Looks up the last failed run in `ingestion_runs`, restores its step and date range automatically |
| `--from-step 2` | Manually skip to ClickHouse replication |
| `--from-step 3` | Manually skip to dbt only |

---

## Dagster: Trigger the Pipeline Manually

1. Open <http://localhost:3000> in your browser.
2. Click **Jobs** in the left sidebar.
3. Click **worldbank_pipeline**.
4. Click **Materialize All** or **Launch Run**.
5. Watch the run graph update in real-time.

The Dagster job runs these four ops in sequence:

```text
ingest_worldbank_api_to_postgres
         │
         ▼
replicate_postgres_to_clickhouse
         │
         ▼
  run_dbt_transformations
         │
         ▼
 validate_pipeline_outputs
```

To resume a Dagster job from failure: go to **Runs** → click the failed run → **Re-execute → From Failure**.

---

## Validation Queries

### PostgreSQL

Connect with:

```bash
docker compose exec postgres psql -U worldbank -d worldbank_oltp
```

```sql
-- Total indicator rows loaded
SELECT COUNT(*) AS total_rows FROM indicator_values;

-- Number of distinct countries / aggregates
SELECT COUNT(*) AS country_count FROM countries;

-- Number of distinct indicators
SELECT COUNT(*) AS indicator_count FROM indicators;

-- Row count per indicator
SELECT indicator_code, COUNT(*) AS rows
FROM indicator_values
GROUP BY indicator_code
ORDER BY indicator_code;

-- Null percentage per indicator
SELECT
    indicator_code,
    COUNT(*) AS total,
    SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) AS nulls,
    ROUND(
        100.0 * SUM(CASE WHEN value IS NULL THEN 1 ELSE 0 END) / COUNT(*), 2
    ) AS null_pct
FROM indicator_values
GROUP BY indicator_code
ORDER BY indicator_code;

-- Check for duplicates (should return 0)
SELECT country_code, indicator_code, year, COUNT(*) AS cnt
FROM indicator_values
GROUP BY country_code, indicator_code, year
HAVING COUNT(*) > 1
LIMIT 10;

-- Ingestion run log (includes failed_step for --resume)
SELECT run_id, status, failed_step, date_range, records_fetched, records_inserted, started_at
FROM ingestion_runs
ORDER BY started_at DESC;
```

### ClickHouse

Connect with:

```bash
docker compose exec clickhouse clickhouse-client --database worldbank_analytics
```

```sql
-- Total rows in raw replication table
SELECT COUNT(*) FROM worldbank_analytics.raw_worldbank_indicator_values;

-- Rows per year
SELECT year, COUNT(*) AS rows
FROM worldbank_analytics.raw_worldbank_indicator_values
GROUP BY year
ORDER BY year;

-- Rows per indicator
SELECT indicator_code, COUNT(*) AS rows
FROM worldbank_analytics.raw_worldbank_indicator_values
GROUP BY indicator_code
ORDER BY indicator_code;

-- Sample rows from raw table
SELECT *
FROM worldbank_analytics.raw_worldbank_indicator_values
WHERE country_code = 'RWA'
ORDER BY indicator_code, year
LIMIT 20;

-- mart_country_year_economy sample
-- Note: dbt-clickhouse maps schemas to separate ClickHouse databases
SELECT *
FROM worldbank_analytics_marts.mart_country_year_economy
WHERE country_code = 'RWA'
ORDER BY year
LIMIT 10;

-- mart_economic_growth_features sample
SELECT
    country_code, country_name, year,
    gdp_per_capita_current_usd,
    gdp_per_capita_growth_pct,
    rolling_3_year_avg_gdp_per_capita,
    inflation_annual_pct
FROM worldbank_analytics_marts.mart_economic_growth_features
WHERE country_code = 'RWA'
ORDER BY year;

-- Check for duplicates in raw table (should return 0)
SELECT country_code, indicator_code, year, COUNT(*) AS cnt
FROM worldbank_analytics.raw_worldbank_indicator_values
GROUP BY country_code, indicator_code, year
HAVING cnt > 1
LIMIT 10;

-- Null percentage per indicator in raw table
SELECT
    indicator_code,
    count() AS total,
    countIf(value IS NULL) AS nulls,
    round(100.0 * countIf(value IS NULL) / count(), 2) AS null_pct
FROM worldbank_analytics.raw_worldbank_indicator_values
GROUP BY indicator_code
ORDER BY indicator_code;

-- List all ClickHouse databases created by the pipeline
SHOW DATABASES;
-- worldbank_analytics          (raw replication table)
-- worldbank_analytics_staging  (dbt staging view)
-- worldbank_analytics_marts    (dbt mart tables)
```

---

## How to Validate dbt Models Built Successfully

Run dbt tests manually:

```bash
docker compose exec dagster bash -c "
  dbt test \
    --project-dir /dbt \
    --profiles-dir /dbt \
    --target dev \
    --log-path /tmp/dbt-t \
    --target-path /tmp/dbt-t
"
```

Or check ClickHouse for the mart tables:

```sql
-- dbt-clickhouse maps dbt schemas to separate ClickHouse databases
SHOW TABLES IN worldbank_analytics_marts;
-- mart_country_year_economy
-- mart_economic_growth_features

SHOW TABLES IN worldbank_analytics_staging;
-- stg_worldbank_indicator_values  (view)
```

---

## Project Structure

```text
.
├── docker-compose.yml          # All services
├── .env.example                # Environment variable template
├── README.md                   # This file
├── DESIGN_REPORT.md            # Architecture and design decisions
├── ingestion/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py               # Environment-driven config
│   ├── worldbank_client.py     # Paginated API client with retry
│   ├── postgres_loader.py      # Idempotent PostgreSQL loader
│   ├── clickhouse_loader.py    # Idempotent ClickHouse replication
│   └── run_pipeline.py         # Standalone entrypoint (--incremental, --resume, --from-step)
├── orchestration/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── definitions.py          # Dagster ops, job, schedule
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/
│       │   ├── stg_worldbank_indicator_values.sql
│       │   └── schema.yml
│       └── marts/
│           ├── mart_country_year_economy.sql
│           ├── mart_economic_growth_features.sql
│           └── schema.yml
└── sql/
    ├── postgres_init.sql       # Auto-runs on postgres first start
    └── clickhouse_init.sql     # Auto-runs on clickhouse first start
```

---

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `ingestion` exits immediately with connection error | PostgreSQL or ClickHouse not ready yet. Run `docker compose up --build` again; healthchecks enforce ordering. |
| `dbt run` fails with `Table does not exist` | Ensure ingestion and replication completed first. Check `docker compose logs ingestion`. |
| ClickHouse `ALTER TABLE DELETE` permission error | Make sure `CLICKHOUSE_USER=default` and the table exists (ClickHouse init ran). |
| Dagster shows `ModuleNotFoundError` for ingestion code | Ensure `PYTHONPATH=/ingestion` is set in the dagster service (already in docker-compose). |
| Port 5432 or 8123 already in use | Change the host port mapping in `docker-compose.yml` (e.g., `"5433:5432"`). |
| `--resume` says no failed run found | The last run succeeded or `failed_step` was not recorded. Use `--from-step` instead. |

---

## Known Trade-offs

1. **Two-page API fetch**: The World Bank API returns ~33,250 rows across 2 pages at 20,000 per page. The client handles arbitrary pagination for larger datasets.
2. **ClickHouse mutation latency**: `ALTER TABLE DELETE` is asynchronous. A short `sleep(2)` is used after deletion to let the mutation propagate. On very slow machines this may need to be increased.
3. **dbt mart full rebuild**: The mart models rebuild fully on every run because window functions (`lagInFrame`, rolling averages) require all prior-year rows. At ~6,650 rows this takes under 1 second.
4. **Dagster without a separate daemon**: The Dagster web server also runs schedules in this single-container setup. A production deployment would separate the daemon.

---

## Future Scaling

See **DESIGN_REPORT.md** for the full scaling strategy.
