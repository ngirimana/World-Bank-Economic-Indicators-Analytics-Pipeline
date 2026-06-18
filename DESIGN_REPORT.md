# Design Report: World Bank Economic Indicators Analytics Pipeline

---

## 1. Architecture Diagram

```mermaid
flowchart LR
    A[World Bank REST API] --> B[Python Ingestion]
    B --> C[(PostgreSQL OLTP)]
    C --> D[Python Replication]
    D --> E[(ClickHouse OLAP)]
    E --> F[dbt Staging Models]
    F --> G[dbt Mart Models]
    G --> H[Analytics-ready and ML-ready Datasets]
    I[Dagster Orchestration] --> B
    I --> D
    I --> F
    I --> G
```

---

## 2. Data Flow Explanation

### Step 1: API Ingestion (Python to PostgreSQL)

The `worldbank_client.py` module calls the World Bank V2 REST API using the
combined multi-indicator endpoint:

```
https://api.worldbank.org/v2/country/all/indicator/
  SP.POP.TOTL;NY.GDP.MKTP.CD;FP.CPI.TOTL.ZG;SL.UEM.TOTL.ZS;NY.GDP.PCAP.CD
  ?format=json&per_page=20000&date=2000:2024&source=2
```

The API returns a two-element JSON array:
- Element `[0]`: pagination metadata (`page`, `pages`, `total`, `per_page`)
- Element `[1]`: the record array

The client reads `pages` from metadata and loops through all pages automatically.
Each raw record is normalised (null-safe extraction of country code, name, indicator
code/name, year, value, obs_status, unit, decimals) and yielded as a dict.

The `postgres_loader.py` module:
1. Upserts dimension rows into `countries` and `indicators` tables (once per
   unique code seen per run).
2. Batch-inserts fact rows into `indicator_values` using `INSERT … ON CONFLICT DO UPDATE`
   (PostgreSQL upsert), guaranteeing idempotency.
3. Records run metadata in `ingestion_runs` (started, finished, record counts,
   status, errors).

### Step 2: Replication (PostgreSQL to ClickHouse)

The `clickhouse_loader.py` module:
1. Queries PostgreSQL for the distinct set of `(year, indicator_code)` values
   present in `indicator_values`.
2. Issues `ALTER TABLE … DELETE WHERE year IN (…) AND indicator_code IN (…)` in
   ClickHouse to wipe any existing rows for those combinations.
3. Streams all joined rows from PostgreSQL using a server-side cursor (memory-safe
   for large datasets).
4. Batch-inserts rows into `raw_worldbank_indicator_values` using the native
   ClickHouse driver.

This delete-then-insert pattern is the standard idempotency approach for
ClickHouse MergeTree tables (which do not support traditional upserts).

### Step 3: dbt Transformations (ClickHouse)

**Staging layer** (`stg_worldbank_indicator_values` VIEW):
- Trims whitespace from string columns.
- Casts `year` to `UInt16` and `value` to `Nullable(Float64)`.
- Derives a human-readable `indicator_label`.
- Adds an `is_aggregate` flag (True for non-sovereign entities such as income
  groups and regional aggregates).

**Mart layer: `mart_country_year_economy`** (TABLE, MergeTree):
- Pivots the five indicators into one row per `(country_code, year)` using
  conditional aggregation (`maxIf`).
- Produces a wide, analytics-ready table consumable by BI tools directly.

**Mart layer: `mart_economic_growth_features`** (TABLE, MergeTree):
- Builds on `mart_country_year_economy` to add ML feature engineering:
  - Year-over-year growth rates for population, GDP, GDP per capita.
  - 1-year lags for inflation, unemployment, GDP per capita.
  - 3-year rolling averages for GDP per capita, inflation, unemployment.
- Uses ClickHouse window functions (`lagInFrame` for lags, `avg()` for rolling
  averages) with an explicit named `WINDOW` clause.

### Step 4: Orchestration (Dagster)

Dagster coordinates the four ops in a single job (`worldbank_pipeline`):

```
ingest_worldbank_api_to_postgres
         ↓
replicate_postgres_to_clickhouse
         ↓
  run_dbt_transformations
         ↓
 validate_pipeline_outputs
```

A daily schedule (`0 2 * * * UTC`) allows fully automated refreshes.

---

## 3. Database Schema

### PostgreSQL (OLTP)

```
countries              indicators
──────────────────     ──────────────────
country_code  PK       indicator_code  PK
country_name           indicator_name
region_code            source_id
region_name            source_name
income_level_code
income_level_name
lending_type_code
lending_type_name
capital_city
longitude
latitude
created_at / updated_at

indicator_values
───────────────────────────────
id            BIGSERIAL PK
country_code  FK → countries
indicator_code FK → indicators
year
value
unit / obs_status / decimal_places
fetched_at
UNIQUE(country_code, indicator_code, year)

ingestion_runs
───────────────────────────────
run_id  PK
source_name / api_url
started_at / finished_at
status / records_fetched / records_inserted
error_message
```

### ClickHouse (OLAP)

```
raw_worldbank_indicator_values
───────────────────────────────────────
country_code / country_name
region_code  / region_name
income_level_code / income_level_name
indicator_code / indicator_name
year (UInt16)
value Nullable(Float64)
fetched_at / replicated_at

ENGINE = MergeTree()
PARTITION BY year
ORDER BY (indicator_code, country_code, year)
```

Partitioning by `year` allows efficient partition-level deletes during idempotent
reloads. Ordering by `(indicator_code, country_code, year)` optimises the most
common analytical query patterns (filter by indicator, scan a country's time series).

---

## 4. Technology Decisions

### Why PostgreSQL as OLTP?

PostgreSQL is the industry-standard relational database for transactional workloads:
- ACID guarantees protect the integrity of ingestion runs.
- `INSERT … ON CONFLICT DO UPDATE` enables clean idempotent loading without
  complex merge logic.
- Rich indexing (B-tree on FK columns) supports fast lookups during replication.
- The `ingestion_runs` audit table gives full lineage without a separate system.

### Why ClickHouse as OLAP?

ClickHouse is purpose-built for analytical workloads on large columnar datasets:
- Column-oriented storage compresses repeated string values (country/indicator codes)
  extremely efficiently.
- MergeTree partitioning by year allows single-partition deletes during reloads,
  with no full-table scans needed.
- ClickHouse window functions (`lagInFrame`, `avg() OVER`) provide the same
  analytical power as Snowflake/BigQuery, running entirely in-process.
- The HTTP interface (port 8123) is natively supported by `dbt-clickhouse`.

### Why dbt?

dbt separates the *what* (SQL business logic) from the *how* (materialisation
strategy, testing, documentation):

- Models are version-controlled SQL: reviewable, testable, and documentable.
- Built-in test framework (`not_null`, `accepted_values`, `unique`) catches data
  quality issues before downstream consumers see them.
- `ref()` and `source()` macros create a dependency graph dbt can compile and
  execute in the correct order.
- dbt-clickhouse translates standard dbt semantics (views, tables, incremental
  models) into ClickHouse DDL automatically.

### Why Dagster?

Dagster provides structured orchestration with strong observability:
- Op-level retry policies (`RetryPolicy(max_retries=2, delay=30)`) handle
  transient network failures without manual intervention.
- The asset graph / op dependency model makes the data lineage explicit and
  visualisable in the UI.
- Schedules + manual launch via the web UI covers both automated and ad-hoc runs.
- Dagster's typed inputs/outputs (using `In(Nothing)` for ordering without data
  passing) keep the ops composable without tight coupling.

---

## 5. Data Quality Strategy

| Check | Where | Mechanism |
|---|---|---|
| No duplicate (country, indicator, year) | PostgreSQL | `UNIQUE` constraint + upsert |
| No duplicate in ClickHouse | Replication | Delete-then-insert per year+indicator |
| Null-safe API parsing | Ingestion | `_safe_str`, `_safe_float`, `_safe_int` helpers |
| Schema-level type enforcement | ClickHouse DDL | `UInt16 year`, `Nullable(Float64) value` |
| Not-null checks on key columns | dbt tests | `not_null` on country_code, indicator_code, year |
| Indicator code allowlist | dbt tests | `accepted_values` test |
| Unique composite key | dbt tests | `unique` test on `concat(country_code, indicator_code, year)` |
| Row-count assertions | Dagster validation op | Assert PG, CH raw, and dbt mart all have > 0 rows |
| Ingestion audit trail | PostgreSQL | `ingestion_runs` table with status and counts |

---

## 6. Failure Handling Strategy

| Layer | Failure | Handling |
|---|---|---|
| API fetch | Network timeout / 5xx | `urllib3.Retry` with exponential backoff (5 retries, factor 2) |
| PostgreSQL load | Connection failure | Exception propagates; `ingestion_runs` updated to `failed` |
| ClickHouse replication | Mutation error | Logged as warning; idempotent retry is safe |
| dbt run | Model compilation error | Subprocess non-zero exit raises `RuntimeError`; Dagster marks op failed |
| Dagster op | Transient failure | `RetryPolicy(max_retries=2, delay=30)` retries automatically |
| Container restart | Service crash | `restart: unless-stopped` for long-running services |

---

## 7. Scaling Strategy

### Current baseline

- ~33,250 rows, 5 indicators, 25 years, ~266 entities.
- Single-node PostgreSQL + ClickHouse, full-reload on every run (~minutes).

### Short-term (10x, up to 300K rows)

- **Incremental loading in dbt**: Switch mart models to `materialized='incremental'`
  with `unique_key=(country_code, indicator_code, year)`. dbt-clickhouse will
  generate a `DELETE + INSERT` merge rather than a full table rebuild.
- **Incremental replication**: Track `max(fetched_at)` from the last run and only
  replicate new/changed rows.
- **Connection pooling**: Add PgBouncer in front of PostgreSQL for concurrent
  pipeline runs.

### Medium-term (100x, 3M+ rows, multiple data sources)

- **Partition pruning in ClickHouse**: Already in place (partition by year). Add
  additional sources partitioned by (source_id, year).
- **Dagster partitioned assets**: Define `DailyPartitionsDefinition` so each
  day's data is a separate materialisation unit, enabling parallel backfills.
- **Separate Dagster daemon**: Run `dagster-daemon` as an independent service for
  robust schedule/sensor execution, separate from the web server.
- **Object storage staging**: Land raw API responses as JSON in S3/GCS before
  loading into PostgreSQL. Enables replay without re-calling the API.

### Long-term (1000x, 30M+ rows, near-real-time)

- **ClickHouse cluster**: Enable ReplicatedMergeTree / Distributed tables for
  horizontal read scaling and fault tolerance.
- **CDC from PostgreSQL**: Replace the batch Python replication script with
  Debezium or PeerDB to stream changes from PostgreSQL WAL to ClickHouse in
  near-real-time.
- **dbt Cloud / Dagster Cloud**: Offload orchestration infrastructure to managed
  services; use dbt Semantic Layer for self-serve metrics.
- **Data contracts**: Enforce schemas between producer and consumer using Pandera
  (Python) or Great Expectations, with automated pipeline gates.
