"""
Dagster definitions: assets, jobs, and schedules for the
World Bank Economic Indicators Analytics Pipeline.
"""

import logging
import os
import subprocess
import sys
import time

from dagster import (
    Definitions,
    In,
    Nothing,
    OpExecutionContext,
    RetryPolicy,
    job,
    op,
    schedule,
)

logger = logging.getLogger(__name__)

# ── Shared paths / environment ───────────────────────────────────────────────

INGESTION_DIR = os.environ.get("INGESTION_DIR", "/ingestion")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/dbt")
DBT_PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", "/dbt")

# ── Ops ──────────────────────────────────────────────────────────────────────


@op(
    name="ingest_worldbank_api_to_postgres",
    retry_policy=RetryPolicy(max_retries=2, delay=30),
    description="Fetch World Bank API data and load into PostgreSQL.",
)
def ingest_worldbank_api_to_postgres(context: OpExecutionContext) -> Nothing:
    context.log.info("Starting World Bank API ingestion …")
    # Import inline so the ingestion package is found via PYTHONPATH
    sys.path.insert(0, INGESTION_DIR)

    from worldbank_client import fetch_all_indicator_records
    from postgres_loader import finish_run, get_connection, load_records, start_run
    from config import WB_BASE_URL, WB_DATE_RANGE, WB_INDICATORS, WB_SOURCE_ID

    api_url = (
        f"{WB_BASE_URL}/country/all/indicator/"
        f"{';'.join(WB_INDICATORS)}"
        f"?format=json&per_page=20000&date={WB_DATE_RANGE}&source={WB_SOURCE_ID}"
    )

    tracking_conn = get_connection()
    run_id = start_run(tracking_conn, api_url)

    try:
        records = fetch_all_indicator_records()
        fetched, inserted = load_records(records)
        finish_run(tracking_conn, run_id, "success", fetched, inserted)
        context.log.info("Ingestion done: fetched=%s inserted=%s", fetched, inserted)
    except Exception as exc:
        finish_run(tracking_conn, run_id, "failed", 0, 0, str(exc))
        tracking_conn.close()
        raise
    finally:
        tracking_conn.close()


@op(
    name="replicate_postgres_to_clickhouse",
    ins={"after_ingest": In(Nothing)},
    retry_policy=RetryPolicy(max_retries=2, delay=10),
    description="Replicate indicator data from PostgreSQL into ClickHouse (idempotent).",
)
def replicate_postgres_to_clickhouse(context: OpExecutionContext) -> Nothing:
    context.log.info("Starting PostgreSQL → ClickHouse replication …")
    sys.path.insert(0, INGESTION_DIR)

    from clickhouse_loader import replicate_to_clickhouse

    rows = replicate_to_clickhouse()
    context.log.info("Replication complete: rows=%s", rows)


@op(
    name="run_dbt_transformations",
    ins={"after_replicate": In(Nothing)},
    retry_policy=RetryPolicy(max_retries=1, delay=10),
    description="Run dbt staging and mart models on ClickHouse.",
)
def run_dbt_transformations(context: OpExecutionContext) -> Nothing:
    context.log.info("Running dbt transformations …")

    env = {
        **os.environ,
        "CLICKHOUSE_HOST": os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
        "CLICKHOUSE_HTTP_PORT": os.environ.get("CLICKHOUSE_HTTP_PORT", "8123"),
        "CLICKHOUSE_USER": os.environ.get("CLICKHOUSE_USER", "default"),
        "CLICKHOUSE_PASSWORD": os.environ.get("CLICKHOUSE_PASSWORD", ""),
    }

    import tempfile
    with tempfile.TemporaryDirectory() as dbt_tmp:
        result = subprocess.run(
            [
                "dbt", "run",
                "--project-dir", DBT_PROJECT_DIR,
                "--profiles-dir", DBT_PROFILES_DIR,
                "--target", "dev",
                "--log-path", dbt_tmp,
                "--target-path", dbt_tmp,
            ],
            capture_output=True,
            text=True,
            env=env,
        )
    context.log.info("dbt stdout:\n%s", result.stdout)
    if result.returncode != 0:
        context.log.error("dbt stderr:\n%s", result.stderr)
        raise RuntimeError(f"dbt run failed (exit {result.returncode})")

    context.log.info("dbt transformations complete.")


@op(
    name="validate_pipeline_outputs",
    ins={"after_dbt": In(Nothing)},
    description="Run lightweight row-count checks across all pipeline stages.",
)
def validate_pipeline_outputs(context: OpExecutionContext) -> Nothing:
    sys.path.insert(0, INGESTION_DIR)

    import psycopg2
    from clickhouse_driver import Client
    from config import (
        CH_DB, CH_HOST, CH_PASSWORD, CH_PORT, CH_USER,
        PG_DB, PG_HOST, PG_PASSWORD, PG_PORT, PG_USER,
    )

    # PostgreSQL validation
    pg_conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    with pg_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM indicator_values")
        pg_rows = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM countries")
        pg_countries = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM indicators")
        pg_indicators = cur.fetchone()[0]
    pg_conn.close()

    context.log.info(
        "PostgreSQL: indicator_values=%s countries=%s indicators=%s",
        pg_rows, pg_countries, pg_indicators,
    )

    # ClickHouse raw validation
    ch = Client(host=CH_HOST, port=CH_PORT, database=CH_DB, user=CH_USER, password=CH_PASSWORD)
    ch_raw = ch.execute(f"SELECT COUNT(*) FROM {CH_DB}.raw_worldbank_indicator_values")[0][0]
    context.log.info("ClickHouse raw_worldbank_indicator_values: %s rows", ch_raw)

    # dbt mart validation
    # dbt creates schemas as separate ClickHouse databases: {db}_marts, {db}_staging
    marts_db = f"{CH_DB}_marts"
    mart_economy = ch.execute(f"SELECT COUNT(*) FROM {marts_db}.mart_country_year_economy")[0][0]
    mart_features = ch.execute(f"SELECT COUNT(*) FROM {marts_db}.mart_economic_growth_features")[0][0]
    context.log.info(
        "dbt marts: mart_country_year_economy=%s  mart_economic_growth_features=%s",
        mart_economy, mart_features,
    )

    assert pg_rows > 0, "No rows in PostgreSQL indicator_values!"
    assert ch_raw > 0, "No rows in ClickHouse raw table!"
    assert mart_economy > 0, "mart_country_year_economy is empty!"
    assert mart_features > 0, "mart_economic_growth_features is empty!"

    context.log.info("All validation checks passed.")


# ── Job ──────────────────────────────────────────────────────────────────────

@job(name="worldbank_pipeline")
def worldbank_pipeline():
    after_ingest = ingest_worldbank_api_to_postgres()
    after_replicate = replicate_postgres_to_clickhouse(after_ingest=after_ingest)
    after_dbt = run_dbt_transformations(after_replicate=after_replicate)
    validate_pipeline_outputs(after_dbt=after_dbt)


# ── Schedule (daily at 02:00 UTC) ────────────────────────────────────────────

@schedule(
    cron_schedule="0 2 * * *",
    job=worldbank_pipeline,
    execution_timezone="UTC",
)
def daily_worldbank_schedule(_context):
    return {}


# ── Dagster Definitions ──────────────────────────────────────────────────────

defs = Definitions(
    jobs=[worldbank_pipeline],
    schedules=[daily_worldbank_schedule],
)
