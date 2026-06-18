"""Replicate indicator data from PostgreSQL into ClickHouse (idempotent)."""

import logging
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
from clickhouse_driver import Client

from config import (
    CH_DB,
    CH_HOST,
    CH_PASSWORD,
    CH_PORT,
    CH_USER,
    PG_DB,
    PG_HOST,
    PG_PASSWORD,
    PG_PORT,
    PG_USER,
)

logger = logging.getLogger(__name__)

_BATCH_SIZE = 5000
_TABLE = f"{CH_DB}.raw_worldbank_indicator_values"


def get_clickhouse_client() -> Client:
    return Client(
        host=CH_HOST,
        port=CH_PORT,
        database=CH_DB,
        user=CH_USER,
        password=CH_PASSWORD,
        connect_timeout=30,
        settings={"insert_deduplicate": 0},
    )


def get_pg_connection() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        connect_timeout=30,
    )


def replicate_to_clickhouse(years_filter: list[int] | None = None) -> int:
    """
    Pull data from PostgreSQL and load into ClickHouse.
    Idempotent: deletes existing rows for the replicated year+indicator set first.

    Args:
        years_filter: If provided, only replicate rows for these years (incremental mode).
                      If None, replicate all years present in PostgreSQL (full mode).
    Returns:
        Number of rows inserted.
    """
    pg_conn = get_pg_connection()
    ch_client = get_clickhouse_client()
    replicated_at = datetime.now(timezone.utc)
    total_inserted = 0

    try:
        with pg_conn.cursor() as cur:
            if years_filter:
                years = years_filter
                logger.info("Incremental replication for years: %s", years)
            else:
                cur.execute("SELECT DISTINCT year FROM indicator_values ORDER BY year")
                years = [row[0] for row in cur.fetchall()]

            cur.execute("SELECT DISTINCT indicator_code FROM indicator_values")
            indicators = [row[0] for row in cur.fetchall()]

        if not years or not indicators:
            logger.warning("No data in PostgreSQL to replicate.")
            return 0

        # Idempotent delete
        _delete_existing_safe(ch_client, years, indicators)

        # Stream rows from PostgreSQL in batches, optionally filtered by year
        year_clause = (
            f"AND iv.year IN ({', '.join(str(y) for y in years)})"
            if years_filter else ""
        )
        with pg_conn.cursor(name="replication_cursor", cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.itersize = _BATCH_SIZE
            cur.execute(
                f"""
                SELECT
                    iv.country_code,
                    c.country_name,
                    COALESCE(c.region_code, '')       AS region_code,
                    COALESCE(c.region_name, '')       AS region_name,
                    COALESCE(c.income_level_code, '') AS income_level_code,
                    COALESCE(c.income_level_name, '') AS income_level_name,
                    iv.indicator_code,
                    i.indicator_name,
                    iv.year,
                    iv.value,
                    iv.fetched_at
                FROM indicator_values iv
                JOIN countries  c ON c.country_code    = iv.country_code
                JOIN indicators i ON i.indicator_code  = iv.indicator_code
                WHERE 1=1 {year_clause}
                ORDER BY iv.indicator_code, iv.country_code, iv.year
                """
            )

            batch = []
            for row in cur:
                batch.append((
                    row["country_code"],
                    row["country_name"],
                    row["region_code"],
                    row["region_name"],
                    row["income_level_code"],
                    row["income_level_name"],
                    row["indicator_code"],
                    row["indicator_name"],
                    int(row["year"]),
                    row["value"],  # may be None → Nullable(Float64)
                    row["fetched_at"].replace(tzinfo=None) if row["fetched_at"] else replicated_at.replace(tzinfo=None),
                    replicated_at.replace(tzinfo=None),
                ))

                if len(batch) >= _BATCH_SIZE:
                    _insert_batch(ch_client, batch)
                    total_inserted += len(batch)
                    batch = []

            if batch:
                _insert_batch(ch_client, batch)
                total_inserted += len(batch)

    finally:
        pg_conn.close()

    logger.info("ClickHouse replication complete: rows=%s", total_inserted)
    return total_inserted


def _delete_existing_safe(client: Client, years: list[int], indicators: list[str]) -> None:
    """Delete with error tolerance (table may be empty on first run)."""
    try:
        years_str = ", ".join(str(y) for y in years)
        indicators_str = ", ".join(f"'{i}'" for i in indicators)
        client.execute(
            f"ALTER TABLE {_TABLE} DELETE WHERE year IN ({years_str}) AND indicator_code IN ({indicators_str})"
        )
        # Give ClickHouse a moment to process the async mutation
        import time
        time.sleep(2)
        logger.info("Deleted existing ClickHouse rows for idempotency.")
    except Exception as exc:
        logger.warning("Delete-before-insert skipped (may be first run): %s", exc)


def _insert_batch(client: Client, batch: list[tuple]) -> None:
    client.execute(
        f"""
        INSERT INTO {_TABLE} (
            country_code, country_name,
            region_code, region_name,
            income_level_code, income_level_name,
            indicator_code, indicator_name,
            year, value, fetched_at, replicated_at
        ) VALUES
        """,
        batch,
    )
