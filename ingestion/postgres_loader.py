"""Load World Bank data into PostgreSQL with idempotent upsert logic."""

import logging
from datetime import datetime, timezone
from typing import Iterator

import psycopg2
import psycopg2.extras

from config import PG_DB, PG_HOST, PG_PASSWORD, PG_PORT, PG_USER

logger = logging.getLogger(__name__)

# Batch size for bulk inserts
_BATCH_SIZE = 1000


def get_connection() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        connect_timeout=30,
    )


def _upsert_country(cur: psycopg2.extensions.cursor, rec: dict) -> None:
    cur.execute(
        """
        INSERT INTO countries (
            country_code, country_name,
            region_code, region_name,
            income_level_code, income_level_name,
            lending_type_code, lending_type_name,
            capital_city, longitude, latitude
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (country_code) DO UPDATE SET
            country_name      = EXCLUDED.country_name,
            region_code       = COALESCE(EXCLUDED.region_code,       countries.region_code),
            region_name       = COALESCE(EXCLUDED.region_name,       countries.region_name),
            income_level_code = COALESCE(EXCLUDED.income_level_code, countries.income_level_code),
            income_level_name = COALESCE(EXCLUDED.income_level_name, countries.income_level_name),
            lending_type_code = COALESCE(EXCLUDED.lending_type_code, countries.lending_type_code),
            lending_type_name = COALESCE(EXCLUDED.lending_type_name, countries.lending_type_name),
            capital_city      = COALESCE(EXCLUDED.capital_city,      countries.capital_city),
            longitude         = COALESCE(EXCLUDED.longitude,         countries.longitude),
            latitude          = COALESCE(EXCLUDED.latitude,          countries.latitude),
            updated_at        = CURRENT_TIMESTAMP
        """,
        (
            rec["country_code"],
            rec["country_name"],
            rec.get("region_code", ""),
            rec.get("region_name", ""),
            rec.get("income_level_code", ""),
            rec.get("income_level_name", ""),
            rec.get("lending_type_code", ""),
            rec.get("lending_type_name", ""),
            rec.get("capital_city", ""),
            rec.get("longitude"),
            rec.get("latitude"),
        ),
    )


def _upsert_indicator(cur: psycopg2.extensions.cursor, rec: dict) -> None:
    cur.execute(
        """
        INSERT INTO indicators (indicator_code, indicator_name, source_id, source_name)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (indicator_code) DO UPDATE SET
            indicator_name = EXCLUDED.indicator_name,
            source_id      = EXCLUDED.source_id,
            source_name    = EXCLUDED.source_name,
            updated_at     = CURRENT_TIMESTAMP
        """,
        (
            rec["indicator_code"],
            rec["indicator_name"],
            rec.get("source_id", "2"),
            rec.get("source_name", "World Development Indicators"),
        ),
    )


def load_records(
    records: Iterator[dict],
) -> tuple[int, int]:
    """
    Load indicator records into PostgreSQL.
    Returns (records_fetched, records_inserted).
    """
    conn = get_connection()
    fetched = 0
    inserted = 0

    seen_countries: set[str] = set()
    seen_indicators: set[str] = set()
    batch: list[tuple] = []
    fetched_at = datetime.now(timezone.utc)

    try:
        with conn:
            with conn.cursor() as cur:
                for rec in records:
                    fetched += 1

                    if not rec.get("country_code") or not rec.get("indicator_code") or rec.get("year") is None:
                        continue

                    # Upsert dimension tables once per unique key
                    if rec["country_code"] not in seen_countries:
                        _upsert_country(cur, rec)
                        seen_countries.add(rec["country_code"])

                    if rec["indicator_code"] not in seen_indicators:
                        _upsert_indicator(cur, rec)
                        seen_indicators.add(rec["indicator_code"])

                    batch.append((
                        rec["country_code"],
                        rec["indicator_code"],
                        rec["year"],
                        rec.get("value"),
                        rec.get("unit", ""),
                        rec.get("obs_status", ""),
                        rec.get("decimal_places"),
                        fetched_at,
                    ))

                    if len(batch) >= _BATCH_SIZE:
                        inserted += _flush_batch(cur, batch)
                        batch = []

                if batch:
                    inserted += _flush_batch(cur, batch)

        logger.info(
            "PostgreSQL load complete: fetched=%s inserted/updated=%s countries=%s indicators=%s",
            fetched, inserted, len(seen_countries), len(seen_indicators),
        )
    finally:
        conn.close()

    return fetched, inserted


def _flush_batch(cur: psycopg2.extensions.cursor, batch: list[tuple]) -> int:
    psycopg2.extras.execute_values(
        cur,
        """
        INSERT INTO indicator_values
            (country_code, indicator_code, year, value, unit, obs_status, decimal_places, fetched_at)
        VALUES %s
        ON CONFLICT (country_code, indicator_code, year) DO UPDATE SET
            value          = EXCLUDED.value,
            unit           = EXCLUDED.unit,
            obs_status     = EXCLUDED.obs_status,
            decimal_places = EXCLUDED.decimal_places,
            fetched_at     = EXCLUDED.fetched_at
        """,
        batch,
        page_size=_BATCH_SIZE,
    )
    return len(batch)


def ensure_schema_migrations(conn: psycopg2.extensions.connection) -> None:
    """Idempotently add new columns to ingestion_runs for databases created before this version."""
    with conn.cursor() as cur:
        cur.execute(
            "ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS date_range TEXT"
        )
        cur.execute(
            "ALTER TABLE ingestion_runs ADD COLUMN IF NOT EXISTS failed_step INTEGER"
        )
    conn.commit()


def get_max_loaded_year(conn: psycopg2.extensions.connection) -> int | None:
    """Return the most recent year present in indicator_values, or None if empty."""
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(year) FROM indicator_values")
        result = cur.fetchone()[0]
    return int(result) if result is not None else None


def start_run(
    conn: psycopg2.extensions.connection,
    api_url: str,
    date_range: str | None = None,
) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ingestion_runs (source_name, api_url, date_range, status)
            VALUES (%s, %s, %s, 'running')
            RETURNING run_id
            """,
            ("World Bank WDI", api_url, date_range),
        )
        run_id = cur.fetchone()[0]
    conn.commit()
    return run_id


def set_failed_step(
    conn: psycopg2.extensions.connection,
    run_id: int,
    step: int,
) -> None:
    """Record which step number failed so --resume can pick up from the right place."""
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE ingestion_runs SET failed_step = %s WHERE run_id = %s",
            (step, run_id),
        )
    conn.commit()


def get_last_failed_run(conn: psycopg2.extensions.connection) -> dict | None:
    """Return {failed_step, date_range} for the most recent failed run, or None."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT failed_step, date_range
            FROM ingestion_runs
            WHERE status = 'failed' AND failed_step IS NOT NULL
            ORDER BY started_at DESC
            LIMIT 1
            """
        )
        row = cur.fetchone()
    if row is None:
        return None
    return {"failed_step": row[0], "date_range": row[1]}


def finish_run(
    conn: psycopg2.extensions.connection,
    run_id: int,
    status: str,
    records_fetched: int,
    records_inserted: int,
    error_message: str | None = None,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ingestion_runs SET
                finished_at      = CURRENT_TIMESTAMP,
                status           = %s,
                records_fetched  = %s,
                records_inserted = %s,
                error_message    = %s
            WHERE run_id = %s
            """,
            (status, records_fetched, records_inserted, error_message, run_id),
        )
    conn.commit()
