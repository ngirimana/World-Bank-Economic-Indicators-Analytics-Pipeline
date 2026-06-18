"""
Entry point: run the full end-to-end pipeline.
  1. Fetch from World Bank API → PostgreSQL
  2. Replicate PostgreSQL → ClickHouse
  3. Run dbt transformations (staging + marts)
"""

import argparse
import datetime as dt
import logging
import subprocess
import sys
import tempfile

from clickhouse_loader import replicate_to_clickhouse
from config import (
    CH_HOST,
    CH_HTTP_PORT,
    CH_PASSWORD,
    CH_USER,
    DBT_PROFILES_DIR,
    DBT_PROJECT_DIR,
    WB_BASE_URL,
    WB_DATE_RANGE,
    WB_INCREMENTAL_LOOKBACK_YEARS,
    WB_INDICATORS,
    WB_SOURCE_ID,
)
from postgres_loader import (
    ensure_schema_migrations,
    finish_run,
    get_connection,
    get_last_failed_run,
    get_max_loaded_year,
    load_records,
    set_failed_step,
    start_run,
)
from worldbank_client import fetch_all_indicator_records

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("run_pipeline")


def run_dbt() -> None:
    import os

    env = {
        **os.environ,
        "CLICKHOUSE_HOST": CH_HOST,
        "CLICKHOUSE_HTTP_PORT": str(CH_HTTP_PORT),
        "CLICKHOUSE_USER": CH_USER,
        "CLICKHOUSE_PASSWORD": CH_PASSWORD,
    }
    # /dbt is mounted read-only; redirect all dbt write paths to a private tmp dir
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
    for line in result.stdout.splitlines():
        logger.info("[dbt] %s", line)
    if result.returncode != 0:
        for line in result.stderr.splitlines():
            logger.error("[dbt] %s", line)
        raise RuntimeError(f"dbt run failed (exit {result.returncode})")
    logger.info("dbt transformations complete.")


def _years_from_date_range(date_range: str) -> list[int] | None:
    """Parse '2023:2026' into [2023, 2024, 2025, 2026], or None for full range."""
    if date_range == WB_DATE_RANGE:
        return None
    try:
        start, end = (int(x) for x in date_range.split(":"))
        return list(range(start, end + 1))
    except ValueError:
        return None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="World Bank pipeline runner")
    parser.add_argument(
        "--from-step",
        type=int,
        choices=[1, 2, 3],
        default=1,
        metavar="{1,2,3}",
        help=(
            "Resume from a specific step: "
            "1=API→PostgreSQL (default), "
            "2=PostgreSQL→ClickHouse, "
            "3=dbt transformations"
        ),
    )
    parser.add_argument(
        "--incremental",
        action="store_true",
        help=(
            f"Only fetch and replicate the last {WB_INCREMENTAL_LOOKBACK_YEARS} years "
            "instead of the full history. Safe to run repeatedly."
        ),
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help=(
            "Automatically resume from the step where the last run failed. "
            "Restores the original date range so incremental runs resume correctly."
        ),
    )
    return parser.parse_args()


def _resolve_run_params(
    args: argparse.Namespace,
    tracking_conn,
) -> tuple[int, str, list[int] | None]:
    """
    Return (from_step, date_range, years_to_replicate) based on CLI flags.
    --resume takes priority over --from-step and --incremental.
    """
    if args.resume:
        last = get_last_failed_run(tracking_conn)
        if last is None:
            logger.warning(
                "--resume: no previous failed run found. Starting full pipeline from step 1."
            )
            return 1, WB_DATE_RANGE, None

        from_step = last["failed_step"]
        date_range = last["date_range"] or WB_DATE_RANGE
        years_to_replicate = _years_from_date_range(date_range)
        logger.info(
            "--resume: last failed run was at step %s with date_range=%s",
            from_step, date_range,
        )
        return from_step, date_range, years_to_replicate

    if args.incremental:
        max_year = get_max_loaded_year(tracking_conn)
        if max_year is None:
            logger.info("--incremental: no data found — running full load.")
            return args.from_step, WB_DATE_RANGE, None
        start_year = max_year - (WB_INCREMENTAL_LOOKBACK_YEARS - 1)
        current_year = dt.date.today().year
        date_range = f"{start_year}:{current_year}"
        years_to_replicate = list(range(start_year, current_year + 1))
        logger.info(
            "--incremental: fetching years %s (max loaded=%s, lookback=%s)",
            date_range, max_year, WB_INCREMENTAL_LOOKBACK_YEARS,
        )
        return args.from_step, date_range, years_to_replicate

    if args.from_step > 1:
        logger.info("--from-step %s: skipping earlier steps.", args.from_step)

    return args.from_step, WB_DATE_RANGE, None


def main() -> None:
    args = parse_args()

    # Run idempotent schema migrations before anything else
    migration_conn = get_connection()
    ensure_schema_migrations(migration_conn)
    migration_conn.close()

    tracking_conn = get_connection()

    from_step, date_range, years_to_replicate = _resolve_run_params(args, tracking_conn)

    api_url = (
        f"{WB_BASE_URL}/country/all/indicator/"
        f"{';'.join(WB_INDICATORS)}"
        f"?format=json&per_page=20000&date={date_range}&source={WB_SOURCE_ID}"
    )

    run_id = start_run(tracking_conn, api_url, date_range=date_range)
    logger.info("Started ingestion run id=%s (from_step=%s)", run_id, from_step)

    fetched = 0
    inserted = 0
    ch_rows = 0
    status = "failed"
    error_msg = None
    current_step = from_step  # tracks which step is active when an error occurs

    try:
        # ── 1. API → PostgreSQL ────────────────────────────────────────────────
        current_step = 1
        if from_step <= 1:
            logger.info("Step 1/3: Fetching from World Bank API and loading PostgreSQL …")
            records = fetch_all_indicator_records(date_range=date_range)
            fetched, inserted = load_records(records)
        else:
            logger.info("Step 1/3: SKIPPED")

        # ── 2. PostgreSQL → ClickHouse ─────────────────────────────────────────
        current_step = 2
        if from_step <= 2:
            logger.info("Step 2/3: Replicating PostgreSQL → ClickHouse …")
            ch_rows = replicate_to_clickhouse(years_filter=years_to_replicate)
            logger.info("ClickHouse rows inserted: %s", ch_rows)
        else:
            logger.info("Step 2/3: SKIPPED")

        # ── 3. dbt transformations ─────────────────────────────────────────────
        current_step = 3
        logger.info("Step 3/3: Running dbt transformations …")
        run_dbt()

        status = "success"
        logger.info(
            "Pipeline complete. fetched=%s pg_inserted=%s ch_rows=%s",
            fetched, inserted, ch_rows,
        )

    except Exception as exc:
        error_msg = str(exc)
        set_failed_step(tracking_conn, run_id, current_step)
        logger.exception("Pipeline failed at step %s: %s", current_step, exc)
        sys.exit(1)

    finally:
        finish_run(tracking_conn, run_id, status, fetched, inserted, error_msg)
        tracking_conn.close()


if __name__ == "__main__":
    main()
