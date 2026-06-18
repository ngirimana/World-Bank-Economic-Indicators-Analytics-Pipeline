"""World Bank API client with pagination, retry logic, and null-safe parsing."""

import logging
import time
from typing import Any, Generator

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config import (
    WB_BASE_URL,
    WB_DATE_RANGE,
    WB_INDICATORS,
    WB_MAX_RETRIES,
    WB_PER_PAGE,
    WB_REQUEST_TIMEOUT,
    WB_SOURCE_ID,
)

logger = logging.getLogger(__name__)


def _make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=WB_MAX_RETRIES,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _build_url(page: int, date_range: str) -> str:
    indicator_str = ";".join(WB_INDICATORS)
    return (
        f"{WB_BASE_URL}/country/all/indicator/{indicator_str}"
        f"?format=json&per_page={WB_PER_PAGE}&date={date_range}"
        f"&source={WB_SOURCE_ID}&page={page}"
    )


def _safe_str(val: Any, default: str = "") -> str:
    if val is None:
        return default
    return str(val).strip()


def _safe_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _safe_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _fetch_page(session: requests.Session, url: str) -> tuple[dict, list]:
    """Fetch one API page and return (metadata, records)."""
    try:
        resp = session.get(url, timeout=WB_REQUEST_TIMEOUT)
        resp.raise_for_status()
        payload = resp.json()
    except requests.RequestException:
        logger.exception("Request failed: %s", url)
        raise

    if not isinstance(payload, list) or len(payload) < 2:
        logger.warning("Unexpected response format: %s", payload)
        return {}, []

    return payload[0], payload[1] or []


def _parse_record(rec: dict) -> dict:
    """Normalise a single raw API record into a flat dict."""
    country = rec.get("country") or {}
    indicator = rec.get("indicator") or {}
    country_id = country.get("id") if isinstance(country, dict) else ""
    country_code = _safe_str(rec.get("countryiso3code") or country_id)
    return {
        "country_code": country_code,
        "country_name": _safe_str(country.get("value") if isinstance(country, dict) else ""),
        "indicator_code": _safe_str(indicator.get("id") if isinstance(indicator, dict) else ""),
        "indicator_name": _safe_str(indicator.get("value") if isinstance(indicator, dict) else ""),
        "year": _safe_int(rec.get("date")),
        "value": _safe_float(rec.get("value")),
        "unit": _safe_str(rec.get("unit")),
        "obs_status": _safe_str(rec.get("obs_status")),
        "decimal_places": _safe_int(rec.get("decimal")),
        "source_id": _safe_str(rec.get("sourceId") or WB_SOURCE_ID),
        "source_name": _safe_str(rec.get("sourceName") or "World Development Indicators"),
    }


def fetch_all_indicator_records(
    session: requests.Session | None = None,
    date_range: str | None = None,
) -> Generator[dict, None, None]:
    """
    Fetch all indicator records from the World Bank API across all pages.
    Yields one normalised dict per record.

    Args:
        session:    Optional pre-built requests.Session (created if not provided).
        date_range: API date filter, e.g. "2000:2024" or "2023:2024".
                    Defaults to WB_DATE_RANGE from config.
    """
    if session is None:
        session = _make_session()
    if date_range is None:
        date_range = WB_DATE_RANGE

    page = 1
    total_pages = None
    total_records = 0

    while True:
        url = _build_url(page, date_range)
        logger.info("Fetching page %s/%s: %s", page, total_pages or "?", url)

        meta, records = _fetch_page(session, url)

        if total_pages is None:
            total_pages = int(meta.get("pages", 1))
            logger.info(
                "API metadata: total=%s pages=%s per_page=%s",
                meta.get("total"), total_pages, meta.get("per_page"),
            )

        if not records:
            logger.info("No records on page %s; stopping.", page)
            break

        for rec in records:
            yield _parse_record(rec)
            total_records += 1

        logger.info("Page %s/%s done; running total=%s", page, total_pages, total_records)

        if page >= total_pages:
            break

        page += 1
        time.sleep(0.3)  # be polite to the public API

    logger.info("Fetch complete. Total records yielded: %s", total_records)
