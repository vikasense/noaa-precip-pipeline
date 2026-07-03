"""
NOAA CDO API client for the PRECIP_15 dataset.

Responsibilities (only the HTTP concern — no validation/normalization here):
- Authenticate via the ``token`` header.
- Paginate the ``/data`` endpoint (1,000-record hard page cap; ``offset`` is 1-based).
- Stay under the published limits (5 req/s) and recover from throttling
  (429) and transient server errors (5xx) with exponential backoff + jitter,
  honouring ``Retry-After`` when the server sends it.

Notes grounded in the live API:
- ``units`` is intentionally NOT sent, so ``value`` stays an integer and the
  missing sentinel is the literal ``99999``.
- A window with no data returns a bare ``{}`` (no ``metadata``/``results``).
"""
from __future__ import annotations

import logging
import random
import time
from typing import Iterator

import requests
from tenacity import retry, retry_if_exception_type, stop_after_attempt
from tenacity.wait import wait_base

logger = logging.getLogger(__name__)

BASE_URL = "https://www.ncei.noaa.gov/cdo-web/api/v2/data"
DATASET_ID = "PRECIP_15"
PAGE_CAP = 1000  # server rejects limit > 1000 with HTTP 400


class RateLimited(Exception):
    """Raised on HTTP 429 so the retry layer backs off. Carries Retry-After."""

    def __init__(self, retry_after: str | None = None) -> None:
        super().__init__("NOAA rate limit (HTTP 429)")
        self.retry_after = retry_after


class _Pacer:
    """Proactively space requests to stay at/under ``max_per_sec``."""

    def __init__(self, max_per_sec: float = 5.0) -> None:
        self._min_interval = 1.0 / max_per_sec
        self._last = 0.0

    def wait(self) -> None:
        elapsed = time.monotonic() - self._last
        if elapsed < self._min_interval:
            time.sleep(self._min_interval - elapsed)
        self._last = time.monotonic()


class _BackoffWithRetryAfter(wait_base):
    """Exponential backoff + jitter, but obey Retry-After when present."""

    def __init__(self, base: float = 1.0, cap: float = 60.0) -> None:
        self._base = base
        self._cap = cap

    def __call__(self, retry_state) -> float:  # noqa: ANN001 (tenacity signature)
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        if isinstance(exc, RateLimited) and exc.retry_after:
            try:
                return float(exc.retry_after)
            except (TypeError, ValueError):
                pass
        backoff = min(self._cap, self._base * (2 ** (retry_state.attempt_number - 1)))
        return backoff + random.uniform(0, backoff * 0.25)  # decorrelated jitter


class NoaaClient:
    """Thin, rate-limited, paginating client over the NOAA ``/data`` endpoint."""

    def __init__(
        self,
        token: str,
        *,
        max_per_sec: float = 5.0,
        page_size: int = PAGE_CAP,
        max_attempts: int = 6,
        timeout: float = 30.0,
        session: requests.Session | None = None,
    ) -> None:
        if not token:
            raise ValueError("A NOAA API token is required.")
        if page_size > PAGE_CAP:
            raise ValueError(f"page_size may not exceed {PAGE_CAP}.")
        self._token = token
        self._page_size = page_size
        self._timeout = timeout
        self._max_attempts = max_attempts
        self._pacer = _Pacer(max_per_sec)
        self._session = session or requests.Session()
        # Build the retrying _get bound to this instance's attempt budget.
        self._get = retry(
            retry=retry_if_exception_type((RateLimited, requests.RequestException)),
            wait=_BackoffWithRetryAfter(),
            stop=stop_after_attempt(max_attempts),
            reraise=True,
        )(self._get_once)

    # -- public API ---------------------------------------------------------

    def fetch_data(
        self,
        start_date: str,
        end_date: str,
        datatypes: tuple[str, ...] = ("QPCP", "QGAG"),
        location: str | None = None,
    ) -> list[dict]:
        """Return every record for the date range, across the given datatypes."""
        rows: list[dict] = []
        for datatype in datatypes:
            rows.extend(self._paginate(start_date, end_date, datatype, location))
        return rows

    def iter_pages(
        self,
        start_date: str,
        end_date: str,
        datatype: str,
        location: str | None = None,
    ) -> Iterator[list[dict]]:
        """Yield one page (list of records) at a time for a single datatype."""
        offset = 1  # NOAA offset is 1-based
        while True:
            params = {
                "datasetid": DATASET_ID,
                "datatypeid": datatype,
                "startdate": start_date,
                "enddate": end_date,
                "limit": self._page_size,
                "offset": offset,
                # deliberately no "units" -> raw ints, 99999 preserved
            }
            if location is not None:
                params["locationid"] = location

            payload = self._get(params)
            results = payload.get("results", [])
            if not results:  # bare {} => no data for this window
                return
            yield results

            count = payload["metadata"]["resultset"]["count"]
            logger.info(
                "%s: fetched offset %d-%d of %d",
                datatype, offset, offset + len(results) - 1, count,
            )
            offset += self._page_size
            if offset > count:
                return

    # -- internals ----------------------------------------------------------

    def _paginate(
        self, start_date: str, end_date: str, datatype: str, location: str | None
    ) -> list[dict]:
        rows: list[dict] = []
        for page in self.iter_pages(start_date, end_date, datatype, location):
            rows.extend(page)
        return rows

    def _get_once(self, params: dict) -> dict:
        """One HTTP GET. Raises RateLimited/RequestException to trigger retry."""
        self._pacer.wait()
        resp = self._session.get(
            BASE_URL,
            headers={"token": self._token},  # token goes in the HEADER
            params=params,
            timeout=self._timeout,
        )
        if resp.status_code == 429:
            raise RateLimited(resp.headers.get("Retry-After"))
        resp.raise_for_status()  # 4xx (non-429) fail fast; 5xx retried as RequestException
        return resp.json()
