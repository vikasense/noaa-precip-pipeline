"""
NOAA PRECIP_15 ingester.

Clean, modular OOP with one responsibility per class:
- ``NoaaClient``  (in ``noaa_client.py``) — fetch + paginate + rate-limit.
- ``Validator``   — drop malformed records (but KEEP value=99999 missing sentinels).
- ``Normalizer``  — the 3 required normalizations + partition/ingest columns.
- ``IcebergWriter`` — write to the Iceberg table idempotently (month-partition overwrite).
- ``Ingester``    — orchestrates fetch -> validate -> normalize -> write.

Idempotency: rows are stamped with ``obs_month`` (the ingest target month) and written with
``overwrite(overwrite_filter = obs_month == month)`` — re-running a month atomically replaces
that partition, so it never duplicates.
"""
from __future__ import annotations

import calendar
import logging
import time
from datetime import datetime, timezone
from typing import Callable

from noaa_client import NoaaClient

logger = logging.getLogger(__name__)

TABLE = "noaa.observations"
REQUIRED_FIELDS = ("station", "datatype", "date", "value")


def month_bounds(month: str) -> tuple[str, str]:
    """'2010-01' -> ('2010-01-01', '2010-01-31')."""
    year, mon = (int(p) for p in month.split("-"))
    last = calendar.monthrange(year, mon)[1]
    return f"{month}-01", f"{month}-{last:02d}"


class Validator:
    """Keep only well-formed records. Missing *values* (99999) are valid data."""

    def validate(self, records: list[dict]) -> list[dict]:
        kept, dropped = [], 0
        for r in records:
            if all(r.get(f) is not None for f in REQUIRED_FIELDS):
                kept.append(r)
            else:
                dropped += 1
        if dropped:
            logger.warning("Validator dropped %d malformed record(s)", dropped)
        return kept


class Normalizer:
    """Apply the 3 required normalizations and add partition/ingest columns."""

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._clock = clock  # injectable for deterministic tests

    def normalize(self, records: list[dict], month: str) -> list[dict]:
        ingested_at_ms = int(self._clock() * 1000)  # (3) one stamp per run
        return [self._one(r, month, ingested_at_ms) for r in records]

    def _one(self, r: dict, month: str, ingested_at_ms: int) -> dict:
        return {
            "station": r["station"],
            "datatype": r["datatype"],
            "observed_at_ms": self._to_epoch_ms(r["date"]),  # (2) timestamp -> ms epoch
            "value": int(r["value"]),
            "attributes": self._split_attrs(r.get("attributes")),  # (1) string -> array
            "obs_month": month,          # partition key = ingest target month (idempotency)
            "ingested_at_ms": ingested_at_ms,
        }

    @staticmethod
    def _split_attrs(attrs: str | None) -> list[str]:
        # e.g. "g,,HT" -> ["g", "", "HT"]; positional flags, empties preserved.
        return attrs.split(",") if attrs else []

    @staticmethod
    def _to_epoch_ms(date_str: str) -> int:
        # NOAA dates are naive local standard time; treated as UTC (documented assumption).
        dt = datetime.strptime(date_str, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)


class IcebergWriter:
    """Write normalized rows to the Iceberg table, idempotent per month."""

    def __init__(self, catalog=None, table: str = TABLE) -> None:
        self._catalog = catalog  # lazily loaded if None (keeps import light for tests)
        self._table = table

    def write(self, rows: list[dict], month: str) -> None:
        if not rows:
            logger.warning("No rows to write for %s; skipping (nothing to overwrite).", month)
            return

        import pyarrow as pa
        from pyiceberg.expressions import EqualTo

        arrow = pa.Table.from_pylist(rows, schema=self._arrow_schema())
        table = self._load_table()
        # Atomic replace of just this month's partition -> idempotent re-runs.
        table.overwrite(arrow, overwrite_filter=EqualTo("obs_month", month))
        logger.info("Wrote %d rows into %s (obs_month=%s)", len(rows), self._table, month)

    def _load_table(self):
        if self._catalog is None:
            from iceberg_catalog import get_catalog
            self._catalog = get_catalog()
        return self._catalog.load_table(self._table)

    @staticmethod
    def _arrow_schema():
        import pyarrow as pa
        return pa.schema(
            [
                ("station", pa.string()),
                ("datatype", pa.string()),
                ("observed_at_ms", pa.int64()),
                ("value", pa.int64()),
                ("attributes", pa.list_(pa.string())),
                ("obs_month", pa.string()),
                ("ingested_at_ms", pa.int64()),
            ]
        )


class Ingester:
    """Orchestrates fetch -> validate -> normalize -> write for one month."""

    def __init__(
        self,
        token: str,
        *,
        client: NoaaClient | None = None,
        validator: Validator | None = None,
        normalizer: Normalizer | None = None,
        writer: IcebergWriter | None = None,
    ) -> None:
        self.client = client or NoaaClient(token)
        self.validator = validator or Validator()
        self.normalizer = normalizer or Normalizer()
        self.writer = writer or IcebergWriter()

    def run(self, month: str, location: str | None = None) -> None:
        start, end = month_bounds(month)
        logger.info("Ingesting %s (%s..%s)%s",
                    month, start, end, f" location={location}" if location else "")

        raw = self.client.fetch_data(start, end, location=location)
        logger.info("Fetched %d raw records", len(raw))

        valid = self.validator.validate(raw)
        rows = self.normalizer.normalize(valid, month=month)
        self.writer.write(rows, month=month)
        logger.info("Done: %s", month)
