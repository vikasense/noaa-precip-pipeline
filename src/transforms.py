"""
Incremental transform logic for the `noaa_transform` DAG.

Each transform is self-contained and idempotent:
  1. read its own watermark (last processed ingested_at_ms; 0 if unseen),
  2. compute hi = max(ingested_at_ms) in observations,
  3. if nothing new (hi <= wm) -> no-op,
  4. MERGE only the data touched by new rows,
  5. advance its watermark to hi.

"New data only" is gated on ingested_at_ms in (wm, hi]. Aggregates (missing ratio,
rolling average) recompute just the *stations touched by new data* — not the whole
table — because ratios/rolling windows need a station's surrounding history to be
correct. This is the honest reading of "incremental, not full refresh".
"""
from __future__ import annotations

import logging

from trino_client import get_connection

logger = logging.getLogger(__name__)

OBS = "iceberg.noaa.observations"
STATE = "iceberg.noaa.transform_state"


def _scalar(cur, sql: str):
    cur.execute(sql)
    row = cur.fetchone()
    return row[0] if row else None


def _watermark(cur, name: str) -> int:
    val = _scalar(
        cur, f"SELECT last_ingested_at_ms FROM {STATE} WHERE transform_name = '{name}'"
    )
    return int(val) if val is not None else 0


def _advance_watermark(cur, name: str, hi: int) -> None:
    cur.execute(f"DELETE FROM {STATE} WHERE transform_name = '{name}'")
    cur.fetchall()
    cur.execute(f"INSERT INTO {STATE} VALUES ('{name}', {hi})")
    cur.fetchall()


def _run(name: str, merge_sql_fn) -> None:
    """Shared incremental envelope: watermark -> MERGE(new rows) -> advance."""
    conn = get_connection(schema=None)
    try:
        cur = conn.cursor()
        wm = _watermark(cur, name)
        hi = int(_scalar(cur, f"SELECT COALESCE(MAX(ingested_at_ms), 0) FROM {OBS}") or 0)
        if hi <= wm:
            logger.info("%s: no new data (wm=%d, hi=%d) — skipping", name, wm, hi)
            return
        logger.info("%s: processing ingested_at_ms in (%d, %d]", name, wm, hi)
        cur.execute(merge_sql_fn(wm, hi))
        cur.fetchall()
        _advance_watermark(cur, name, hi)
        logger.info("%s: watermark advanced to %d", name, hi)
    finally:
        conn.close()


# -- the three required transforms --------------------------------------------

def run_missing_ratio() -> None:
    _run("missing_ratio", lambda wm, hi: f"""
        MERGE INTO iceberg.noaa.missing_ratio t
        USING (
            SELECT station, datatype,
                   COUNT(*)                                             AS total_obs,
                   COUNT_IF(value = 99999)                              AS missing_obs,
                   ROUND(100.0 * COUNT_IF(value = 99999) / COUNT(*), 2) AS missing_pct
            FROM {OBS}
            WHERE (station, datatype) IN (
                SELECT DISTINCT station, datatype FROM {OBS}
                WHERE ingested_at_ms > {wm} AND ingested_at_ms <= {hi})
            GROUP BY station, datatype
        ) s
        ON (t.station = s.station AND t.datatype = s.datatype)
        WHEN MATCHED THEN UPDATE
            SET total_obs = s.total_obs, missing_obs = s.missing_obs, missing_pct = s.missing_pct
        WHEN NOT MATCHED THEN INSERT (station, datatype, total_obs, missing_obs, missing_pct)
            VALUES (s.station, s.datatype, s.total_obs, s.missing_obs, s.missing_pct)
    """)


def run_rolling_avg_7d() -> None:
    _run("rolling_avg_7d", lambda wm, hi: f"""
        MERGE INTO iceberg.noaa.rolling_avg_7d t
        USING (
            WITH daily AS (
                SELECT station,
                       date(from_unixtime(observed_at_ms / 1000)) AS obs_date,
                       SUM(value)                                 AS daily_precip
                FROM {OBS}
                WHERE datatype = 'QPCP' AND value <> 99999
                  AND station IN (
                      SELECT DISTINCT station FROM {OBS}
                      WHERE ingested_at_ms > {wm} AND ingested_at_ms <= {hi})
                GROUP BY 1, 2
            )
            SELECT station, obs_date, daily_precip,
                   AVG(daily_precip) OVER (
                       PARTITION BY station ORDER BY obs_date
                       RANGE BETWEEN INTERVAL '6' DAY PRECEDING AND CURRENT ROW
                   ) AS avg_precip_7d
            FROM daily
        ) s
        ON (t.station = s.station AND t.obs_date = s.obs_date)
        WHEN MATCHED THEN UPDATE
            SET daily_precip = s.daily_precip, avg_precip_7d = s.avg_precip_7d
        WHEN NOT MATCHED THEN INSERT (station, obs_date, daily_precip, avg_precip_7d)
            VALUES (s.station, s.obs_date, s.daily_precip, s.avg_precip_7d)
    """)


def run_stations_latest() -> None:
    _run("stations_latest", lambda wm, hi: f"""
        MERGE INTO iceberg.noaa.stations_latest t
        USING (
            SELECT station, datatype, observed_at_ms, value, attributes FROM (
                SELECT station, datatype, observed_at_ms, value, attributes,
                       ROW_NUMBER() OVER (PARTITION BY station ORDER BY observed_at_ms DESC) AS rn
                FROM {OBS}
                WHERE value <> 99999 AND datatype = 'QPCP'
                  AND ingested_at_ms > {wm} AND ingested_at_ms <= {hi}
            ) WHERE rn = 1
        ) s
        ON (t.station = s.station)
        WHEN MATCHED AND s.observed_at_ms > t.observed_at_ms THEN UPDATE
            SET datatype = s.datatype, observed_at_ms = s.observed_at_ms,
                value = s.value, attributes = s.attributes
        WHEN NOT MATCHED THEN INSERT (station, datatype, observed_at_ms, value, attributes)
            VALUES (s.station, s.datatype, s.observed_at_ms, s.value, s.attributes)
    """)
