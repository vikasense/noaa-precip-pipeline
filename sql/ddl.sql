-- Datalake bootstrap DDL — run once after `docker compose up` (see init_datalake.py).
-- Canonical source of schema truth. The ingester load_table()s `observations`
-- (it does not redefine it), and the transform DAG writes the output tables.

CREATE SCHEMA IF NOT EXISTS iceberg.noaa;

-- Raw ingested observations. Partitioned by obs_month so a month can be atomically
-- overwritten (idempotent ingest). value=99999 is NOAA's missing sentinel (kept).
CREATE TABLE IF NOT EXISTS iceberg.noaa.observations (
    station        varchar,
    datatype       varchar,        -- QPCP (precip amount) or QGAG (gauge reading)
    observed_at_ms bigint,         -- 15-min interval end, ms epoch (UTC assumption)
    value          bigint,         -- raw integer; 99999 = missing
    attributes     array(varchar), -- positional flags, e.g. ['g','','HT']
    obs_month      varchar,        -- 'YYYY-MM' partition key
    ingested_at_ms bigint          -- ingestion timestamp / incremental watermark source
)
WITH (
    partitioning = ARRAY['obs_month'],
    format = 'PARQUET'
);

-- Transform 1: missing-data ratio per (station, datatype).
CREATE TABLE IF NOT EXISTS iceberg.noaa.missing_ratio (
    station     varchar,
    datatype    varchar,
    total_obs   bigint,
    missing_obs bigint,   -- count where value = 99999
    missing_pct double
);

-- Transform 2: 7-day rolling average precipitation (QPCP) per (station, obs_date).
CREATE TABLE IF NOT EXISTS iceberg.noaa.rolling_avg_7d (
    station       varchar,
    obs_date      date,
    daily_precip  bigint,  -- that day's total valid QPCP
    avg_precip_7d double   -- trailing 7-day average of daily_precip
);

-- Transform 3: most-recent valid QPCP observation per station (maintained via MERGE).
CREATE TABLE IF NOT EXISTS iceberg.noaa.stations_latest (
    station        varchar,
    datatype       varchar,
    observed_at_ms bigint,
    value          bigint,
    attributes     array(varchar)
);

-- Incremental watermark: last processed ingested_at_ms per transform.
CREATE TABLE IF NOT EXISTS iceberg.noaa.transform_state (
    transform_name      varchar,
    last_ingested_at_ms bigint
);
