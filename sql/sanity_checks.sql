-- SQL sanity checks. Run in Trino (catalog `iceberg`, schema `noaa`) after an
-- ingest + a noaa_transform run. Each block states what it proves.

-- ============================================================================
-- 1. Ingested data is well-formed
-- ============================================================================

-- Row count + distinct stations/datatypes present.
SELECT COUNT(*) AS rows,
       COUNT(DISTINCT station) AS stations,
       COUNT(DISTINCT datatype) AS datatypes
FROM iceberg.noaa.observations;

-- Schema / types.
DESCRIBE iceberg.noaa.observations;

-- No nulls in required columns, and the ingestion timestamp is populated.
-- Expect all zeros.
SELECT
    COUNT_IF(station        IS NULL) AS null_station,
    COUNT_IF(datatype       IS NULL) AS null_datatype,
    COUNT_IF(observed_at_ms IS NULL) AS null_observed_at,
    COUNT_IF(value          IS NULL) AS null_value,
    COUNT_IF(obs_month      IS NULL) AS null_obs_month,
    COUNT_IF(ingested_at_ms IS NULL) AS null_ingested_at
FROM iceberg.noaa.observations;

-- Only the expected datatypes, and 99999 sentinels are retained (not dropped).
SELECT datatype,
       COUNT(*)                AS n,
       COUNT_IF(value = 99999) AS missing_sentinels
FROM iceberg.noaa.observations
GROUP BY datatype;

-- ============================================================================
-- 2. Each transformation is valid
-- ============================================================================

-- 2a. missing_ratio: pct must equal missing/total, and be within [0,100].
SELECT *
FROM iceberg.noaa.missing_ratio
WHERE missing_pct < 0 OR missing_pct > 100
   OR ABS(missing_pct - ROUND(100.0 * missing_obs / total_obs, 2)) > 0.01;
-- Expect zero rows. Spot-check a few:
SELECT * FROM iceberg.noaa.missing_ratio ORDER BY missing_pct DESC LIMIT 10;

-- 2b. rolling_avg_7d: the 7-day average of a station recomputed inline must match
--     the stored value (cross-check the window logic). Expect zero mismatches.
WITH daily AS (
    SELECT station,
           date(from_unixtime(observed_at_ms / 1000)) AS obs_date,
           SUM(value) AS daily_precip
    FROM iceberg.noaa.observations
    WHERE datatype = 'QPCP' AND value <> 99999
    GROUP BY 1, 2
),
recomputed AS (
    SELECT station, obs_date,
           AVG(daily_precip) OVER (
               PARTITION BY station ORDER BY obs_date
               RANGE BETWEEN INTERVAL '6' DAY PRECEDING AND CURRENT ROW
           ) AS avg_precip_7d
    FROM daily
)
SELECT COUNT(*) AS mismatches
FROM iceberg.noaa.rolling_avg_7d r
JOIN recomputed x USING (station, obs_date)
WHERE ABS(r.avg_precip_7d - x.avg_precip_7d) > 0.0001;

-- 2c. stations_latest: each row must be that station's true max(observed_at_ms)
--     among valid QPCP. Expect zero rows.
SELECT l.station, l.observed_at_ms AS stored, m.max_ts AS actual
FROM iceberg.noaa.stations_latest l
JOIN (
    SELECT station, MAX(observed_at_ms) AS max_ts
    FROM iceberg.noaa.observations
    WHERE datatype = 'QPCP' AND value <> 99999
    GROUP BY station
) m ON l.station = m.station
WHERE l.observed_at_ms <> m.max_ts;

-- ============================================================================
-- 3. Time travel — show the rows added by the most recent ingest
-- ============================================================================

-- 3a. Snapshot history. Each ingest overwrite shows as a delete+append pair; the
--     most recent append's `added-records` = rows the latest ingest added.
--     (element_at returns NULL for keys absent on the empty create-table snapshot.)
SELECT committed_at,
       operation,
       element_at(summary, 'added-records')   AS added_records,
       element_at(summary, 'deleted-records') AS deleted_records,
       element_at(summary, 'total-records')   AS total_records
FROM iceberg.noaa."observations$snapshots"
ORDER BY committed_at;

-- 3b. Point-in-time read via FOR VERSION AS OF. Trino requires a *literal* snapshot
--     id here (no subquery), so copy the latest snapshot_id from the query below.
SELECT snapshot_id, committed_at, operation
FROM iceberg.noaa."observations$snapshots"
ORDER BY committed_at DESC
LIMIT 2;

-- Then plug the two ids in to see exactly the rows the most recent ingest added
-- (latest MINUS its parent):
-- SELECT * FROM iceberg.noaa.observations FOR VERSION AS OF <latest_snapshot_id>
-- EXCEPT
-- SELECT * FROM iceberg.noaa.observations FOR VERSION AS OF <parent_snapshot_id>;
--
-- Or a simple historical read at a past snapshot:
-- SELECT count(*) FROM iceberg.noaa.observations FOR VERSION AS OF <snapshot_id>;
