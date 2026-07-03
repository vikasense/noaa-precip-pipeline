# Data Engineer – Home Assignment

Target effort: ~3-4 hours.

## 1. Scenario

Build a data pipeline that ingests a month of precipitation data from the
**NOAA Climate Data Online API**, writes it directly into an **Apache Iceberg**
table on MinIO (S3 API), and uses **Apache Airflow** to drive incremental
transformations and Iceberg housekeeping.

Getting started (free token, ~instant):
https://www.ncdc.noaa.gov/cdo-web/webservices/v2#gettingStarted

Dataset endpoint:
`https://www.ncei.noaa.gov/cdo-web/api/v2/data?datasetid=PRECIP_15`

Notes about the source:
- `PRECIP_15` is a frozen historical dataset (coverage ends around 2013). Pick
  any month with full coverage — e.g. **January 2010**.
- The API enforces **5 requests/second**, **10,000 requests/day**, and a
  **1,000-record page cap** (default 25). Plan pagination and throttling
  accordingly.

---

## 2. Requirements

### 2.1 Ingestion — pure Python

A standalone Python application (no Airflow). Clean, modular OOP — classes
with clear responsibilities (API client, validator, normalizer, writer),
explicit dependencies, no globals.

The ingester must:

- Expose a runnable entry point (`python -m ...` or a console script) that
  takes the target month as an argument.
- Pull precipitation observations for that month from the NOAA API,
  **handling pagination** (1,000-record page cap) and **rate-limit retries**
  (NOAA returns 429 under load — exponential backoff).
- Apply these **3 normalizations** before writing:
  1. Expand concatenated strings to arrays.
  2. Convert all timestamps to ms epoch.
  3. Add an ingestion timestamp column.
- Write the normalized rows into the Iceberg table.
- Be **idempotent**: running it twice for the same month must not duplicate
  rows. Document the strategy you chose in your README writeup.

### 2.2 Transform DAG

Airflow DAG `noaa_transform`. Runs the following transformations against
Trino/Iceberg. **Each must operate on new data only** (incremental, not full
refresh):

1. **Missing-data ratio per station** — `station_id`, total observations,
   count where `value = 99999`, and the percentage.
2. **7-day rolling average precipitation per station** — window function over
   valid observations.
3. **`stations_latest`** — most-recent valid observation per station,
   maintained via `MERGE INTO`. Re-running the DAG must converge, not
   accumulate.

### 2.3 Maintenance DAG

Airflow DAG `noaa_maintenance`, **independent of the transform DAG** (no
dataset triggers, no `TriggerDagRunOperator`, no sensors between them).
Runs Iceberg housekeeping on the ingest table: snapshot expiration,
small-file compaction, and orphan-file cleanup.

### 2.4 Datalake initialization

Include all DDLs needed to bootstrap the schema (namespace, tables, partition
spec). Both DAGs should be runnable against the freshly-initialized catalog
after the ingester has loaded at least one month of data.

### 2.5 Local stack (provided)

The full stack is wired in `datalake/docker-compose.yaml` — **you do not need
to add or modify any services**:

- MinIO (S3) with the `warehouse` bucket auto-created on startup.
- Iceberg REST catalog backed by Postgres.
- Trino coordinator with the Iceberg catalog pre-configured.
- Airflow webserver + scheduler (LocalExecutor), reachable at
  http://localhost:8088 (`admin` / `admin`).

What you do need to provide:

- Your Python dependencies in `requirements.txt` — the provided `Dockerfile`
  installs them into the Airflow image. The same image is suitable for
  running the ingester (or run it in your own venv — your choice).
- Your DAG files under `dags/` (auto-mounted into Airflow).
- Your pipeline code under `src/` (auto-mounted into Airflow, on `PYTHONPATH`).

`docker compose up` from `datalake/` should bring up the full stack with both
DAGs visible in the Airflow UI.

---

## 3. SQL sanity checks

Provide SQL queries that:

- Prove ingested data is well-formed (row count, schema, no nulls in required
  columns, ingestion timestamp populated).
- Prove each of the three transformations is valid.
- One **time-travel** query (`FOR VERSION AS OF` or the `$snapshots` metadata
  table) that shows the rows added by the most recent ingest run.

---

## 4. Submission

A Git repository containing:

- Python ingester under `src/`
- Both Airflow DAGs under `dags/`
- `requirements.txt` populated with your dependencies
- DDLs for datalake initialization
- README with run instructions, plus a short (5–10 line) note explaining:
  - Your **partition spec** choice on the Iceberg table and why.
  - How you made the ingester **idempotent**.

---

# Solution

## Architecture

```
NOAA API ──(NoaaClient: paginate+throttle+retry)──▶ Ingester
   Ingester: fetch ▶ validate ▶ normalize ▶ write  ──(PyIceberg overwrite)──▶ iceberg.noaa.observations (MinIO)
   noaa_transform DAG  ──(Trino MERGE, incremental)──▶ missing_ratio / rolling_avg_7d / stations_latest
   noaa_maintenance DAG ──(Trino Iceberg procedures)──▶ compaction / snapshot expiry / orphan cleanup
```

- **Ingester** (`src/`, pure Python, no Airflow): `NoaaClient` (pagination + rate limiting),
  `Validator`, `Normalizer`, `IcebergWriter`, orchestrated by `Ingester`. Entry point `main.py`.
- **`noaa_transform`** (`dags/`): three independent, incremental transforms (logic in
  `src/transforms.py`), each self-watermarking via `noaa.transform_state`, updating results with
  `MERGE INTO` so re-runs converge.
- **`noaa_maintenance`** (`dags/`): Iceberg housekeeping on its own `@daily` schedule — fully
  independent (no triggers/sensors linking it to `noaa_transform`).

## Scheduling

- **Ingest** — *not scheduled, by design.* Per the brief the ingester is a standalone
  Python app (no Airflow); run it manually per month (`python -m main --month`).
- **`noaa_transform`** — `@daily`. It self-polls the ingestion watermark, so scheduled
  runs with no new data are safe no-ops; it and the ingester are decoupled through the
  watermark (no triggers).
- **`noaa_maintenance`** — `@daily`, independent of the transform DAG. With 7-day
  snapshot/orphan retention, daily runs only prune things already older than a week.

## Run instructions

Everything runs inside the provided Docker image — nothing is installed on the host.
Run the commands from `datalake/` so Compose auto-merges `docker-compose.override.yaml`
(see the compatibility note below).

```bash
# 0. Get a free NOAA token: https://www.ncdc.noaa.gov/cdo-web/token

# 1. Bring up the stack (build installs requirements.txt into the Airflow image)
cd datalake
docker compose up -d --build

# 2. Initialize the schema + tables (idempotent; CREATE ... IF NOT EXISTS)
docker compose exec -T trino-coordinator trino --catalog iceberg < ../sql/ddl.sql

# 3. Ingest a month (nationwide). Add --location FIPS:37 to scope for a faster run.
docker compose run --rm -e NOAA_TOKEN=<your-token> \
    airflow-scheduler python -m main --month 2010-01

# 4. In the Airflow UI (http://localhost:8088, admin/admin) unpause the DAGs.
#    noaa_transform runs @daily (self-polls the watermark; safe no-op when nothing
#    new) and noaa_maintenance runs @daily, independently. You can also trigger
#    noaa_transform manually right after an ingest instead of waiting for the schedule.
#    (Or run the transforms directly:
#     docker compose run --rm airflow-scheduler python -c \
#       "import transforms as t; t.run_missing_ratio(); t.run_rolling_avg_7d(); t.run_stations_latest()")

# 5. Run the SQL sanity checks through Trino
docker compose exec -T trino-coordinator \
    trino --catalog iceberg --schema noaa < ../sql/sanity_checks.sql

# Inspect physical storage: MinIO console http://localhost:9001 (admin/admin12345), or:
docker compose run --rm --entrypoint sh minio-init -c \
  "mc alias set local http://minio:9000 admin admin12345 && mc ls -r local/warehouse/noaa/"
```

## Compatibility note (`docker-compose.override.yaml`)

The provided compose pins `tabulario/iceberg-rest:latest`, and that image's env-var
convention has since changed: the compose's `CATALOG__WAREHOUSE`-style vars are now
mapped to bogus dotted keys and ignored, so the catalog silently falls back to an
in-memory SQLite catalog + a local `/tmp` warehouse that Trino (S3-only) cannot write
to. `docker-compose.override.yaml` re-supplies the catalog settings (S3 warehouse +
Postgres JDBC) in the convention the current image expects. It does **not** modify the
provided `docker-compose.yaml`; Compose merges it automatically when you run from
`datalake/`. (Alternatively, pin `iceberg-rest` to a version matching the original vars.)

## Data notes / assumptions

- **Two datatypes** are ingested (`QPCP` = 15-min precip amount, `QGAG` = cumulative gauge). The
  "precipitation" transforms (rolling average, latest) use **`QPCP`**; missing-ratio is per
  `(station, datatype)`.
- **Raw units** (no `units` param) so `value` stays an integer and the missing sentinel is the
  literal **`99999`** (kept, not dropped — the missing-ratio transform counts it).
- Values are in the units of each row's units flag (position 3 of `attributes`; `HT` = tenths of an
  inch for Jan 2010).
- Timestamps are naive local standard time; treated as **UTC** when converting to ms epoch.
- The data is **sparse/irregular** ("15 minute" is the resolution, not the frequency), so the
  rolling average is over whatever points fall in the 7-day window — no fixed cadence assumed.

## Partition spec (why)

The table is partitioned by **identity(`obs_month`)** (`YYYY-MM`). We ingest one month per run, so a
month is a natural, evenly-sized partition; the data is sparse (~30–45k rows/month), so month-sized
files avoid the small-file problem that daily partitioning would create; and it aligns the partition
boundary with the idempotent overwrite unit (below). We can't use Iceberg's `day()` transform because
normalization stores the timestamp as a `bigint` epoch, not a `timestamp` — hence a derived
`obs_month` string column.

## Idempotency (how)

Every row is stamped with `obs_month` = the ingest target month, and written with
`table.overwrite(rows, overwrite_filter = obs_month == month)`. This atomically replaces just that
month's partition, so re-running a month **replaces, never duplicates**. We chose partition overwrite
over `MERGE` because we load a whole month per run — overwrite is a cheap bulk partition swap with no
per-row match pass. (Verify: run step 3 twice → the observations row count is identical.)

