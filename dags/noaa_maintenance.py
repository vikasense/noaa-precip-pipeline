"""
noaa_maintenance — Iceberg housekeeping on the ingest table.

Deliberately INDEPENDENT of noaa_transform: no dataset triggers, no
TriggerDagRunOperator, no sensors. Runs on its own daily schedule.

Housekeeping (Trino Iceberg table procedures):
  - optimize            : compact small files (our data is sparse -> many small files)
  - expire_snapshots    : drop old snapshots + their now-unreferenced data files
  - remove_orphan_files : delete files no snapshot references
Ordered optimize -> expire -> orphan so compaction's new files exist before we
prune, and orphan cleanup runs last.
"""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from trino_client import execute

TABLE = "iceberg.noaa.observations"


def _optimize() -> None:
    execute(f"ALTER TABLE {TABLE} EXECUTE optimize", schema=None)


def _expire_snapshots() -> None:
    execute(f"ALTER TABLE {TABLE} EXECUTE expire_snapshots(retention_threshold => '7d')",
            schema=None)


def _remove_orphan_files() -> None:
    execute(f"ALTER TABLE {TABLE} EXECUTE remove_orphan_files(retention_threshold => '7d')",
            schema=None)


with DAG(
    dag_id="noaa_maintenance",
    description="Iceberg housekeeping (compaction, snapshot expiry, orphan cleanup).",
    start_date=pendulum.datetime(2010, 1, 1, tz="UTC"),
    schedule="@daily",      # time-based; NOT triggered by the transform DAG
    catchup=False,
    tags=["noaa", "maintenance"],
) as dag:
    optimize = PythonOperator(task_id="optimize", python_callable=_optimize)
    expire = PythonOperator(task_id="expire_snapshots", python_callable=_expire_snapshots)
    orphans = PythonOperator(task_id="remove_orphan_files", python_callable=_remove_orphan_files)

    optimize >> expire >> orphans
