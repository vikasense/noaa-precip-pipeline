"""
noaa_transform — incremental transformations over Trino/Iceberg.

Three independent, incremental transforms fan out in parallel; each maintains its
own watermark in noaa.transform_state and operates on new data only (MERGE), so
re-running converges instead of accumulating. Transform logic lives in src/transforms.py
(on PYTHONPATH); this file is just the Airflow wiring.
"""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from transforms import run_missing_ratio, run_rolling_avg_7d, run_stations_latest

with DAG(
    dag_id="noaa_transform",
    description="Incremental NOAA precipitation transforms (Trino/Iceberg).",
    start_date=pendulum.datetime(2010, 1, 1, tz="UTC"),
    schedule="@daily",      # self-polls; watermark makes empty runs safe no-ops
    catchup=False,          # no backfill of historical runs
    tags=["noaa", "transform"],
) as dag:
    PythonOperator(task_id="missing_ratio", python_callable=run_missing_ratio)
    PythonOperator(task_id="rolling_avg_7d", python_callable=run_rolling_avg_7d)
    PythonOperator(task_id="stations_latest", python_callable=run_stations_latest)
    # No inter-task dependencies: the three are independent and each self-watermarks.
