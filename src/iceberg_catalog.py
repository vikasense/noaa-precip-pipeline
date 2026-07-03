"""
Shared PyIceberg catalog loader.

Defaults target the in-container run (Docker service names), matching the provided
stack. Every value is overridable via env var so the same code works from a host
venv (point ICEBERG_REST_URI / S3_ENDPOINT at localhost) if desired.
"""
from __future__ import annotations

import os

from pyiceberg.catalog import load_catalog


def get_catalog(name: str = "noaa"):
    return load_catalog(
        name,
        **{
            "type": "rest",
            "uri": os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181"),
            "s3.endpoint": os.getenv("S3_ENDPOINT", "http://minio:9000"),
            "s3.access-key-id": os.getenv("S3_ACCESS_KEY_ID", "admin"),
            "s3.secret-access-key": os.getenv("S3_SECRET_ACCESS_KEY", "admin12345"),
            "s3.path-style-access": "true",
            "s3.region": os.getenv("S3_REGION", "us-east-1"),
        },
    )
