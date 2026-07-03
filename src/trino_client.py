"""
Shared Trino connection helper for the DAGs, init, and SQL checks.

Defaults target the in-container run (Docker service name). Overridable via env
so it also works from a host venv (TRINO_HOST=localhost).
"""
from __future__ import annotations

import os

from trino.dbapi import Connection, connect


def get_connection(schema: str | None = "noaa") -> Connection:
    return connect(
        host=os.getenv("TRINO_HOST", "trino-coordinator"),
        port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.getenv("TRINO_USER", "admin"),
        catalog="iceberg",
        schema=schema,
    )


def execute(sql: str, schema: str | None = "noaa") -> list[tuple]:
    """Run a single statement and return all rows (empty list for DDL/DML)."""
    conn = get_connection(schema)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        try:
            return cur.fetchall()
        except Exception:
            return []  # non-SELECT statements have no result set
    finally:
        conn.close()
