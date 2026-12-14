"""DuckDB-backed readers/writers for client marts and per-run work files.

Locations come from the environment:

* ``MARTS_BASE``  e.g. ``s3://marts`` (cluster) or a local directory (tests)
* ``WORK_BASE``   e.g. ``s3://argo-artifacts/work/<workflow>`` or a local directory
* ``CLIENT``      client name, e.g. ``freshmart``
* ``S3_ENDPOINT`` / ``S3_ACCESS_KEY`` / ``S3_SECRET_KEY`` for s3:// locations

Marts live at ``<MARTS_BASE>/<client>/<table>.parquet``.
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pandas as pd


def _is_s3(uri: str) -> bool:
    return uri.startswith("s3://")


def connect() -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB connection, configured for S3 when needed."""
    con = duckdb.connect(":memory:")
    ext_dir = os.environ.get("DUCKDB_EXTENSION_DIRECTORY")
    if ext_dir:
        con.execute(f"SET extension_directory = '{ext_dir}'")
    if _is_s3(os.environ.get("MARTS_BASE", "")) or _is_s3(os.environ.get("WORK_BASE", "")):
        endpoint = os.environ["S3_ENDPOINT"]
        endpoint = endpoint.removeprefix("http://").removeprefix("https://")
        con.execute("LOAD httpfs")
        con.execute(
            f"""
            CREATE OR REPLACE SECRET marts_s3 (
                TYPE s3,
                KEY_ID {_quote(os.environ["S3_ACCESS_KEY"])},
                SECRET {_quote(os.environ["S3_SECRET_KEY"])},
                ENDPOINT {_quote(endpoint)},
                URL_STYLE 'path',
                USE_SSL false,
                REGION 'us-east-1'
            )
            """
        )
    return con


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def mart_uri(table: str, client: str | None = None) -> str:
    base = os.environ["MARTS_BASE"].rstrip("/")
    client = client or os.environ["CLIENT"]
    return f"{base}/{client}/{table}.parquet"


def work_uri(name: str) -> str:
    base = os.environ["WORK_BASE"].rstrip("/")
    return f"{base}/{name}.parquet"


def read_mart(con: duckdb.DuckDBPyConnection, table: str, sql: str | None = None) -> pd.DataFrame:
    """Read a mart table. ``sql`` may reference the table as ``t``."""
    uri = mart_uri(table)
    query = sql or "SELECT * FROM t"
    return con.execute(f"WITH t AS (SELECT * FROM read_parquet('{uri}')) {query}").df()


def read_work(con: duckdb.DuckDBPyConnection, name: str) -> pd.DataFrame:
    return con.execute(f"SELECT * FROM read_parquet('{work_uri(name)}')").df()


def write_work(con: duckdb.DuckDBPyConnection, name: str, df: pd.DataFrame) -> str:
    uri = work_uri(name)
    if not _is_s3(uri):
        Path(uri).parent.mkdir(parents=True, exist_ok=True)
    con.register("frame_to_write", df)
    con.execute(f"COPY frame_to_write TO '{uri}' (FORMAT parquet)")
    con.unregister("frame_to_write")
    return uri
