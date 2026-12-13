"""Data Quality MCP server: freshness, missing periods, volume, nulls, schema drift.

DuckDB reads `s3://marts/<client>/<table>.parquet`. Tables, columns and expectations come
from `config/pipelines.yaml`; unknown names are refused before any SQL is built.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import duckdb
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from mcp_servers._common import READ_ONLY, add_healthz, guarded
from pipeline.clients.dataquality import DataQuality, DataQualityError
from pipeline.models import DataQualityFinding
from pipeline.settings import Settings, get_settings

INSTRUCTIONS = (
    "Read-only data-quality checks on a client's marts (Parquet via DuckDB). Tables: see "
    "list_tables. Each check returns {table, check, passed, detail}; describe_table shows "
    "columns, types, row count and null counts."
)

_ERRORS = (DataQualityError, duckdb.Error)


def _finding(f: DataQualityFinding) -> dict[str, Any]:
    return f.model_dump(mode="json")


def build_server(dq: DataQuality) -> MCPServer:
    server = MCPServer(
        name="data-quality-mcp",
        title="Marts data quality (read-only)",
        instructions=INSTRUCTIONS,
        version="0.3.0",
    )
    add_healthz(server, "data-quality-mcp")

    @server.tool(
        title="List tables",
        description="Catalogued mart tables with their expectations (schema, keys, cadence).",
        annotations=READ_ONLY,
    )
    def list_tables() -> dict[str, Any]:
        return {
            "tables": {
                name: spec.model_dump(mode="json", by_alias=True, exclude_none=True)
                for name, spec in dq.catalog.tables.items()
            }
        }

    @server.tool(
        title="Freshness",
        description="Age of the newest date in the table vs. its freshness limit, as of `as_of`.",
        annotations=READ_ONLY,
    )
    def freshness(client: str, table: str, as_of: str = "") -> dict[str, Any]:
        try:
            day = date.fromisoformat(as_of) if as_of else date.today()
        except ValueError as exc:
            raise ToolError(f"invalid as_of {as_of!r}: use YYYY-MM-DD") from exc
        return _finding(guarded(lambda: dq.freshness(client, table, day), *_ERRORS))

    @server.tool(
        title="Missing periods",
        description="Dates absent between the first and last period, at the table's cadence.",
        annotations=READ_ONLY,
    )
    def missing_periods(client: str, table: str) -> dict[str, Any]:
        return _finding(guarded(lambda: dq.missing_periods(client, table), *_ERRORS))

    @server.tool(
        title="Row count",
        description="Row count against the table's expected bounds.",
        annotations=READ_ONLY,
    )
    def row_count(client: str, table: str) -> dict[str, Any]:
        return _finding(guarded(lambda: dq.row_count(client, table), *_ERRORS))

    @server.tool(
        title="Nulls",
        description="Null count of one column.",
        annotations=READ_ONLY,
    )
    def nulls(client: str, table: str, column: str) -> dict[str, Any]:
        return _finding(guarded(lambda: dq.nulls(client, table, column), *_ERRORS))

    @server.tool(
        title="Value range",
        description="Rows violating a column's value contract (e.g. baseline_sales > 0).",
        annotations=READ_ONLY,
    )
    def value_range(client: str, table: str, column: str) -> dict[str, Any]:
        return _finding(guarded(lambda: dq.value_range(client, table, column), *_ERRORS))

    @server.tool(
        title="Schema diff",
        description="Missing, unexpected and retyped columns vs. the expected schema.",
        annotations=READ_ONLY,
    )
    def schema_diff(client: str, table: str) -> dict[str, Any]:
        return _finding(guarded(lambda: dq.schema_diff(client, table), *_ERRORS))

    @server.tool(
        title="Describe table",
        description="Actual columns, types, row count and per-column null counts.",
        annotations=READ_ONLY,
    )
    def describe_table(client: str, table: str) -> dict[str, Any]:
        return guarded(lambda: dq.describe_table(client, table), *_ERRORS)

    return server


def build_from_settings(settings: Settings | None = None) -> MCPServer:
    from pipeline.catalog import get_catalog

    s = settings or get_settings()
    return build_server(DataQuality.from_settings(s, get_catalog()))
