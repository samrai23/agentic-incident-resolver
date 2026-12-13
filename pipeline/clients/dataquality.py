"""Data-quality checks over the Parquet marts with DuckDB (the v3 "Data Quality MCP", on
S3 instead of BigQuery).

Each check reads `s3://<marts_bucket>/<client>/<table>.parquet` (or a local directory in
tests) and returns a `DataQualityFinding` saying what it saw, so the evidence is
self-explanatory. Expectations (schema, key columns, date column, volume bounds) come only
from `config/pipelines.yaml`, i.e. from the healthy design, never from a failure.

Table and column names are checked against that catalogue and client names against a
strict pattern before they reach SQL, so a tool caller (an LLM) can't inject SQL.
"""

from __future__ import annotations

import os
import re
import threading
from datetime import date, timedelta
from typing import Any

import duckdb

from pipeline.catalog import Catalog, TableSpec
from pipeline.models import DataQualityFinding
from pipeline.settings import Settings

_CLIENT = re.compile(r"^[a-z0-9][a-z0-9-]{0,40}$")
_FREQ_DAYS = {"D": 1, "W": 7}


class DataQualityError(ValueError):
    """Bad request (unknown table/column/client), as opposed to a failed check."""


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class DataQuality:
    def __init__(
        self,
        catalog: Catalog,
        marts_base: str,
        *,
        s3_endpoint: str = "",
        s3_access_key: str = "",
        s3_secret_key: str = "",
    ) -> None:
        self.catalog = catalog
        self.marts_base = marts_base.rstrip("/")
        self._s3 = (s3_endpoint, s3_access_key, s3_secret_key)
        self._local = threading.local()

    @classmethod
    def from_settings(cls, s: Settings, catalog: Catalog) -> DataQuality:
        return cls(
            catalog,
            f"s3://{s.marts_bucket}",
            s3_endpoint=s.s3_endpoint,
            s3_access_key=s.s3_access_key,
            s3_secret_key=s.s3_secret_key.get_secret_value(),
        )

    # ------------------------------------------------------------------ plumbing
    def _con(self) -> duckdb.DuckDBPyConnection:
        """One connection per thread (DuckDB connections aren't shared across threads)."""
        con = getattr(self._local, "con", None)
        if con is not None:
            return con
        con = duckdb.connect(":memory:")
        ext_dir = os.environ.get("DUCKDB_EXTENSION_DIRECTORY")
        if ext_dir:
            con.execute(f"SET extension_directory = {_quote(ext_dir)}")
        if self.marts_base.startswith("s3://"):
            endpoint, key, secret = self._s3
            host = endpoint.removeprefix("http://").removeprefix("https://")
            con.execute("INSTALL httpfs")
            con.execute("LOAD httpfs")
            con.execute(
                f"""CREATE OR REPLACE SECRET marts_s3 (
                    TYPE s3, KEY_ID {_quote(key)}, SECRET {_quote(secret)},
                    ENDPOINT {_quote(host)}, URL_STYLE 'path',
                    USE_SSL {"true" if endpoint.startswith("https://") else "false"},
                    REGION 'us-east-1')"""
            )
        self._local.con = con
        return con

    def _table(self, table: str) -> TableSpec:
        spec = self.catalog.tables.get(table)
        if spec is None:
            raise DataQualityError(f"unknown table {table!r}; known: {sorted(self.catalog.tables)}")
        return spec

    def _source(self, client: str, table: str) -> str:
        if not _CLIENT.match(client):
            raise DataQualityError(f"invalid client {client!r}")
        self._table(table)
        return f"read_parquet({_quote(f'{self.marts_base}/{client}/{table}.parquet')})"

    def _column(self, spec: TableSpec, column: str) -> str:
        if column not in spec.schema_:
            raise DataQualityError(f"{spec.name} has no column {column!r}")
        return '"' + column + '"'

    def _one(self, sql: str) -> tuple[Any, ...]:
        row = self._con().execute(sql).fetchone()
        assert row is not None
        return row

    # ------------------------------------------------------------------ checks
    def row_count(self, client: str, table: str) -> DataQualityFinding:
        spec = self._table(table)
        (n,) = self._one(f"SELECT count(*) FROM {self._source(client, table)}")
        lo, hi = spec.min_rows, spec.max_rows
        passed = n > 0 and (lo is None or n >= lo) and (hi is None or n <= hi)
        bounds = f" (expected {lo if lo is not None else 1}..{hi if hi is not None else 'any'})"
        return DataQualityFinding(
            table=table, check="row_count", passed=passed, detail=f"{n} rows{bounds}"
        )

    def freshness(self, client: str, table: str, as_of: date) -> DataQualityFinding:
        spec = self._table(table)
        if not spec.date_column:
            raise DataQualityError(f"{table} has no date column")
        col = self._column(spec, spec.date_column)
        (latest,) = self._one(f"SELECT max({col}) FROM {self._source(client, table)}")
        if latest is None:
            return DataQualityFinding(table=table, check="freshness", passed=False, detail="empty")
        latest_d = latest if isinstance(latest, date) else date.fromisoformat(str(latest)[:10])
        age = (as_of - latest_d).days
        limit = spec.freshness_days
        return DataQualityFinding(
            table=table,
            check="freshness",
            passed=age <= limit,
            detail=f"latest {spec.date_column}={latest_d.isoformat()}, {age} days before "
            f"{as_of.isoformat()} (limit {limit})",
        )

    def missing_periods(self, client: str, table: str) -> DataQualityFinding:
        """Periods absent between the first and last period present."""
        spec = self._table(table)
        if not spec.date_column or spec.frequency not in _FREQ_DAYS:
            raise DataQualityError(f"{table} has no regular date column")
        col = self._column(spec, spec.date_column)
        rows = (
            self._con()
            .execute(
                f"SELECT DISTINCT CAST({col} AS DATE) AS d "
                f"FROM {self._source(client, table)} ORDER BY d"
            )
            .fetchall()
        )
        present = [r[0] for r in rows if r[0] is not None]
        if not present:
            return DataQualityFinding(
                table=table, check="missing_periods", passed=False, detail="no periods at all"
            )
        step = timedelta(days=_FREQ_DAYS[spec.frequency])
        have = set(present)
        missing: list[date] = []
        d = present[0]
        while d <= present[-1]:
            if d not in have:
                missing.append(d)
            d += step
        detail = (
            f"{len(missing)} missing {spec.frequency} period(s) between {present[0]} and "
            f"{present[-1]}: {', '.join(m.isoformat() for m in missing[:20])}"
            if missing
            else f"complete: {len(present)} periods {present[0]}..{present[-1]}"
        )
        return DataQualityFinding(
            table=table, check="missing_periods", passed=not missing, detail=detail
        )

    def nulls(self, client: str, table: str, column: str) -> DataQualityFinding:
        spec = self._table(table)
        col = self._column(spec, column)
        n, null_n = self._one(
            f"SELECT count(*), count(*) - count({col}) FROM {self._source(client, table)}"
        )
        return DataQualityFinding(
            table=table,
            check="nulls",
            passed=null_n == 0,
            detail=f"{column}: {null_n} null of {n} rows",
        )

    def value_range(self, client: str, table: str, column: str) -> DataQualityFinding:
        """Rows whose `column` breaks the table's value contract (config `ranges`)."""
        spec = self._table(table)
        bounds = spec.ranges.get(column)
        if bounds is None:
            raise DataQualityError(f"{table}.{column} has no value contract in the catalogue")
        col = self._column(spec, column)
        n, bad, lo, hi = self._one(
            f"SELECT count(*), count(*) FILTER (WHERE {bounds.sql(col)}), min({col}), max({col}) "
            f"FROM {self._source(client, table)}"
        )
        return DataQualityFinding(
            table=table,
            check="value_range",
            passed=bad == 0,
            detail=f"{column}: {bad} of {n} rows violate {bounds.describe()} "
            f"(observed min {lo}, max {hi})",
        )

    def schema_diff(self, client: str, table: str) -> DataQualityFinding:
        spec = self._table(table)
        rows = (
            self._con().execute(f"DESCRIBE SELECT * FROM {self._source(client, table)}").fetchall()
        )
        actual = {r[0]: str(r[1]).upper() for r in rows}
        expected = {k: v.upper() for k, v in spec.schema_.items()}
        missing = sorted(set(expected) - set(actual))
        extra = sorted(set(actual) - set(expected))
        changed = sorted(c for c in set(expected) & set(actual) if expected[c] != actual[c])
        parts = []
        if missing:
            parts.append(f"missing columns: {', '.join(missing)}")
        if extra:
            parts.append(f"unexpected columns: {', '.join(extra)}")
        if changed:
            parts.append(
                "type changes: " + ", ".join(f"{c} {expected[c]}->{actual[c]}" for c in changed)
            )
        return DataQualityFinding(
            table=table,
            check="schema_diff",
            passed=not parts,
            detail="; ".join(parts) or "schema matches the expected columns and types",
        )

    def describe_table(self, client: str, table: str) -> dict[str, Any]:
        """Columns, types, row count and per-column null counts (for exploration)."""
        src = self._source(client, table)
        rows = self._con().execute(f"DESCRIBE SELECT * FROM {src}").fetchall()
        columns = [{"name": r[0], "type": str(r[1])} for r in rows]
        nulls = ", ".join(
            'count(*) - count("' + c["name"].replace('"', '""') + '")' for c in columns
        )
        counts = self._one(f"SELECT count(*), {nulls} FROM {src}")
        for c, null_n in zip(columns, counts[1:], strict=True):
            c["nulls"] = int(null_n)
        return {"client": client, "table": table, "rows": int(counts[0]), "columns": columns}

    # ------------------------------------------------------------------ probe
    def probe(self, client: str, tables: tuple[str, ...], as_of: date) -> list[DataQualityFinding]:
        """Every applicable check for the marts a failing step reads.

        Checks are chosen from the columns the table really has, so a renamed column shows
        up once (in schema_diff) instead of breaking the other checks.
        """
        findings: list[DataQualityFinding] = []
        for table in tables:
            spec = self._table(table)
            try:
                rows = (
                    self._con()
                    .execute(f"DESCRIBE SELECT * FROM {self._source(client, table)}")
                    .fetchall()
                )
            except duckdb.Error as exc:
                findings.append(
                    DataQualityFinding(
                        table=table,
                        check="row_count",
                        passed=False,
                        detail=f"table unreadable: {str(exc).splitlines()[0][:300]}",
                    )
                )
                continue
            actual = {r[0] for r in rows}
            findings.append(self.schema_diff(client, table))
            findings.append(self.row_count(client, table))
            findings += [self.nulls(client, table, c) for c in spec.key_columns if c in actual]
            findings += [self.value_range(client, table, c) for c in spec.ranges if c in actual]
            if spec.date_column and spec.date_column in actual:
                findings.append(self.freshness(client, table, as_of))
                if spec.frequency in _FREQ_DAYS:
                    findings.append(self.missing_periods(client, table))
        return findings
