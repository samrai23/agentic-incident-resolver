"""Data-quality checks (DuckDB over Parquet) and the archived-log store (local and S3)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import boto3
import pandas as pd
import pytest
from moto import mock_aws

from pipeline.catalog import get_catalog
from pipeline.clients.dataquality import DataQuality, DataQualityError
from pipeline.clients.logstore import (
    LocalLogStore,
    S3LogStore,
    day_prefixes,
    find_workflow_logs,
    parse_key,
    step_from_pod,
    tail_lines,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "argo"


def _weeks(start: date, n: int, skip: set[int] = frozenset()) -> list[date]:
    return [start + timedelta(weeks=i) for i in range(n) if i not in skip]


def _transactions(weeks: list[date], stores: int = 10) -> pd.DataFrame:
    rows = [
        {"store_id": f"S{s:03d}", "week_start": w, "sales": 100.0 + s, "units": 10 + s}
        for w in weeks
        for s in range(stores)
    ]
    df = pd.DataFrame(rows)
    df["week_start"] = pd.to_datetime(df["week_start"]).dt.date
    return df


@pytest.fixture
def marts(tmp_path: Path) -> Path:
    base = tmp_path / "marts" / "acme"
    base.mkdir(parents=True)
    _transactions(_weeks(date(2026, 9, 7), 14)).to_parquet(base / "transactions.parquet")
    return tmp_path / "marts"


def _dq(marts: Path) -> DataQuality:
    return DataQuality(get_catalog(), marts.as_posix())


def test_healthy_table_passes_every_check(marts: Path) -> None:
    findings = _dq(marts).probe("acme", ("transactions",), as_of=date(2026, 12, 12))
    assert {f.check for f in findings} == {
        "schema_diff",
        "row_count",
        "nulls",
        "value_range",
        "freshness",
        "missing_periods",
    }
    assert all(f.passed for f in findings), [f for f in findings if not f.passed]


def test_each_check_detects_its_problem(tmp_path: Path) -> None:
    base = tmp_path / "acme"
    base.mkdir()
    df = _transactions(_weeks(date(2026, 9, 7), 10, skip={4, 5}))
    df.loc[0, "store_id"] = None
    df.loc[1, "sales"] = -5.0
    df.rename(columns={"units": "unit_qty"}).to_parquet(base / "transactions.parquet")
    dq = _dq(tmp_path)

    missing = dq.missing_periods("acme", "transactions")
    assert not missing.passed and "2 missing W period(s)" in missing.detail
    assert "2026-10-05, 2026-10-12" in missing.detail
    assert not dq.nulls("acme", "transactions", "store_id").passed
    vr = dq.value_range("acme", "transactions", "sales")
    assert not vr.passed and "1 of 80 rows violate >= 0" in vr.detail
    schema = dq.schema_diff("acme", "transactions")
    assert not schema.passed
    assert schema.detail == "missing columns: units; unexpected columns: unit_qty"
    fresh = dq.freshness("acme", "transactions", as_of=date(2026, 12, 12))
    assert not fresh.passed and "latest week_start=2026-11-09" in fresh.detail
    # probe checks only the columns that exist: the renamed column shows up once.
    checks = [f.check for f in dq.probe("acme", ("transactions",), date(2026, 12, 12))]
    assert checks.count("schema_diff") == 1 and "value_range" in checks


def test_row_count_bounds_come_from_the_catalogue(tmp_path: Path) -> None:
    base = tmp_path / "acme"
    base.mkdir()
    _transactions(_weeks(date(2026, 9, 7), 2), stores=3).to_parquet(base / "transactions.parquet")
    rc = _dq(tmp_path).row_count("acme", "transactions")
    assert not rc.passed and rc.detail == "6 rows (expected 100..any)"


def test_describe_table(marts: Path) -> None:
    d = _dq(marts).describe_table("acme", "transactions")
    assert d["rows"] == 140
    assert [c["name"] for c in d["columns"]] == ["store_id", "week_start", "sales", "units"]
    assert all(c["nulls"] == 0 for c in d["columns"])


@pytest.mark.parametrize(
    ("client", "table", "column"),
    [
        ("acme'; DROP TABLE x; --", "transactions", "store_id"),
        ("../etc", "transactions", "store_id"),
        ("acme", "secrets", "store_id"),
        ("acme", "transactions", 'store_id") FROM x; --'),
    ],
)
def test_names_are_validated_before_any_sql(marts: Path, client, table, column) -> None:
    with pytest.raises(DataQualityError):
        _dq(marts).nulls(client, table, column)


def test_value_range_needs_a_contract(marts: Path) -> None:
    with pytest.raises(DataQualityError, match="no value contract"):
        _dq(marts).value_range("acme", "transactions", "store_id")


def test_unreadable_table_is_a_finding_not_a_crash(tmp_path: Path) -> None:
    findings = _dq(tmp_path).probe("acme", ("transactions",), date(2026, 12, 12))
    assert len(findings) == 1 and not findings[0].passed
    assert findings[0].detail.startswith("table unreadable")


# ----------------------------------------------------------------------------- log store
def test_key_helpers() -> None:
    key = (
        "argo-wf-artifacts/pl-a-ns/2026/12/12/sales-forecast-x7k2p/"
        "sales-forecast-x7k2p-train-model-1305269400/main.log"
    )
    obj = parse_key(key, "argo-wf-artifacts")
    assert (obj.namespace, obj.workflow, obj.step) == (
        "pl-a-ns",
        "sales-forecast-x7k2p",
        "train-model",
    )
    assert parse_key("argo-wf-artifacts/pl-a-ns/x/main.log", "argo-wf-artifacts") is None
    assert parse_key("other/pl-a-ns/2026/12/12/w/p/main.log", "argo-wf-artifacts") is None
    assert step_from_pod("wf-ab1c2-input-sanity-42", "wf-ab1c2") == "input-sanity"
    assert day_prefixes("r", "ns", date(2026, 12, 1), 1) == [
        "r/ns/2026/12/01/",
        "r/ns/2026/11/30/",
        "r/ns/2026/12/02/",
    ]
    assert tail_lines("a\nb\nc", 2) == "b\nc" and tail_lines("a\nb", 0) == "a\nb"


def test_local_store_uses_s3_timestamps_from_the_index() -> None:
    store = LocalLogStore(FIXTURES / "upstream_timeout" / "logs")
    logs = find_workflow_logs(store, "pl-urbancart-ns", "promo-uplift-j466n", date(2026, 12, 13), 2)
    steps = [o.step for o in logs]
    assert steps.count("publish-results") == 3
    stamps = [o.last_modified for o in logs]
    assert stamps == sorted(stamps) and stamps[0].year == 2026  # not the checkout's mtime


@mock_aws
def test_s3_store_lists_reads_and_tails_large_logs() -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="argo-artifacts")
    prefix = "argo-wf-artifacts/pl-a-ns/2026/12/12/wf-ab1c2"
    s3.put_object(
        Bucket="argo-artifacts", Key=f"{prefix}/wf-ab1c2-load-1/main.log", Body=b"one\ntwo\n"
    )
    big = b"x" * 3000 + b"\nTAIL\n"
    s3.put_object(Bucket="argo-artifacts", Key=f"{prefix}/wf-ab1c2-train-2/main.log", Body=big)
    s3.put_object(Bucket="argo-artifacts", Key=f"{prefix}/not-a-log.txt", Body=b"-")

    store = S3LogStore(s3, "argo-artifacts", "argo-wf-artifacts")
    logs = find_workflow_logs(store, "pl-a-ns", "wf-ab1c2", date(2026, 12, 13), 2)
    assert sorted(o.step for o in logs) == ["load", "train"]
    assert all(
        o.size > 0 and o.last_modified > datetime(2020, 1, 1, tzinfo=timezone.utc) for o in logs
    )
    assert store.read(f"{prefix}/wf-ab1c2-load-1/main.log") == "one\ntwo\n"
    tail = store.read(f"{prefix}/wf-ab1c2-train-2/main.log", max_bytes=100)
    assert tail.endswith("TAIL\n") and len(tail) == 100  # ranged GET of the tail only
