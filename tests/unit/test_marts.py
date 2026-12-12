from __future__ import annotations

import itertools
from datetime import date

import pandas as pd

from _lib.marts import (
    LocalMartStore,
    SeedParams,
    build_table,
    load_seed_params,
    read_table,
    to_parquet_bytes,
    week_starts,
)
from conftest import FIXED_AS_OF, FIXTURES

EXPECTED_COLUMNS = {
    "transactions": ["store_id", "week_start", "sales", "units"],
    "sku_catalog": ["sku_id", "store_id"],
    "promotions": ["promo_id", "store_id", "discount_pct", "promo_sales", "baseline_sales"],
}


def test_columns_match_spec(seed_params):
    for table, cols in EXPECTED_COLUMNS.items():
        assert list(build_table(seed_params, "freshmart", table).columns) == cols


def test_transactions_are_52_weeks_by_8_stores(seed_params):
    tx = build_table(seed_params, "freshmart", "transactions")
    assert len(tx) == 52 * 8
    assert tx["store_id"].nunique() == 8
    weeks = sorted(set(tx["week_start"]))
    assert len(weeks) == 52
    assert all(w.weekday() == 0 for w in weeks), "weeks start on Monday"
    assert all((b - a).days == 7 for a, b in itertools.pairwise(weeks))
    assert weeks[-1] < date.fromisoformat(FIXED_AS_OF)


def test_week_starts_last_full_week():
    # 2026-11-16 is a Monday -> last full week starts 2026-11-09
    assert week_starts(date(2026, 11, 16), 2) == [date(2026, 11, 2), date(2026, 11, 9)]
    assert week_starts(date(2026, 11, 18), 1) == [date(2026, 11, 9)]


def test_generation_is_deterministic(seed_params):
    for table in EXPECTED_COLUMNS:
        a = to_parquet_bytes(build_table(seed_params, "urbancart", table))
        b = to_parquet_bytes(build_table(seed_params, "urbancart", table))
        assert a == b


def test_clients_differ(seed_params):
    a = build_table(seed_params, "freshmart", "transactions")
    b = build_table(seed_params, "urbancart", "transactions")
    assert not a.equals(b)


def test_healthy_values_are_sane(seed_params):
    promos = build_table(seed_params, "urbancart", "promotions")
    assert promos["promo_id"].notna().all() and promos["promo_id"].is_unique
    assert (promos["baseline_sales"] > 0).all()
    skus = build_table(seed_params, "freshmart", "sku_catalog")
    assert len(skus) == 8 * 150
    assert not skus.duplicated().any()


def test_seed_roundtrip(mart_dir, seed_params):
    store = LocalMartStore(mart_dir)
    params, clients = load_seed_params(store)
    assert params == seed_params
    assert clients == ["freshmart", "urbancart"]
    pd.testing.assert_frame_equal(
        read_table(store, "freshmart", "promotions"),
        build_table(seed_params, "freshmart", "promotions"),
    )


def test_committed_fixture_marts_match_generator():
    """tests/fixtures/marts was produced by seed_marts.py --as-of 2026-11-16 --seed 42."""
    store = LocalMartStore(FIXTURES / "marts")
    params = SeedParams(as_of=FIXED_AS_OF, seed=42)
    for client in ("freshmart", "urbancart"):
        for table in EXPECTED_COLUMNS:
            pd.testing.assert_frame_equal(
                read_table(store, client, table), build_table(params, client, table)
            )
