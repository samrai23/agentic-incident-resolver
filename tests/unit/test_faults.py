from __future__ import annotations

import numpy as np
import pytest

from _lib import faults
from _lib.catalog import SCENARIOS
from _lib.marts import build_table


@pytest.fixture
def rng():
    return np.random.default_rng(0)


def test_every_scenario_has_a_mechanism():
    handled = set(faults.DATA_FAULTS) | {"upstream_timeout", "bad_deploy"}
    assert handled == set(SCENARIOS)


@pytest.mark.parametrize("seed", range(12))
def test_missing_dates_leaves_internal_gap(seed_params, seed):
    tx = build_table(seed_params, "freshmart", "transactions")
    out, details = faults.missing_dates(tx, np.random.default_rng(seed))
    removed = details["weeks_removed"]
    assert 1 <= len(removed) <= 4
    weeks_before = sorted(set(tx["week_start"]))
    weeks_after = sorted(set(out["week_start"]))
    assert weeks_after[-1] == weeks_before[-1], "latest week kept so the gap is internal"
    assert len(weeks_after) == 52 - len(removed)
    assert len(out) == len(tx) - 8 * len(removed)


def test_schema_drift_renames_store_id(seed_params, rng):
    out, _ = faults.schema_drift(build_table(seed_params, "freshmart", "transactions"), rng)
    assert "store_id" not in out.columns and "store_code" in out.columns


def test_oom_multiplies_catalogue(seed_params, rng):
    skus = build_table(seed_params, "freshmart", "sku_catalog")
    out, details = faults.oom(skus, rng)
    assert len(out) == len(skus) * faults.OOM_DEFAULT_FACTOR
    assert out["sku_id"].is_unique
    assert details["rows_after"] == len(out)


def test_null_keys(seed_params, rng):
    promos = build_table(seed_params, "urbancart", "promotions")
    out, details = faults.null_keys(promos, rng)
    assert out["promo_id"].isna().sum() == details["null_rows"] >= 1
    assert len(out) == len(promos)


def test_zero_baseline_adds_new_store(seed_params, rng):
    promos = build_table(seed_params, "urbancart", "promotions")
    out, details = faults.zero_baseline(promos, rng)
    new = out[out["store_id"] == details["new_store"]]
    assert details["new_store"] not in set(promos["store_id"])
    assert len(new) == details["rows_added"] and (new["baseline_sales"] == 0).all()
    assert out["promo_id"].notna().all() and out["promo_id"].is_unique


def test_bad_deploy_patch_is_exact():
    from _lib.paths import SAMPLE_PIPELINES

    src = (SAMPLE_PIPELINES / faults.BAD_DEPLOY_FILE).read_text(encoding="utf-8")
    patched = faults.apply_bad_deploy(src)
    assert patched != src and patched.count('"unit_qty"') == 1
    with pytest.raises(ValueError):
        faults.apply_bad_deploy(patched)
