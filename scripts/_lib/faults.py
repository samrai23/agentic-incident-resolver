"""Pure data mutations behind the data/memory failure scenarios.

Each function takes a healthy table and returns ``(broken_table, details)``. ``details``
is ground truth for evaluation only; it is written to data/runs/injected.jsonl and
nowhere else.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

import numpy as np
import pandas as pd

OOM_DEFAULT_FACTOR = 250


def missing_dates(tx: pd.DataFrame, rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    """Delete 1-4 consecutive recent weeks, keeping the latest week so a gap remains."""
    weeks = sorted({_as_date(w) for w in tx["week_start"]})
    k = int(rng.integers(1, 5))
    removed = weeks[-1 - k : -1]
    keep = ~tx["week_start"].map(_as_date).isin(set(removed))
    return tx.loc[keep].reset_index(drop=True), {
        "table": "transactions",
        "weeks_removed": [w.isoformat() for w in removed],
    }


def schema_drift(tx: pd.DataFrame, rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    """Upstream renamed store_id -> store_code."""
    del rng
    return tx.rename(columns={"store_id": "store_code"}), {
        "table": "transactions",
        "renamed": {"store_id": "store_code"},
    }


def oom(
    skus: pd.DataFrame, rng: np.random.Generator, factor: int = OOM_DEFAULT_FACTOR
) -> tuple[pd.DataFrame, dict]:
    """Multiply the SKU catalogue so the dense design matrix cannot fit in memory."""
    del rng
    n = len(skus)
    repeated = pd.concat([skus] * factor, ignore_index=True)
    repeated["sku_id"] = [f"SKU{i + 1:07d}" for i in range(len(repeated))]
    return repeated, {"table": "sku_catalog", "rows_before": n, "rows_after": len(repeated)}


def null_keys(promos: pd.DataFrame, rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    """Null out promo_id on 10-25% of rows (at least one)."""
    out = promos.copy()
    n = max(1, round(len(out) * float(rng.uniform(0.10, 0.25))))
    idx = np.sort(rng.choice(len(out), size=n, replace=False))
    out["promo_id"] = out["promo_id"].astype(object)
    out.loc[idx, "promo_id"] = None
    return out, {"table": "promotions", "null_rows": int(n)}


def zero_baseline(promos: pd.DataFrame, rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    """A newly opened store arrives with baseline_sales = 0 (no history yet)."""
    existing = sorted(promos["store_id"].unique())
    new_store = f"S{int(existing[-1][1:]) + 1:03d}"
    next_id = max(int(p[2:]) for p in promos["promo_id"]) + 1
    n_new = int(rng.integers(2, 4))
    rows = [
        {
            "promo_id": f"PR{next_id + i:04d}",
            "store_id": new_store,
            "discount_pct": float(rng.choice([10.0, 15.0, 20.0])),
            "promo_sales": round(float(rng.uniform(1_500, 4_000)), 2),
            "baseline_sales": 0.0,
        }
        for i in range(n_new)
    ]
    out = pd.concat([promos, pd.DataFrame(rows)], ignore_index=True)
    return out, {"table": "promotions", "new_store": new_store, "rows_added": n_new}


DATA_FAULTS: dict[str, tuple[str, Any]] = {
    "missing_dates": ("transactions", missing_dates),
    "schema_drift": ("transactions", schema_drift),
    "oom": ("sku_catalog", oom),
    "null_keys": ("promotions", null_keys),
    "zero_baseline": ("promotions", zero_baseline),
}

# The breaking code change for `bad_deploy`: a renamed column reference.
BAD_DEPLOY_FILE = "sales_forecast/feature_builder.py"
BAD_DEPLOY_OLD = '"avg_price": df["sales"] / df["units"].clip(lower=1),'
BAD_DEPLOY_NEW = '"avg_price": df["sales"] / df["unit_qty"].clip(lower=1),'
BAD_DEPLOY_MESSAGE = "refactor(sales_forecast): use unit_qty naming in price features"


def apply_bad_deploy(source: str) -> str:
    if BAD_DEPLOY_OLD not in source:
        raise ValueError(f"expected code not found in {BAD_DEPLOY_FILE}; is the repo healthy?")
    return source.replace(BAD_DEPLOY_OLD, BAD_DEPLOY_NEW, 1)


def _as_date(value: Any) -> date:
    if isinstance(value, datetime):  # includes pd.Timestamp
        return value.date()
    if isinstance(value, date):
        return value
    return pd.Timestamp(value).date()
