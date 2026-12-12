"""promo-uplift / load-promos: load and validate the promotions mart."""

from __future__ import annotations

import pandas as pd

from common.io import connect, read_mart, write_work
from common.runtime import StepLogger, run_step

STEP = "load-promos"
REQUIRED = ("promo_id", "store_id", "discount_pct", "promo_sales", "baseline_sales")


def validate(df: pd.DataFrame) -> pd.DataFrame:
    missing_cols = [c for c in REQUIRED if c not in df.columns]
    if missing_cols:
        raise ValueError(f"promotions is missing column(s): {', '.join(missing_cols)}")
    null_ids = int(df["promo_id"].isna().sum())
    if null_ids:
        raise ValueError(
            f"promotions has {null_ids} row(s) with null promo_id; promotions cannot be keyed"
        )
    dupes = int(df["promo_id"].duplicated().sum())
    if dupes:
        raise ValueError(f"promotions has {dupes} duplicate promo_id value(s)")
    out = df.copy()
    out["promo_sales"] = out["promo_sales"].astype("float64")
    out["baseline_sales"] = out["baseline_sales"].astype("float64")
    return out


def main(log: StepLogger) -> None:
    con = connect()
    promos = read_mart(con, "promotions")
    log.info(f"loaded promotions: {len(promos)} rows for {promos['store_id'].nunique()} stores")
    clean = validate(promos)
    uri = write_work(con, "promos", clean)
    log.info(f"wrote {len(clean)} validated promotions to {uri}")


if __name__ == "__main__":
    run_step(STEP, main)
