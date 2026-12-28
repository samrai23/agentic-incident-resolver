"""sales-forecast / feature-builder: weekly store-level features for the forecast model."""

from __future__ import annotations

import pandas as pd

from common.io import connect, read_mart, write_work
from common.runtime import StepLogger, run_step

STEP = "feature-builder"


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["store_id", "week_start"]).reset_index(drop=True)
    feats = pd.DataFrame(
        {
            "store_id": df["store_id"],
            "week_start": pd.to_datetime(df["week_start"]),
            "sales": df["sales"].astype("float64"),
            "units": df["units"].astype("int64"),
            "avg_price": df["sales"] / df["unit_qty"].clip(lower=1),
        }
    )
    by_store = feats.groupby("store_id", sort=False)
    feats["sales_lag_1"] = by_store["sales"].shift(1)
    feats["sales_lag_4"] = by_store["sales"].shift(4)
    feats["sales_roll_4"] = by_store["sales"].transform(
        lambda s: s.rolling(4, min_periods=1).mean()
    )
    feats["week_of_year"] = feats["week_start"].dt.isocalendar().week.astype("int64")
    return feats.fillna(0.0)


def main(log: StepLogger) -> None:
    con = connect()
    tx = read_mart(con, "transactions")
    log.info(f"loaded transactions: {len(tx)} rows, columns={list(tx.columns)}")
    feats = build_features(tx)
    uri = write_work(con, "features", feats)
    log.info(f"wrote {len(feats)} feature rows to {uri}")


if __name__ == "__main__":
    run_step(STEP, main)
