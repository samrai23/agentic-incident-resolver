"""promo-uplift / uplift-calc: percentage uplift of promo sales over baseline."""

from __future__ import annotations

import pandas as pd

from common.io import connect, read_work, write_work
from common.runtime import StepLogger, run_step

STEP = "uplift-calc"


def uplift_pct(promo_sales: float, baseline_sales: float) -> float:
    if baseline_sales == 0.0:
        return float("nan")
    return (promo_sales - baseline_sales) / baseline_sales * 100.0


def compute_uplift(promos: pd.DataFrame) -> pd.DataFrame:
    out = promos.copy()
    out["uplift_pct"] = [
        uplift_pct(p, b)
        for p, b in zip(out["promo_sales"].tolist(), out["baseline_sales"].tolist(), strict=True)
    ]
    return out


def main(log: StepLogger) -> None:
    con = connect()
    promos = read_work(con, "promos")
    log.info(f"computing uplift for {len(promos)} promotions")
    result = compute_uplift(promos)
    uri = write_work(con, "uplift", result)
    log.info(f"mean uplift {result['uplift_pct'].mean():.2f}% written to {uri}")


if __name__ == "__main__":
    run_step(STEP, main)
