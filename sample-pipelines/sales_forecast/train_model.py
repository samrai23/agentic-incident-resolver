"""sales-forecast / train-model: SKU-level design matrix + least-squares weekly model.

The design matrix is dense (skus x weeks x features, float64) and is materialised in
blocks, so memory use grows with the size of the SKU catalogue.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from common.io import connect, read_mart, read_work, write_work
from common.runtime import StepLogger, run_step

STEP = "train-model"
N_FEATURES = 24
BLOCK_SKUS = 2_000


def estimate_bytes(n_skus: int, n_weeks: int) -> int:
    """Bytes needed by the design matrix (blocks + final concatenation)."""
    return 2 * n_skus * n_weeks * N_FEATURES * 8


def build_design_matrix(skus: pd.DataFrame, feats: pd.DataFrame, log: StepLogger) -> np.ndarray:
    weeks = np.sort(feats["week_start"].unique())
    n_skus, n_weeks = len(skus), len(weeks)
    log.info(f"building design matrix: {n_skus} skus x {n_weeks} weeks x {N_FEATURES} features")

    store_sales = (
        feats.pivot_table(index="store_id", columns="week_start", values="sales", aggfunc="sum")
        .reindex(columns=weeks)
        .fillna(0.0)
    )
    rng = np.random.default_rng(7)
    blocks: list[np.ndarray] = []
    n_blocks = (n_skus + BLOCK_SKUS - 1) // BLOCK_SKUS
    for i, start in enumerate(range(0, n_skus, BLOCK_SKUS)):
        part = skus.iloc[start : start + BLOCK_SKUS]
        block = np.empty((len(part), n_weeks, N_FEATURES), dtype=np.float64)
        base = store_sales.reindex(part["store_id"]).to_numpy(dtype=np.float64, na_value=0.0)
        block[:, :, 0] = base
        block[:, :, 1:] = rng.standard_normal((len(part), n_weeks, N_FEATURES - 1))
        blocks.append(block)
        if i % 10 == 0:
            log.info(f"materialised block {i + 1}/{n_blocks}")
    return np.concatenate(blocks, axis=0)


def fit(matrix: np.ndarray, feats: pd.DataFrame) -> np.ndarray:
    x = matrix.mean(axis=0)  # weeks x features
    y = feats.groupby("week_start")["sales"].sum().sort_index().to_numpy()
    coef, *_ = np.linalg.lstsq(x, y, rcond=None)
    return coef


def main(log: StepLogger) -> None:
    con = connect()
    skus = read_mart(con, "sku_catalog")
    feats = read_work(con, "features")
    log.info(f"sku catalogue: {len(skus)} skus across {skus['store_id'].nunique()} stores")
    matrix = build_design_matrix(skus, feats, log)
    coef = fit(matrix, feats)
    model = pd.DataFrame({"feature": [f"f{i}" for i in range(len(coef))], "coef": coef})
    uri = write_work(con, "model", model)
    log.info(f"model trained on {matrix.shape[0]} skus; coefficients written to {uri}")


if __name__ == "__main__":
    run_step(STEP, main)
