"""sales-forecast / input-sanity: make sure the weekly transactions mart is complete."""

from __future__ import annotations

import pandas as pd

from common.io import connect, read_mart
from common.runtime import StepLogger, run_step

STEP = "input-sanity"


def missing_weeks(week_starts: pd.Series) -> list[str]:
    """Return ISO dates of weeks absent between the first and last week present."""
    weeks = pd.to_datetime(week_starts).drop_duplicates().sort_values()
    if weeks.empty:
        return []
    expected = pd.date_range(weeks.iloc[0], weeks.iloc[-1], freq="7D")
    missing = expected.difference(pd.DatetimeIndex(weeks))
    return [d.date().isoformat() for d in missing]


def main(log: StepLogger) -> None:
    con = connect()
    stats = read_mart(
        con,
        "transactions",
        "SELECT count(*) AS n, min(week_start) AS first_week, max(week_start) AS last_week FROM t",
    ).iloc[0]
    log.info(
        f"transactions rows={int(stats['n'])} first_week={stats['first_week']} "
        f"last_week={stats['last_week']}"
    )
    assert int(stats["n"]) > 0, "transactions mart is empty"

    weeks = read_mart(con, "transactions", "SELECT DISTINCT week_start FROM t")["week_start"]
    gaps = missing_weeks(weeks)
    assert not gaps, f"transactions has {len(gaps)} missing week(s): {', '.join(gaps)}"
    log.info(f"weekly coverage complete: {weeks.nunique()} weeks")


if __name__ == "__main__":
    run_step(STEP, main)
