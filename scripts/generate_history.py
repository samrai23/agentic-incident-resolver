"""Generate a synthetic two-year incident history.

    python scripts/generate_history.py --n 120 --seed 42 [--now YYYY-MM-DD]
                                       [--log-retention-days 240]

Writes to data/generated/ (or --out):
  servicenow_export.csv   exactly the ServiceNow export columns (BUILD_SPEC section 8)
  ground_truth.csv        evaluation only - never fed to the copilot
  history_logs/           archived step logs at the live S3 key layout

Deterministic for the same --seed and --now.
"""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

from _lib.history import HistoryGenerator, write_outputs
from _lib.paths import GENERATED


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--n", type=int, default=120, help="number of incidents (default 120)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--now", default=date.today().isoformat(), help="ISO date (default today)")
    ap.add_argument("--log-retention-days", type=int, default=240)
    ap.add_argument("--out", type=Path, default=GENERATED)
    args = ap.parse_args(argv)
    if args.n < 1:
        ap.error("--n must be >= 1")

    gen = HistoryGenerator(args.seed, date.fromisoformat(args.now), args.log_retention_days)
    incidents = gen.generate(args.n)
    stats = write_outputs(incidents, args.out, args.seed)
    junk = sum(i.junk for i in incidents)
    with_logs = sum(bool(i.log_files()) for i in incidents)
    print(
        f"generated {stats['incidents']} incidents ({junk} junk close codes, "
        f"{with_logs} with logs, "
        f"{stats['log_files']} log files) in {args.out}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
