"""Seed deterministic, healthy client marts into s3://marts/ (or a local directory).

python scripts/seed_marts.py                      # S3 at S3_ENDPOINT, as-of today
python scripts/seed_marts.py --as-of 2026-11-16   # reproducible
python scripts/seed_marts.py --local data/marts   # no cluster needed
"""

from __future__ import annotations

import argparse
from datetime import date

from _lib.catalog import CLIENTS
from _lib.envfile import load_env
from _lib.marts import SeedParams, seed_all, store_from_env


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--as-of", default=date.today().isoformat(), help="ISO date (default today)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--clients", nargs="*", default=sorted(CLIENTS), choices=sorted(CLIENTS))
    ap.add_argument("--local", metavar="DIR", help="write to a local directory instead of S3")
    args = ap.parse_args(argv)

    store = store_from_env(load_env(), args.local)
    params = SeedParams(as_of=args.as_of, seed=args.seed)
    counts = seed_all(store, params, args.clients)
    print(
        f"seeded healthy marts into {store.describe()} (as_of={params.as_of}, seed={params.seed})"
    )
    for key, n in counts.items():
        print(f"  {key:<28} {n:>6} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
