"""Restore the healthy state: marts, results-api replicas and pipeline code.

python scripts/reset.py              # everything
python scripts/reset.py --only marts
python scripts/reset.py --yes-push   # github mode: allow pushing the revert commit
"""

from __future__ import annotations

import argparse
import subprocess

from _lib.catalog import RESULTS_API
from _lib.code_repo import PushNotConfirmed, repo_from_env
from _lib.envfile import load_env
from _lib.kube import scale
from _lib.marts import load_seed_params, seed_all, store_from_env
from _lib.paths import ROOT
from _lib.shell import bash_exe

PARTS = ("marts", "services", "code")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--only", choices=PARTS, action="append", help="restore only these parts")
    ap.add_argument("--local", metavar="DIR", help="mart directory instead of S3")
    ap.add_argument("--yes-push", action="store_true", help="allow pushing to GitHub")
    args = ap.parse_args(argv)
    parts = args.only or list(PARTS)
    env = load_env()

    if "marts" in parts:
        store = store_from_env(env, args.local)
        params, clients = load_seed_params(store)
        seed_all(store, params, clients)
        print(f"marts: re-seeded {clients} (as_of={params.as_of}, seed={params.seed})")

    if "services" in parts:
        scale(RESULTS_API["namespace"], RESULTS_API["deployment"], 1)
        print("services: results-api scaled to 1 and ready")

    if "code" in parts:
        repo = repo_from_env(env)
        try:
            sha = repo.restore_healthy(confirm_push=args.yes_push)
        except PushNotConfirmed as exc:
            print(f"ERROR: {exc}")
            return 2
        print(f"code: {'restored healthy tree in ' + sha[:10] if sha else 'already healthy'}")
        if not args.local:
            subprocess.run([bash_exe(), str(ROOT / "scripts" / "sync_code.sh")], check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
