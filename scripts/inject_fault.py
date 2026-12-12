"""Inject one real failure scenario (BUILD_SPEC section 5).

Failures are caused by changing data, infrastructure or code - never by a flag the
pipeline reads. Every injection starts from the healthy state of what it touches and is
recorded in data/runs/injected.jsonl (ground truth for evaluation only).

    python scripts/inject_fault.py --list
    python scripts/inject_fault.py missing_dates
    python scripts/inject_fault.py upstream_timeout --run --wait
    python scripts/inject_fault.py bad_deploy            # local code repo
    python scripts/inject_fault.py bad_deploy --yes-push # github mode: pushes a commit
"""

from __future__ import annotations

import argparse
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np

from _lib.catalog import CLIENTS, RESULTS_API, SCENARIOS, default_client_for
from _lib.code_repo import PushNotConfirmed, repo_from_env
from _lib.envfile import load_env
from _lib.faults import DATA_FAULTS
from _lib.kube import scale
from _lib.marts import MartStore, build_table, load_seed_params, store_from_env, write_table
from _lib.paths import INJECTED_LOG, ROOT
from _lib.shell import bash_exe


def inject_data_fault(
    store: MartStore, scenario: str, client: str, rng: np.random.Generator
) -> dict[str, Any]:
    table, mutate = DATA_FAULTS[scenario]
    params, _ = load_seed_params(store)
    healthy = build_table(params, client, table)
    broken, details = mutate(healthy, rng)
    write_table(store, client, table, broken)
    return details


def record(entry: dict[str, Any], path: Path = INJECTED_LOG) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, sort_keys=True) + "\n")


def sync_code() -> None:
    subprocess.run([bash_exe(), str(ROOT / "scripts" / "sync_code.sh")], check=True)


def run_pipeline(pipeline: str, client: str, wait: bool) -> str | None:
    cmd = [bash_exe(), str(ROOT / "scripts" / "run_pipeline.sh"), pipeline, client]
    if wait:
        cmd.append("--wait")
    proc = subprocess.run(cmd, check=False, capture_output=True, text=True)
    print(proc.stdout, end="")
    if proc.stderr:
        print(proc.stderr, end="")
    for line in proc.stdout.splitlines():
        if line.startswith("WORKFLOW="):
            return line.split("=", 1)[1].strip()
    return None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("scenario", nargs="?", choices=sorted(SCENARIOS))
    ap.add_argument("--list", action="store_true", help="list scenarios and exit")
    ap.add_argument("--client", choices=sorted(CLIENTS), help="default: the pipeline's client")
    ap.add_argument("--seed", type=int, default=None, help="RNG seed for the mutation")
    ap.add_argument("--local", metavar="DIR", help="mart directory instead of S3")
    ap.add_argument("--run", action="store_true", help="submit the pipeline after injecting")
    ap.add_argument("--wait", action="store_true", help="with --run: wait for completion")
    ap.add_argument("--yes-push", action="store_true", help="allow pushing to GitHub")
    args = ap.parse_args(argv)

    if args.list or not args.scenario:
        print(f"{'scenario':<18}{'pipeline':<16}{'failing step':<18}mechanism")
        for s in SCENARIOS.values():
            print(f"{s.key:<18}{s.pipeline:<16}{s.failing_step:<18}{s.mechanism}")
        return 0

    sc = SCENARIOS[args.scenario]
    client = CLIENTS[args.client] if args.client else default_client_for(sc.pipeline)
    env = load_env()
    rng = np.random.default_rng(args.seed)
    details: dict[str, Any]

    if sc.key in DATA_FAULTS:
        store = store_from_env(env, args.local)
        details = inject_data_fault(store, sc.key, client.name, rng)
    elif sc.key == "upstream_timeout":
        scale(RESULTS_API["namespace"], RESULTS_API["deployment"], 0)
        details = {
            "deployment": f"{RESULTS_API['namespace']}/{RESULTS_API['deployment']}",
            "replicas": 0,
        }
    elif sc.key == "bad_deploy":
        repo = repo_from_env(env)
        try:
            sha = repo.push_bad_deploy(confirm_push=args.yes_push)
        except PushNotConfirmed as exc:
            print(f"ERROR: {exc}")
            return 2
        details = {"commit": sha, "repo_mode": repo.mode}
        if not args.local:
            sync_code()
    else:  # pragma: no cover - catalogue and handlers are kept in sync by tests
        raise AssertionError(sc.key)

    entry: dict[str, Any] = {
        "scenario": sc.key,
        "client": client.name,
        "pipeline": sc.pipeline,
        "injected_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "details": details,
    }
    print(f"injected {sc.key} for {client.name}/{sc.pipeline}: {json.dumps(details)}")
    if args.run:
        entry["workflow"] = run_pipeline(sc.pipeline, client.name, args.wait)
    record(entry)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
