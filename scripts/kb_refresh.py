"""Run the weekly knowledge refresh now: `argo submit --from cronwf/kb-refresh`, over the API.

    python scripts/kb_refresh.py            # submit, wait, print the run report
    python scripts/kb_refresh.py --no-wait

The workflow is a normal run of the CronWorkflow (labelled as such), so it shows up in the
Argo UI under Cron Workflows -> kb-refresh, with one node per stage.
"""

from __future__ import annotations

import argparse
import json
import sys
import time

from pipeline.clients.argo import HttpArgoClient
from pipeline.clients.objectstore import S3ObjectStore
from pipeline.settings import MissingSettings, load_settings

NAMESPACE = "aiops"
CRON = "kb-refresh"
DONE = {"Succeeded", "Failed", "Error"}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--no-wait", action="store_true")
    ap.add_argument("--timeout", type=int, default=900, help="seconds to wait (default 900)")
    args = ap.parse_args(argv)

    s = load_settings()
    try:
        argo = HttpArgoClient.from_settings(s)
    except MissingSettings as exc:
        print(f"kb_refresh: {exc}")
        return 2
    run = argo.submit_from(NAMESPACE, "cronwf", CRON)
    url = f"{s.argo_base_url}/workflows/{NAMESPACE}/{run.name}"
    print(f"submitted {NAMESPACE}/{run.name}  ->  {url}")
    if args.no_wait:
        return 0

    deadline = time.monotonic() + args.timeout
    phase = ""
    while time.monotonic() < deadline:
        wf = argo.get_workflow(NAMESPACE, run.name) or {}
        status = wf.get("status", {})
        if status.get("phase") != phase:
            phase = status.get("phase", "")
            print(f"  phase: {phase}")
        if phase in DONE:
            break
        time.sleep(5)
    else:
        print(f"timed out after {args.timeout}s; the workflow keeps running")
        return 1
    if phase != "Succeeded":
        print(f"kb-refresh {phase}: {wf.get('status', {}).get('message', '')}")
        return 1

    report = S3ObjectStore.from_settings(s, s.kb_bucket).get(f"{s.kb_prefix}runs/{run.name}.json")
    if report:
        sys.stdout.write(json.dumps(json.loads(report), indent=1) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
