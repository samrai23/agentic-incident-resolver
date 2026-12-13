"""Record real failure fixtures from the running kind cluster for the evidence tests.

For every scenario: reset -> inject -> run the pipeline -> save what the collector reads:

    tests/fixtures/argo/<scenario>/
      case.json                 namespace, workflow, client, pipeline, created_at
      workflow.json             the Argo API response (managedFields dropped)
      logs/<archive key>        every archived main.log of the run (S3 layout)
      logs/_index.json          key -> LastModified (attempt order after expiry)
      marts/<client>/<t>.parquet  the marts the failing step reads, as they were

Fixture folders are named after scenarios because tests are ground truth; nothing in them
is ever shown to the incident pipeline under that name.

    python scripts/capture_fixtures.py [scenario ...]
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys

import boto3
import httpx

from _lib.catalog import SCENARIOS, default_client_for
from _lib.envfile import load_env
from _lib.paths import ROOT
from _lib.shell import bash_exe

OUT = ROOT / "tests" / "fixtures" / "argo"
MAX_MART_BYTES = 2_000_000


def _run(*cmd: str) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=ROOT, check=False)
    if proc.returncode not in (0, 3):  # run_pipeline.sh exits 3 when the workflow fails
        raise SystemExit(f"{cmd} failed ({proc.returncode}):\n{proc.stdout}\n{proc.stderr}")
    return proc.stdout


def _workflow_of(stdout: str) -> tuple[str, str]:
    values = dict(
        line.split("=", 1) for line in stdout.splitlines() if re.match(r"^[A-Z_]+=", line)
    )
    return values["NAMESPACE"], values["WORKFLOW"]


def capture(scenario: str, env: dict[str, str], s3, argo: httpx.Client) -> None:
    sc = SCENARIOS[scenario]
    client = default_client_for(sc.pipeline).name
    print(f"== {scenario}: reset, inject, run {sc.pipeline} ({client})", flush=True)
    _run(sys.executable, "scripts/reset.py")
    _run(sys.executable, "scripts/inject_fault.py", scenario)
    ns, wf = _workflow_of(
        _run(bash_exe(), str(ROOT / "scripts" / "run_pipeline.sh"), sc.pipeline, "--wait")
    )
    workflow = argo.get(f"/api/v1/workflows/{ns}/{wf}").raise_for_status().json()
    workflow.get("metadata", {}).pop("managedFields", None)
    case_dir = OUT / scenario
    shutil.rmtree(case_dir, ignore_errors=True)
    (case_dir / "logs").mkdir(parents=True)
    (case_dir / "workflow.json").write_text(
        json.dumps(workflow, indent=1, sort_keys=True), "utf-8", newline="\n"
    )

    index: dict[str, str] = {}
    created = workflow["metadata"]["creationTimestamp"]
    y, m, d = created[:4], created[5:7], created[8:10]
    prefix = f"argo-wf-artifacts/{ns}/{y}/{m}/{d}/{wf}/"
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket="argo-artifacts", Prefix=prefix)
    for page in pages:
        for obj in page.get("Contents", []):
            target = case_dir / "logs" / obj["Key"]
            target.parent.mkdir(parents=True, exist_ok=True)
            body = s3.get_object(Bucket="argo-artifacts", Key=obj["Key"])["Body"].read()
            target.write_bytes(body)
            index[obj["Key"]] = obj["LastModified"].isoformat()
    (case_dir / "logs" / "_index.json").write_text(
        json.dumps(index, indent=1, sort_keys=True), "utf-8", newline="\n"
    )

    from pipeline.catalog import get_catalog  # the pipeline's own view of which marts a step reads

    for table in get_catalog().tables_read_by(sc.pipeline, sc.failing_step):
        key = f"{client}/{table}.parquet"
        size = s3.head_object(Bucket="marts", Key=key)["ContentLength"]
        if size > MAX_MART_BYTES:
            print(f"   skip mart {key}: {size} bytes")
            continue
        target = case_dir / "marts" / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(s3.get_object(Bucket="marts", Key=key)["Body"].read())

    (case_dir / "case.json").write_text(
        json.dumps(
            {
                "namespace": ns,
                "workflow": wf,
                "client": client,
                "pipeline": sc.pipeline,
                "created_at": created,
                "phase": workflow["status"].get("phase"),
            },
            indent=1,
        ),
        "utf-8",
        newline="\n",
    )
    print(f"   {wf}: {workflow['status'].get('phase')}, {len(index)} logs", flush=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("scenarios", nargs="*", help=f"default: all of {sorted(SCENARIOS)}")
    args = ap.parse_args(argv)
    env = load_env()
    s3 = boto3.client(
        "s3",
        endpoint_url=env["S3_ENDPOINT"],
        aws_access_key_id=env["S3_ACCESS_KEY"],
        aws_secret_access_key=env["S3_SECRET_KEY"],
        region_name="us-east-1",
    )
    argo = httpx.Client(base_url=env.get("ARGO_BASE_URL", "https://localhost:2746"), verify=False)
    try:
        for scenario in args.scenarios or list(SCENARIOS):
            capture(scenario, env, s3, argo)
    finally:
        _run(sys.executable, "scripts/reset.py")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
