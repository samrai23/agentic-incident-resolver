"""Phase 1 acceptance against a running kind cluster (RUN_CLUSTER_TESTS=1).

For every scenario: reset -> inject -> run the pipeline -> the workflow fails at the
expected step and that step's main.log is archived in S3. Finally reset and check both
pipelines succeed again. Takes ~15-25 minutes (the timeout scenario alone is ~2 min).
"""

from __future__ import annotations

import re
import subprocess
import sys

import pytest

from _lib.catalog import SCENARIOS
from _lib.envfile import load_env
from _lib.paths import ROOT
from _lib.shell import bash_exe

pytestmark = pytest.mark.cluster
PY = sys.executable


def _run(*cmd: str, check: bool = True) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=ROOT, check=False)
    if check and proc.returncode != 0:
        raise AssertionError(f"{cmd} failed ({proc.returncode}):\n{proc.stdout}\n{proc.stderr}")
    return proc.stdout


def _pipeline(pipeline: str) -> dict[str, str]:
    out = _run(
        bash_exe(), str(ROOT / "scripts" / "run_pipeline.sh"), pipeline, "--wait", check=False
    )
    info: dict[str, str] = {"failed_steps": ""}
    for line in out.splitlines():
        key, _, value = line.partition("=")
        if key == "FAILED_STEP":
            info["failed_steps"] += value.split()[0] + ","
            info.setdefault("failed_pod", re.search(r"pod=(\S+)", value).group(1))
        elif key in ("WORKFLOW", "NAMESPACE", "PHASE", "FINAL_MESSAGE"):
            info[key.lower()] = value
    return info


def _archived_logs(namespace: str, workflow: str) -> list[str]:
    import boto3

    env = load_env()
    s3 = boto3.client(
        "s3",
        endpoint_url=env["S3_ENDPOINT"],
        aws_access_key_id=env["S3_ACCESS_KEY"],
        aws_secret_access_key=env["S3_SECRET_KEY"],
        region_name="us-east-1",
    )
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(
        Bucket="argo-artifacts", Prefix=f"argo-wf-artifacts/{namespace}/"
    ):
        keys += [o["Key"] for o in page.get("Contents", []) if f"/{workflow}/" in o["Key"]]
    return keys


@pytest.fixture(scope="module", autouse=True)
def healthy_start():
    _run(PY, "scripts/reset.py", "--yes-push")
    yield
    _run(PY, "scripts/reset.py", "--yes-push")


@pytest.mark.parametrize("scenario", list(SCENARIOS))
def test_scenario_fails_at_expected_step(scenario):
    sc = SCENARIOS[scenario]
    _run(PY, "scripts/reset.py", "--yes-push")
    _run(PY, "scripts/inject_fault.py", scenario, "--yes-push")
    info = _pipeline(sc.pipeline)
    assert info.get("phase") in ("Failed", "Error"), info
    assert info["failed_steps"].split(",")[0] == sc.failing_step, info
    keys = _archived_logs(info["namespace"], info["workflow"])
    assert any(f"/{info['failed_pod']}/main.log" in k for k in keys), (info, keys)
    assert info.get("final_message"), "exit handler must set FINAL_MESSAGE"
    assert sc.failing_step in info["final_message"]
    if scenario == "oom":
        assert "OOMKilled" in info["final_message"]
    if scenario == "upstream_timeout":
        assert info["failed_steps"].count("publish-results") == 3, info


def test_reset_makes_all_pipelines_succeed():
    _run(PY, "scripts/reset.py", "--yes-push")
    for pipeline in ("sales-forecast", "promo-uplift"):
        info = _pipeline(pipeline)
        assert info.get("phase") == "Succeeded", info
