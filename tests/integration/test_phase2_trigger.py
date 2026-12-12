"""Phase 2 acceptance against the running kind cluster (RUN_CLUSTER_TESTS=1).

A real broken pipeline must produce, with no human involved:
  pipeline exit handler -> ArgoWorkflowFailure event -> mock observability issue (ACTIVATED)
  -> ITSM incident (INC) -> webhook -> Argo Events Sensor
  -> exactly ONE aiops-incident-pipeline workflow
  (within 60 s of the issue), whose three stub steps succeed and pass artifacts along.
Then: duplicates and forged webhooks start nothing, and the poller covers a lost webhook.
Takes ~6-8 minutes.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from collections.abc import Callable
from typing import Any, TypeVar

import httpx
import pytest

from _lib.paths import ROOT
from _lib.shell import bash_exe
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.settings import load_settings

pytestmark = pytest.mark.cluster
PY = sys.executable
NR = "http://localhost:9000"
WEBHOOK = "http://localhost:12000/nr-alert"
KCTX = "kind-incident-copilot"
T = TypeVar("T")


def _run(*cmd: str, check: bool = True) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=ROOT, check=False)
    if check and proc.returncode != 0:
        raise AssertionError(f"{cmd} failed ({proc.returncode}):\n{proc.stdout}\n{proc.stderr}")
    return proc.stdout


def wait_for(what: str, fn: Callable[[], T | None], timeout: float, every: float = 2.0) -> T:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(every)
    raise AssertionError(f"timed out after {timeout:.0f}s waiting for {what}")


def run_failing_pipeline() -> str:
    """Inject a data fault into sales-forecast and run it; returns the workflow name."""
    _run(PY, "scripts/reset.py", "--only", "marts")
    _run(PY, "scripts/inject_fault.py", "missing_dates")
    out = _run(bash_exe(), "scripts/run_pipeline.sh", "sales-forecast", "--wait", check=False)
    info = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    assert info.get("PHASE") == "Failed", out
    return info["WORKFLOW"]


@pytest.fixture(scope="module")
def http() -> httpx.Client:
    with httpx.Client(timeout=30) as client:
        yield client


@pytest.fixture(scope="module")
def argo() -> httpx.Client:
    with httpx.Client(base_url="https://localhost:2746", verify=False, timeout=30) as client:
        yield client


@pytest.fixture(scope="module")
def itsm() -> HttpServiceNowClient:
    with HttpServiceNowClient.from_settings(load_settings()) as client:
        yield client


@pytest.fixture(scope="module", autouse=True)
def clean_state(http):
    http.post(f"{NR}/admin/webhook", json={"enabled": True}).raise_for_status()
    _run("kubectl", "--context", KCTX, "-n", "aiops", "scale", "deploy/poller", "--replicas=0")
    yield
    http.post(f"{NR}/admin/webhook", json={"enabled": True})
    _run("kubectl", "--context", KCTX, "-n", "aiops", "scale", "deploy/poller", "--replicas=0")
    _run(PY, "scripts/reset.py", "--only", "marts")


def issue_for(http: httpx.Client, workflow: str) -> dict[str, Any] | None:
    issues = http.get(f"{NR}/admin/issues").json()
    return next((i for i in issues if i["workflow"] == workflow), None)


def triage_runs(argo: httpx.Client, issue_id: str) -> list[dict[str, Any]]:
    r = argo.get(
        "/api/v1/workflows/aiops",
        params={"listOptions.labelSelector": f"incident-copilot/issue-id={issue_id.lower()}"},
    )
    r.raise_for_status()
    return r.json().get("items") or []


def phase(argo: httpx.Client, name: str) -> str | None:
    r = argo.get(f"/api/v1/workflows/aiops/{name}")
    return r.json().get("status", {}).get("phase") if r.status_code == 200 else None


def s3_artifact(workflow: str, suffix: str) -> dict[str, Any]:
    import boto3

    s = load_settings()
    s3 = boto3.client(
        "s3",
        endpoint_url=s.s3_endpoint,
        aws_access_key_id=s.s3_access_key,
        aws_secret_access_key=s.s3_secret_key.get_secret_value(),
        region_name="us-east-1",
    )
    keys = [
        o["Key"]
        for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket="argo-artifacts", Prefix="argo-wf-artifacts/aiops/"
        )
        for o in page.get("Contents", [])
        if f"/{workflow}/" in o["Key"] and o["Key"].endswith(suffix)
    ]
    assert keys, f"no {suffix} artifact for {workflow}"
    body = s3.get_object(Bucket="argo-artifacts", Key=keys[0])["Body"].read()
    return json.loads(body)


# --------------------------------------------------------------------------- tests
STATE: dict[str, Any] = {}


def test_failure_creates_issue_incident_and_exactly_one_triage(http, argo, itsm):
    workflow = run_failing_pipeline()
    issue = wait_for("observability issue", lambda: issue_for(http, workflow), 60)
    assert issue["state"] == "ACTIVATED"
    assert issue["title"] == f"{workflow} in pl-freshmart-ns failed for team : forecasting"
    assert "input-sanity" in issue["final_message"]
    opened = time.monotonic()

    issue = wait_for(
        "INC + webhook delivery",
        lambda: (
            (i := issue_for(http, workflow))
            and i["inc_status"] == "done"
            and i["webhook_status"] == "delivered"
            and i
        ),
        60,
    )
    inc = itsm.get_incident(issue["inc_number"])
    assert inc is not None and inc.correlation_id == issue["issue_id"]
    assert inc.short_description == issue["title"] and inc.state == "1"

    [run] = wait_for("triage workflow", lambda: triage_runs(argo, issue["issue_id"]), 60)
    assert time.monotonic() - opened < 60, "triage must start within 1 minute of the issue"
    name = run["metadata"]["name"]
    assert name == f"aiops-pipeline-{issue['issue_id'].lower()}"
    assert run["metadata"]["labels"]["incident-copilot/trigger"] == "sensor"

    final = wait_for(
        "triage to finish",
        lambda: (p := phase(argo, name)) in {"Succeeded", "Failed", "Error"} and p,
        300,
        every=5,
    )
    assert final == "Succeeded"
    actions = s3_artifact(name, "actions.json")
    assert actions["run_id"] == name and actions["incident"]["inc_id"] == inc.number
    incident = s3_artifact(name, "incident.json")
    assert incident["payload"]["issue_id"] == issue["issue_id"]  # artifacts use field names
    assert incident["incident"]["nr_issue_id"] == issue["issue_id"]
    STATE.update(issue=issue, triage=name)


def test_duplicate_and_forged_webhooks_start_nothing(http, argo):
    issue = STATE.get("issue") or pytest.skip("needs the first test")
    # 1) the same issue delivered again
    http.post(f"{NR}/admin/issues/{issue['issue_id']}/redeliver").raise_for_status()
    wait_for(
        "redelivery",
        lambda: issue_for(http, issue["workflow"])["webhook_status"] == "delivered",
        60,
    )
    # 2) a forged webhook without the shared secret, 3) a non-ACTIVATED state
    fake_id = "forged-0000-1111"
    body = {"issueId": fake_id, "title": "x", "state": "ACTIVATED", "createdAt": 1}
    assert http.post(WEBHOOK, json=body).status_code < 500
    secret = load_settings().webhook_shared_secret.get_secret_value()
    closed_id = "closed-0000-2222"
    http.post(
        WEBHOOK,
        json=body | {"issueId": closed_id, "state": "DEACTIVATED"},
        headers={"X-Webhook-Secret": secret},
    )
    time.sleep(15)  # give the Sensor every chance to (wrongly) act
    assert len(triage_runs(argo, issue["issue_id"])) == 1
    assert triage_runs(argo, fake_id) == []
    assert triage_runs(argo, closed_id) == []


def test_poller_covers_a_lost_webhook(http, argo):
    http.post(f"{NR}/admin/webhook", json={"enabled": False}).raise_for_status()
    workflow = run_failing_pipeline()
    issue = wait_for(
        "issue with undelivered webhook",
        lambda: (i := issue_for(http, workflow)) and i["webhook_status"] == "disabled" and i,
        90,
    )
    time.sleep(5)
    assert triage_runs(argo, issue["issue_id"]) == []  # nothing without a trigger

    _run("kubectl", "--context", KCTX, "-n", "aiops", "scale", "deploy/poller", "--replicas=1")
    [run] = wait_for("poller-submitted triage", lambda: triage_runs(argo, issue["issue_id"]), 120)
    assert run["metadata"]["labels"]["incident-copilot/trigger"] == "poller"
    payload = json.loads(run["spec"]["arguments"]["parameters"][0]["value"])
    assert payload["incidentId"] == issue["inc_number"]  # found via correlation id

    # the poller keeps polling; the earlier (sensor-triggered) issue must not be resubmitted
    time.sleep(20)
    assert len(triage_runs(argo, issue["issue_id"])) == 1
    if STATE.get("issue"):
        assert len(triage_runs(argo, STATE["issue"]["issue_id"])) == 1
