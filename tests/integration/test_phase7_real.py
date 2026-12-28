"""Phase 7 acceptance on the real services: the demo, end to end, for every failure.

Real New Relic and a ServiceNow developer instance (`NEW_RELIC_MODE=real`,
`SERVICENOW_MODE=pdi`), real Gemini, real GitHub. No mock and no admin endpoint: each
injected failure has to travel

    pipeline fails → exit-handler event → New Relic issue → ServiceNow INC
    → webhook (tunnel) or poller → triage workflow → work note + ticket (+ gated PR)

and the test only watches, through the same APIs a person would look at. It finds the
triage run by the failed workflow its incident names.

Category accuracy is not asserted (the evaluation measures it); the facts are: the right
failed step, a real INC with the copilot's marked note, a ticket, an archive, and a PR
only for a code defect.

    RUN_CLUSTER_TESTS=1 PHASE7_SCENARIOS=missing_dates,zero_baseline \
        pytest tests/integration/test_phase7_real.py -v -s
"""

from __future__ import annotations

import json
import os
import re
import sys
from datetime import datetime, timezone
from typing import Any

import httpx
import pytest
from test_phase2_trigger import PY, _run, phase, s3_artifact, wait_for
from test_phase5_investigation import _healthy_baseline, _reset

from _lib.catalog import SCENARIOS
from _lib.shell import bash_exe
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.knowledge.columns import AI_NOTE_MARKER
from pipeline.settings import load_settings

pytestmark = pytest.mark.cluster

SELECTED = [
    s
    for s in os.environ.get(
        "PHASE7_SCENARIOS",
        "missing_dates,null_keys,zero_baseline,upstream_timeout,schema_drift,oom,bad_deploy",
    ).split(",")
    if s
]
INC_RE = re.compile(r"^INC\d+$")
RESULTS: dict[str, dict[str, Any]] = {}


@pytest.fixture(scope="module")
def settings():
    if os.environ.get("RUN_CLUSTER_TESTS") != "1":
        pytest.skip("cluster tests need RUN_CLUSTER_TESTS=1")
    s = load_settings()
    if s.new_relic_mode != "real" or s.servicenow_mode != "pdi":
        pytest.skip("needs NEW_RELIC_MODE=real and SERVICENOW_MODE=pdi")
    return s


@pytest.fixture(scope="module")
def argo() -> httpx.Client:
    with httpx.Client(base_url="https://localhost:2746", verify=False, timeout=30) as client:
        yield client


@pytest.fixture(scope="module")
def itsm(settings) -> HttpServiceNowClient:
    with HttpServiceNowClient.from_settings(settings) as client:
        yield client


@pytest.fixture(scope="module", autouse=True)
def keep_awake():
    """A round takes about an hour; if Windows sleeps, the cluster pauses while the test's
    clock runs on (a 40-second pipeline run once took 2.5 hours). Ask Windows to stay
    awake for this process only; the request ends with the process."""
    if sys.platform != "win32":
        yield
        return
    import ctypes

    es_continuous, es_system_required = 0x80000000, 0x00000001
    ctypes.windll.kernel32.SetThreadExecutionState(es_continuous | es_system_required)
    try:
        yield
    finally:
        ctypes.windll.kernel32.SetThreadExecutionState(es_continuous)


@pytest.fixture(scope="module", autouse=True)
def clean_state(settings, keep_awake):
    # Real New Relic reaches the cluster through the tunnel or the poller; make sure the
    # poller runs (it is the documented fallback when no tunnel is up).
    _run(
        "kubectl",
        "--context",
        "kind-incident-copilot",
        "-n",
        "aiops",
        "scale",
        "deploy/poller",
        "--replicas=1",
    )
    _run(PY, "scripts/reset.py", "--yes-push")
    _healthy_baseline()
    yield
    _run(PY, "scripts/reset.py", "--yes-push")
    if RESULTS:
        print("\nphase 7 real-services results:")
        for name, r in RESULTS.items():
            print(f"  {name:<17} {json.dumps(r)}")


def _triage_for(argo: httpx.Client, workflow: str, since: datetime) -> str | None:
    """The triage run (aiops-pipeline-<issue>) whose incident names `workflow`."""
    r = argo.get("/api/v1/workflows/aiops")
    r.raise_for_status()
    for wf in r.json().get("items") or []:
        meta = wf["metadata"]
        if not meta["name"].startswith("aiops-pipeline-"):
            continue
        created = datetime.fromisoformat(meta["creationTimestamp"].replace("Z", "+00:00"))
        if created < since:
            continue
        try:
            inc = s3_artifact(meta["name"], "incident.json")["incident"]
        except AssertionError:  # parse-inc has not written its output yet
            continue
        if inc.get("workflow_run") == workflow:
            return meta["name"]
    return None


@pytest.mark.parametrize("scenario", SELECTED)
def test_real_services_end_to_end(scenario, settings, argo, itsm):
    sc = SCENARIOS[scenario]
    _reset()
    since = datetime.now(timezone.utc).replace(microsecond=0)
    _run(PY, "scripts/inject_fault.py", scenario, "--yes-push")
    out = _run(bash_exe(), "scripts/run_pipeline.sh", sc.pipeline, "--wait", check=False)
    info = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    assert info.get("PHASE") == "Failed", out
    workflow = info["WORKFLOW"]

    # New Relic opens the issue (~2 min), the poller picks it up within a minute.
    name = wait_for(
        "a triage run for " + workflow, lambda: _triage_for(argo, workflow, since), 600, every=15
    )
    final = wait_for(
        "the triage run to finish",
        lambda: (p := phase(argo, name)) in {"Succeeded", "Failed", "Error"} and p,
        900,
        every=10,
    )
    assert final == "Succeeded", name

    incident = s3_artifact(name, "incident.json")["incident"]
    rca = s3_artifact(name, "rca.json")["rca"]
    actions = s3_artifact(name, "actions.json")["actions"]
    RESULTS[scenario] = {
        "run": name,
        "inc": incident.get("inc_id"),
        "category": rca["category"],
        "confidence": rca["confidence"],
        "path": rca["source_path"],
        "tools": len(rca.get("tool_calls") or []),
        "ticket": actions.get("ticket_url"),
        "pr": actions.get("pr_url"),
        "skipped": actions.get("skipped"),
    }

    assert incident["source"] == "newrelic"  # the real integration, not the mock
    assert incident["inc_id"] and INC_RE.match(incident["inc_id"]), incident
    assert rca["failed_step"] == sc.failing_step
    assert not actions["errors"], actions["errors"]
    assert actions["archive_uri"] and actions["ticket_url"]
    if sc.category != "code_defect":
        assert not actions["pr_url"], "a draft PR for a failure that is not a code defect"

    # The real ServiceNow incident carries the copilot's marked note for this run.
    assert actions["servicenow_updated"], actions
    sn = itsm.get_incident(incident["inc_id"])
    assert sn is not None and sn.state not in {"6", "7"}, "the copilot must not resolve it"
    journal = itsm.get_journal(sn.sys_id) or []
    notes = [e.value for e in journal if e.element == "work_notes"]
    if notes:  # sys_journal_field readable: check the entry itself
        assert any(v.startswith(AI_NOTE_MARKER) and name in v for v in notes), notes
    else:  # an ACL filters the journal table: read the incident's rendered journal
        text = itsm.get_journal_text(sn.sys_id)
        assert AI_NOTE_MARKER in text and name in text, text[:500]
