"""Phase 5 acceptance against the running kind cluster (RUN_CLUSTER_TESTS=1).

For every failure scenario, with no human involved and a real LLM (Gemini via LiteLLM):
  injected fault -> failed run -> issue + INC -> aiops-incident-pipeline
  -> parse-inc -> fetch-context -> rag-retrieve -> score-route -> gemini-rca | holmes-rca
  -> merge-fanout
and:
  * exactly one investigation branch ran, and it is the one score-route chose (Argo `when`);
  * rca.json is a real diagnosis (source_path != none) naming the failed step from the
    evidence, citing only evidence ids that were shown, with the LLM calls counted;
  * the one-shot path read the failing source lines (code from the `pipelines` branch);
  * bad_deploy: fetch-context correlates the injected commit and the router sends it to
    the novel path even though the knowledge base knows the error.

PHASE5_SCENARIOS=missing_dates,bad_deploy limits the scenarios (default: all seven).
The LLM free tier is shared by every run: seven scenarios cost roughly 7-40 requests.
"""

from __future__ import annotations

import json
import os
import re
import sys
from typing import Any

import httpx
import pytest
import yaml

from _lib.catalog import SCENARIOS
from _lib.paths import ROOT
from _lib.shell import bash_exe

sys.path.insert(0, str(ROOT / "tests" / "integration"))
from test_phase2_trigger import NR, PY, _run, issue_for, phase, s3_artifact, triage_runs, wait_for
from test_phase3_context import EXPECTED

from pipeline.settings import load_settings

pytestmark = pytest.mark.cluster

SELECTED = [
    s.strip()
    for s in os.environ.get("PHASE5_SCENARIOS", ",".join(EXPECTED)).split(",")
    if s.strip()
]
BRANCH = {"one_shot": "gemini-rca", "novel": "holmes-rca"}
REF = re.compile(r"^(alert|log|dq:[\w.]+|deploy:[0-9a-f]{7}|inc:INC\d+|code:[\w/.\-]+#L\d+-L\d+)$")
RESULTS: dict[str, dict[str, Any]] = {}
PIPELINES = sorted({sc.pipeline for sc in SCENARIOS.values()})


def _healthy_baseline() -> None:
    """A successful run of every pipeline after the last code change.

    Deploy correlation looks at commits since a pipeline's last successful run, exactly as
    on call: a code change with no successful run since is a suspect. A test that changes
    code (bootstrap, or the revert after a bad deploy) must therefore prove the new code
    healthy, as a real deploy would, before the next incident.
    """
    for pipeline in PIPELINES:
        out = _run(bash_exe(), "scripts/run_pipeline.sh", pipeline, "--wait", check=False)
        assert "PHASE=Succeeded" in out, out


def _reset() -> None:
    out = _run(PY, "scripts/reset.py", "--yes-push")
    if "code: restored" in out:
        _healthy_baseline()


@pytest.fixture(scope="module")
def http() -> httpx.Client:
    with httpx.Client(timeout=30) as client:
        yield client


@pytest.fixture(scope="module")
def argo() -> httpx.Client:
    with httpx.Client(base_url="https://localhost:2746", verify=False, timeout=30) as client:
        yield client


@pytest.fixture(scope="module", autouse=True)
def clean_state(http):
    http.post(f"{NR}/admin/webhook", json={"enabled": True}).raise_for_status()
    _run(PY, "scripts/reset.py", "--yes-push")
    _healthy_baseline()
    yield
    _run(PY, "scripts/reset.py", "--yes-push")
    if RESULTS:
        print("\nphase 5 results:")
        for name, r in RESULTS.items():
            print(f"  {name:<17} {json.dumps(r)}")


def _branches(argo: httpx.Client, name: str) -> dict[str, str]:
    wf = argo.get(f"/api/v1/workflows/aiops/{name}").json()
    nodes = wf["status"]["nodes"].values()
    return {
        n["templateName"]: n["phase"]
        for n in nodes
        if n.get("templateName") in BRANCH.values() and n["type"] in {"Pod", "Retry", "Skipped"}
    }


@pytest.mark.parametrize(
    "path", ["argo/workflow-template.yaml", "argo/kb-refresh.yaml"], ids=lambda p: p.split("/")[-1]
)
def test_templates_pass_argo_lint(path, argo):
    """kubectl apply does not run Argo's own validation; the server's lint does."""
    doc = yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))
    kind = "cron-workflows" if doc["kind"] == "CronWorkflow" else "workflow-templates"
    key = "cronWorkflow" if kind == "cron-workflows" else "template"
    r = argo.post(f"/api/v1/{kind}/{doc['metadata']['namespace']}/lint", json={key: doc})
    assert r.status_code == 200, r.text


@pytest.mark.parametrize("scenario", SELECTED)
def test_investigation_end_to_end(scenario, http, argo):
    step = EXPECTED[scenario][0]
    _reset()
    injected = _run(PY, "scripts/inject_fault.py", scenario, "--yes-push")
    out = _run(
        bash_exe(), "scripts/run_pipeline.sh", SCENARIOS[scenario].pipeline, "--wait", check=False
    )
    info = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
    assert info.get("PHASE") == "Failed", out
    workflow = info["WORKFLOW"]

    issue = wait_for(
        "issue + INC + webhook",
        lambda: (
            (i := issue_for(http, workflow))
            and i["inc_status"] == "done"
            and i["webhook_status"] == "delivered"
            and i
        ),
        120,
    )
    [run] = wait_for("aiops pipeline run", lambda: triage_runs(argo, issue["issue_id"]), 90)
    name = run["metadata"]["name"]
    final = wait_for(
        "aiops pipeline to finish",
        lambda: (p := phase(argo, name)) in {"Succeeded", "Failed", "Error"} and p,
        900,
        every=5,
    )
    assert final == "Succeeded"

    ctx = s3_artifact(name, "workflow_failure.json")["failure"]
    routed = s3_artifact(name, "route.json")
    route = routed["route"]
    out_rca = s3_artifact(name, "rca.json")
    rca = out_rca["rca"]

    # the branch Argo took is the one score-route chose; the other one is skipped
    branches = _branches(argo, name)
    chosen = BRANCH[route["path"]]
    other = next(b for b in BRANCH.values() if b != chosen)
    assert branches.get(chosen) == "Succeeded", branches
    assert branches.get(other) in {None, "Skipped", "Omitted"}, branches
    assert out_rca["route"] == route

    # a real diagnosis, grounded in the evidence it was given
    assert rca is not None, out_rca["notes"]
    assert rca["source_path"] != "none", (rca["root_cause"], out_rca["notes"])
    assert rca["failed_step"] == step == ctx["failed_step"]
    assert rca["inc_id"] == issue["inc_number"]
    assert rca["root_cause"] and rca["fix_steps"] and rca["llm_calls"] >= 1
    assert all(REF.match(r) for r in rca["evidence_refs"]), rca["evidence_refs"]
    assert 0 <= rca["confidence"] <= 1
    if route["path"] == "one_shot":
        assert rca["source_path"] == "gemini_high_conf"
        # one call, plus at most one repair; every provider retry (503, 429) also counts
        assert rca["llm_calls"] <= 2 * (1 + load_settings().llm_max_retries)
        assert rca["code_read"], "the one-shot prompt shows the failing source lines"
    else:
        assert rca["source_path"] in {"holmesgpt_low_conf", "react_low_conf"}
        assert rca["tool_calls"], "the novel path investigates with tools"
    if not rca["code_read"]:
        assert rca["confidence"] <= 0.5

    if scenario == "bad_deploy":
        line = next(x for x in injected.splitlines() if x.startswith("injected "))
        sha = json.loads(line.split(": ", 1)[1])["commit"]
        deploys = ctx["recent_deploys"]
        assert any(sha.startswith(d["sha"][:7]) for d in deploys), deploys
        assert route["path"] == "novel" and route["override"], route

    RESULTS[scenario] = {
        "path": route["path"],
        "override": route.get("override"),
        "similarity": round(route["similarity"], 3),
        "source": rca["source_path"],
        "category": rca["category"],
        "confidence": rca["confidence"],
        "llm_calls": rca["llm_calls"],
        "tools": rca["tool_calls"],
        "fallback": (rca.get("fallback_reason") or "")[:80],
    }
