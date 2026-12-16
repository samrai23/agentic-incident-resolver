"""Phase 3 acceptance against the running kind cluster (RUN_CLUSTER_TESTS=1).

For every failure scenario, with no human involved:
  injected fault -> failed pipeline run -> issue + INC -> aiops-incident-pipeline
  -> parse-inc -> fetch-context -> workflow_failure.json in S3
and the evidence must name the right step, failure kind, attempt and data-quality finding,
with the INC from ServiceNow and no trace of the scenario. Then:
  * the same run's evidence rebuilt from the laptop after the workflow is deleted from
    Argo (the TTL path: S3 log archive + real Argo 404 + DuckDB over s3:// marts);
  * every MCP server answers through MCP Inspector's CLI inside the cluster.

PHASE3_SCENARIOS=missing_dates,oom limits the scenarios (default: all seven, ~20 min).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from typing import Any

import httpx
import pytest

from _lib.catalog import SCENARIOS
from _lib.paths import ROOT
from _lib.shell import bash_exe
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.settings import load_settings

sys.path.insert(0, str(ROOT / "tests" / "integration"))
from test_phase2_trigger import (
    KCTX,
    NR,
    PY,
    _run,
    issue_for,
    phase,
    s3_artifact,
    triage_runs,
    wait_for,
)

pytestmark = pytest.mark.cluster

# scenario -> (failed step, failure kind, attempts, failing DQ checks)
EXPECTED: dict[str, tuple[str, str, int, set[str]]] = {
    "missing_dates": ("input-sanity", "python_exception", 1, {"missing_periods"}),
    "schema_drift": ("feature-builder", "python_exception", 1, {"schema_diff"}),
    "oom": ("train-model", "oom_killed", 1, {"row_count"}),
    "null_keys": ("load-promos", "python_exception", 1, {"nulls"}),
    "zero_baseline": ("uplift-calc", "python_exception", 1, {"value_range"}),
    "upstream_timeout": ("publish-results", "timeout", 3, set()),
    "bad_deploy": ("feature-builder", "python_exception", 1, set()),
}
SELECTED = [
    s.strip()
    for s in os.environ.get("PHASE3_SCENARIOS", ",".join(EXPECTED)).split(",")
    if s.strip()
]
RESULTS: dict[str, dict[str, Any]] = {}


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
    yield
    _run(PY, "scripts/reset.py", "--yes-push")


def _no_leak(text: str) -> None:
    low = text.lower()
    for key in SCENARIOS:
        assert not re.search(rf"(?<![a-z0-9_]){key}(?![a-z0-9_])", low), f"leak: {key}"
    assert "injected" not in low


@pytest.mark.parametrize("scenario", SELECTED)
def test_failure_evidence_end_to_end(scenario, http, argo, itsm):
    step, kind, attempts, dq_failed = EXPECTED[scenario]
    sc = SCENARIOS[scenario]
    _run(PY, "scripts/reset.py", "--yes-push")
    _run(PY, "scripts/inject_fault.py", scenario, "--yes-push")
    out = _run(bash_exe(), "scripts/run_pipeline.sh", sc.pipeline, "--wait", check=False)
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
        420,
        every=5,
    )
    assert final == "Succeeded"

    ctx = s3_artifact(name, "workflow_failure.json")
    f = ctx["failure"]
    assert ctx["run_id"] == name
    assert f["source"] == "argo_api" and f["workflow_phase"] == "Failed"
    assert f["inc_context"]["workflow_run"] == workflow
    assert f["inc_context"]["inc_id"] == issue["inc_number"]  # resolved from ServiceNow
    assert itsm.get_incident(issue["inc_number"]).correlation_id == issue["issue_id"]
    assert f["failed_step"] == step and f["failure_kind"] == kind
    assert f["primary"]["attempt"] == attempts
    assert {d["check"] for d in f["data_quality"] if not d["passed"]} == dq_failed
    assert f["log_path"].startswith(
        f"s3://argo-artifacts/argo-wf-artifacts/{f['inc_context']['namespace']}/"
    )
    assert f["error_signature"] and f["traceback"].startswith("=== WORKFLOW FAILURE CONTEXT ===")
    _no_leak(json.dumps(ctx))
    rca = s3_artifact(name, "rca.json")
    assert rca["incident"]["inc_id"] == issue["inc_number"]
    RESULTS[scenario] = {"workflow": workflow, "namespace": f["inc_context"]["namespace"], "ctx": f}


def test_expired_workflow_is_rebuilt_from_the_archive(tmp_path):
    """Delete a failed run from Argo, then collect it from the laptop: S3 archive path."""
    scenario = next((s for s in ("oom", *SELECTED) if s in RESULTS), None) or pytest.skip(
        "needs a scenario from the end-to-end test"
    )
    r = RESULTS[scenario]
    # Data-quality results describe the marts when evidence is collected (fetch-context runs
    # seconds after the alert). Later scenarios reset the marts, so put this incident's data
    # back the way it was before rebuilding; the module teardown resets it again.
    _run(PY, "scripts/reset.py", "--yes-push")
    _run(PY, "scripts/inject_fault.py", scenario, "--yes-push")
    _run("kubectl", "--context", KCTX, "-n", r["namespace"], "delete", "workflow", r["workflow"])
    payload = {
        "issueId": f"00000000-0000-4000-8000-{int(time.time()):012d}",
        "title": f"{r['workflow']} in {r['namespace']} failed",
        "state": "ACTIVATED",
        "createdAt": int(time.time() * 1000),
    }
    out = tmp_path / "run"
    _run(
        PY,
        "-m",
        "pipeline.aiops_pipeline",
        "--payload",
        json.dumps(payload),
        "--until",
        "fetch-context",
        "--no-servicenow",
        "--out-dir",
        str(out),
    )
    f = json.loads((out / "workflow_failure.json").read_text(encoding="utf-8"))["failure"]
    live = r["ctx"]
    assert f["source"] == "s3_archive"
    for field in ("failed_step", "failure_kind", "error_signature", "stack_files", "log_path"):
        assert f[field] == live[field], field
    assert f["primary"]["attempt"] == live["primary"]["attempt"]
    # DuckDB over s3://marts from the laptop: the same findings as inside the cluster.
    assert [(d["check"], d["passed"]) for d in f["data_quality"]] == [
        (d["check"], d["passed"]) for d in live["data_quality"]
    ]


def _inspector(server: str, *args: str, expect_error: bool = False) -> dict[str, Any]:
    proc = subprocess.run(
        [
            "kubectl",
            "--context",
            KCTX,
            "-n",
            "aiops",
            "exec",
            "deploy/mcp-inspector",
            "--",
            "mcp-inspector",
            "--cli",
            "--config",
            "/etc/mcp-inspector/mcp.json",
            "--server",
            server,
            "--format",
            "json",
            *args,
        ],
        capture_output=True,
        text=True,
        cwd=ROOT,
        timeout=120,
        check=False,
    )
    # The Inspector CLI exits 5 when a tool returns isError; stdout still holds the result.
    ok = (5,) if expect_error else (0,)
    assert proc.returncode in ok, f"{server} {args}: {proc.stdout}\n{proc.stderr}"
    return json.loads(proc.stdout.splitlines()[0])["result"]


@pytest.mark.parametrize(
    ("server", "expected"),
    [
        (
            "argo-workflows",
            {"get_workflow_summary", "list_failed_nodes", "get_pod_log", "list_recent_runs"},
        ),
        ("archived-logs", {"find_workflow_logs", "read_log", "extract_errors"}),
        ("data-quality", {"list_tables", "missing_periods", "value_range", "schema_diff"}),
        ("kubernetes", {"pods_list", "pods_log", "events_list"}),
    ],
)
def test_mcp_servers_answer_through_the_inspector(server, expected):
    tools = {t["name"] for t in _inspector(server, "--method", "tools/list")["tools"]}
    assert expected <= tools, tools - expected
    if server == "kubernetes":  # read-only: nothing that writes is offered
        assert not tools & {"pods_delete", "resources_create_or_update", "pods_run", "pods_exec"}


def test_mcp_tools_return_live_evidence():
    r = next(iter(RESULTS.values()), None) or pytest.skip("needs the end-to-end test")
    ns = r["namespace"]
    runs = _inspector(
        "argo-workflows",
        "--method",
        "tools/call",
        "--tool-name",
        "list_recent_runs",
        "--tool-args-json",
        json.dumps({"namespace": ns, "limit": 5}),
    )
    assert runs["structuredContent"]["runs"], runs
    found = _inspector(
        "archived-logs",
        "--method",
        "tools/call",
        "--tool-name",
        "find_workflow_logs",
        "--tool-args-json",
        json.dumps({"namespace": ns, "workflow": r["workflow"]}),
    )
    keys = [lg["key"] for lg in found["structuredContent"]["logs"]]
    assert r["ctx"]["primary"]["log_key"] in keys
    tables = _inspector("data-quality", "--method", "tools/call", "--tool-name", "list_tables")
    assert "transactions" in tables["structuredContent"]["tables"]
    pods = _inspector(
        "kubernetes",
        "--method",
        "tools/call",
        "--tool-name",
        "pods_list_in_namespace",
        "--tool-args-json",
        json.dumps({"namespace": ns}),
    )
    assert not pods.get("isError"), pods
    secrets = _inspector(
        "kubernetes",
        "--method",
        "tools/call",
        "--tool-name",
        "resources_list",
        "--tool-args-json",
        json.dumps({"apiVersion": "v1", "kind": "Secret", "namespace": ns}),
        expect_error=True,
    )
    assert secrets.get("isError"), "Secrets must be denied"
    assert "resource not allowed" in secrets["content"][0]["text"]
