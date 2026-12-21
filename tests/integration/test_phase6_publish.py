"""Phase 6 acceptance against the running kind cluster (RUN_CLUSTER_TESTS=1, mock mode).

  * the writing servers exist and are fenced: servicenow-mcp answers the MCP Inspector, and
    a pod outside their NetworkPolicy can't connect to it or to the GitHub MCP writer;
  * for each scenario, the aiops pipeline ends with: the run archived in
    s3://investigations/<date>/<INC>/<run_id>/, a marked work note + suggested RCA on the
    (still open) INC, a console notification, and a GitHub issue labelled
    `incident-copilot` + `nr-<issueId>`;
  * a draft PR to the `pipelines` branch only for zero_baseline / bad_deploy (code
    defects, confident enough), none for missing_dates; bad_deploy's PR links the commit;
  * re-running the investigation reuses the ticket and the PR (idempotent);
  * the API: health, idempotent manual triage, archived run;
  * the feedback loop: resolving the INC in the ITSM, then `kb-refresh`, indexes it with
    the person's RCA and the archived evidence, never the AI suggestion.

Real GitHub writes: issues and draft PRs in GITHUB_OWNER/GITHUB_PIPELINE_REPO.
PHASE6_SCENARIOS=zero_baseline limits the scenarios. Costs ~4-12 LLM requests.
"""

from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import sys
from typing import Any

import httpx
import pytest

from _lib.catalog import SCENARIOS
from _lib.paths import ROOT
from _lib.shell import bash_exe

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
from test_phase3_context import EXPECTED, _inspector
from test_phase5_investigation import _healthy_baseline, _reset

from pipeline.clients.objectstore import S3ObjectStore
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.knowledge.columns import AI_NOTE_MARKER
from pipeline.knowledge.refresh import ENRICHED_PARQUET, from_parquet
from pipeline.models import EnrichedIncident
from pipeline.settings import load_settings

pytestmark = pytest.mark.cluster

SELECTED = [
    s.strip()
    for s in os.environ.get("PHASE6_SCENARIOS", "zero_baseline,bad_deploy,missing_dates").split(",")
    if s.strip()
]
PR_EXPECTED = {"zero_baseline", "bad_deploy"}
RUNS: dict[str, dict[str, Any]] = {}
GH = "https://api.github.com"


@pytest.fixture(scope="module")
def settings():
    s = load_settings()
    if s.servicenow_mode != "mock" or s.new_relic_mode != "mock":
        pytest.skip("phase 6 acceptance drives the mocks: NEW_RELIC_MODE=mock SERVICENOW_MODE=mock")
    if s.code_repo_mode != "github":
        pytest.skip("needs CODE_REPO_MODE=github (draft PRs and issues)")
    return s


@pytest.fixture(scope="module")
def http() -> httpx.Client:
    with httpx.Client(timeout=30) as client:
        yield client


@pytest.fixture(scope="module")
def argo() -> httpx.Client:
    with httpx.Client(base_url="https://localhost:2746", verify=False, timeout=30) as client:
        yield client


@pytest.fixture(scope="module")
def github(settings) -> httpx.Client:
    token = settings.github_personal_access_token.get_secret_value()
    repo = f"/repos/{settings.github_owner}/{settings.github_pipeline_repo}"
    with httpx.Client(
        base_url=GH + repo,
        headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
        timeout=30,
    ) as client:
        yield client


@pytest.fixture(scope="module")
def itsm(settings) -> HttpServiceNowClient:
    with HttpServiceNowClient.from_settings(settings) as client:
        yield client


@pytest.fixture(scope="module", autouse=True)
def clean_state(http, settings):
    http.post(f"{NR}/admin/webhook", json={"enabled": True}).raise_for_status()
    _run(PY, "scripts/reset.py", "--yes-push")
    _healthy_baseline()
    yield
    _run(PY, "scripts/reset.py", "--yes-push")
    if RUNS:
        print("\nphase 6 results:")
        for name, r in RUNS.items():
            print(f"  {name:<15} {json.dumps({k: v for k, v in r.items() if k != 'actions'})}")


def _kexec(deploy: str, code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["kubectl", "--context", KCTX, "-n", "aiops", "exec", f"deploy/{deploy}", "--",
         "python", "-c", code],
        capture_output=True, text=True, timeout=60, check=False,
    )  # fmt: skip


def _can_connect(from_deploy: str, host: str, port: int) -> bool:
    code = (
        "import socket,sys\n"
        f"s=socket.socket(); s.settimeout(4)\n"
        f"sys.exit(0 if s.connect_ex(('{host}', {port}))==0 else 3)"
    )
    return _kexec(from_deploy, code).returncode == 0


# --------------------------------------------------------------------------- servers
def test_servicenow_mcp_answers_the_inspector():
    tools = {t["name"]: t for t in _inspector("servicenow", "--method", "tools/list")["tools"]}
    assert set(tools) == {"get_incident", "add_work_note", "set_suggested_rca"}
    assert tools["get_incident"]["annotations"]["readOnlyHint"] is True
    assert tools["add_work_note"]["annotations"]["readOnlyHint"] is False


def test_writing_servers_are_unreachable_from_other_pods():
    # log-mcp is any ordinary pod in aiops; the API is allowed to reach servicenow-mcp
    assert not _can_connect("log-mcp", "servicenow-mcp", 8005)
    assert not _can_connect("log-mcp", "github-mcp-writer", 8083)
    assert _can_connect("log-mcp", "historical-inc-mcp", 8004)  # the check itself works
    assert _can_connect("copilot-api", "servicenow-mcp", 8005)


# --------------------------------------------------------------------------- scenarios
def _investigate(http, argo, scenario: str) -> dict[str, Any]:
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
    return {
        "workflow": workflow,
        "namespace": s3_artifact(name, "incident.json")["incident"]["namespace"],
        "issue": issue,
        "run": name,
        "injected": injected,
        "rca": s3_artifact(name, "rca.json")["rca"],
        "actions": s3_artifact(name, "actions.json"),
    }


@pytest.mark.parametrize("scenario", SELECTED)
def test_publish_end_to_end(scenario, http, argo, github, itsm, settings):
    r = _investigate(http, argo, scenario)
    out, rca, issue = r["actions"], r["rca"], r["issue"]
    a = out["actions"]
    assert out["run_id"] == r["run"] and not a["errors"], a

    # 1. archive: the four files, in the incident's folder
    store = S3ObjectStore.from_settings(settings, settings.archive_bucket)
    prefix = a["archive_uri"].removeprefix(f"s3://{settings.archive_bucket}/")
    assert re.fullmatch(rf"\d{{4}}/\d\d/\d\d/{issue['inc_number']}/{r['run']}/", prefix), prefix
    names = {k.rsplit("/", 1)[1] for k in store.list(prefix)}
    assert names == {"evidence.json", "diagnosis.json", "actions.json", "report.md"}
    evidence = json.loads(store.get(prefix + "evidence.json"))
    assert evidence["failed_step"] == EXPECTED[scenario][0]
    assert json.loads(store.get(f"runs/{r['run']}.json"))["prefix"] == prefix

    # 2. ServiceNow: a marked note and the suggestion; the incident stays open
    inc = itsm.get_incident(issue["inc_number"])
    assert a["servicenow_updated"] and inc.state not in {"6", "7"}
    assert AI_NOTE_MARKER in inc.work_notes and r["run"] in inc.work_notes
    assert inc.u_ai_suggested_rca and inc.u_ai_suggested_rca.startswith(rca["root_cause"][:40])

    # 3. notification (console) and ticket (GitHub issue, idempotency label)
    assert a["notification"] == "console"
    assert a["ticket_system"] == "github_issues" and "/issues/" in a["ticket_url"]
    number = int(a["ticket_url"].rsplit("/", 1)[1])
    gh_issue = github.get(f"/issues/{number}").json()
    labels = {lbl["name"] for lbl in gh_issue["labels"]}
    assert labels == {"incident-copilot", f"nr-{issue['issue_id'].lower()}"}
    assert issue["inc_number"] in gh_issue["title"] and r["run"] in gh_issue["body"]
    assert settings.servicenow_url not in gh_issue["body"]
    assert a["ticket_url"] in inc.work_notes  # the note links the ticket

    # 4. draft PR only behind the gate
    gate_ok = (
        rca["category"] == "code_defect"
        and rca["confidence"] >= settings.pr_confidence_threshold
        and rca["code_change"] is not None
    )
    if scenario in PR_EXPECTED:
        assert gate_ok, (rca["category"], rca["confidence"], a["skipped"])
        assert a["pr_url"], a["skipped"]
        pr = github.get(f"/pulls/{int(a['pr_url'].rsplit('/', 1)[1])}").json()
        assert pr["draft"] is True and pr["state"] == "open" and not pr["merged"]
        assert pr["base"]["ref"] == settings.github_pipeline_branch
        assert pr["head"]["ref"] == a["pr_branch"] and a["pr_branch"].startswith("copilot/INC")
        assert pr["title"].startswith("[copilot] ") and r["run"] in pr["body"]
        files = github.get(f"/pulls/{pr['number']}/files").json()
        assert [f["filename"] for f in files] == [rca["code_change"]["path"]]
        if scenario == "bad_deploy":
            line = next(x for x in r["injected"].splitlines() if x.startswith("injected "))
            sha = json.loads(line.split(": ", 1)[1])["commit"]
            assert f"/commit/{sha}" in pr["body"] or sha[:7] in pr["body"], pr["body"]
    else:
        assert a["pr_url"] is None and a["skipped"]["pull_request"].startswith("gate: ")
    RUNS[scenario] = {
        "run": r["run"],
        "inc": issue["inc_number"],
        "category": rca["category"],
        "confidence": rca["confidence"],
        "ticket": a["ticket_url"],
        "pr": a["pr_url"],
        "skipped": a["skipped"],
        "workflow": r["workflow"],
        "namespace": r["namespace"],
        "issue_id": issue["issue_id"],
        "actions": a,
    }


def test_rerun_reuses_ticket_and_pr(argo):
    first = RUNS.get("zero_baseline") or pytest.skip("needs the zero_baseline run")
    r = argo.put(f"/api/v1/workflows/aiops/{first['run']}/resubmit", json={"memoized": False})
    assert r.status_code == 200, r.text
    name = r.json()["metadata"]["name"]
    final = wait_for(
        "resubmitted run",
        lambda: (p := phase(argo, name)) in {"Succeeded", "Failed", "Error"} and p,
        900,
        every=5,
    )
    assert final == "Succeeded"
    a = s3_artifact(name, "actions.json")["actions"]
    assert a["ticket_url"] == first["ticket"]  # found by its nr-<issue> label
    if first["pr"]:
        assert a["pr_url"] == first["pr"]  # the open draft PR is reused


# --------------------------------------------------------------------------- API
@pytest.fixture(scope="module")
def api(settings):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = subprocess.Popen(
        ["kubectl", "--context", KCTX, "-n", "aiops", "port-forward", "--address", "127.0.0.1",
         "svc/copilot-api", f"{port}:8000"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )  # fmt: skip
    token = settings.api_token.get_secret_value()
    try:
        client = httpx.Client(
            base_url=f"http://127.0.0.1:{port}",
            headers={"Authorization": f"Bearer {token}"},
            timeout=30,
        )
        wait_for("API port-forward", lambda: _alive(client), 30, every=1)
        yield client
    finally:
        proc.terminate()


def _alive(client: httpx.Client) -> bool:
    try:
        return client.get("/livez").status_code == 200
    except httpx.HTTPError:
        return False


def test_api_health_triage_and_runs(api):
    health = api.get("/healthz")
    assert health.status_code == 200, health.text
    checks = health.json()["checks"]
    for name in ("argo", "s3", "kb_manifest", "llm_key", "mcp:incident_history", "mcp:servicenow"):
        assert checks[name] == "ok", checks
    assert api.post("/triage", json={}, headers={"Authorization": "Bearer x"}).status_code == 401

    done = next(iter(RUNS.values()), None) or pytest.skip("needs a scenario run")
    r = api.post("/triage", json={"namespace": done["namespace"], "workflow": done["workflow"]})
    assert r.status_code == 202, r.text
    body = r.json()
    assert body["created"] is False and body["run_id"] == done["run"]  # the same failure
    assert body["inc_id"] == done["inc"]
    got = api.get(f"/runs/{done['run']}").json()
    assert got["status"] == "archived" and got["evidence"]["failed_step"]
    assert got["actions"]["actions"]["ticket_url"] == done["ticket"]
    assert got["report_md"].startswith(f"# {done['inc']}: ")


# --------------------------------------------------------------------------- feedback loop
def test_resolving_the_inc_feeds_the_next_kb_refresh(http, settings, itsm):
    done = RUNS.get("missing_dates") or next(iter(RUNS.values()), None)
    if done is None:
        pytest.skip("needs a scenario run")
    human_rca = f"Confirmed by on-call: upstream load skipped weeks ({done['run'][-6:]})."
    user, password = settings.servicenow_login
    r = http.post(
        f"{settings.servicenow_url}/admin/resolve/{done['inc']}",  # the mock, from the laptop
        auth=(user, password),
        json={
            "close_notes": human_rca,
            "root_cause_category": "data_issue",
            "steps_to_resolve": "Backfilled the missing weeks and re-ran the pipeline.",
        },
    )
    assert r.status_code == 200, r.text
    assert itsm.get_incident(done["inc"]).resolved

    out = _run(PY, "scripts/kb_refresh.py")
    report = json.loads(out[out.index("{") :])
    assert report["new_incidents"] + report["updated_incidents"] >= 1, report
    kb = S3ObjectStore.from_settings(settings, settings.kb_bucket)
    rows = {
        i.inc_id: i
        for i in from_parquet(kb.get(settings.kb_prefix + ENRICHED_PARQUET), EnrichedIncident)
    }
    row = rows[done["inc"]]
    assert row.rca == human_rca  # the person's RCA, not the AI suggestion
    assert AI_NOTE_MARKER not in row.work_notes
    assert row.enrichment_source == "investigation_archive" and row.enrichment_status == "ok"
    assert report["index_rebuilt"] is True
