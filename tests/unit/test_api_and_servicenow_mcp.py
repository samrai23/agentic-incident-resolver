"""Phase 6: the copilot API and the ServiceNow MCP server."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import anyio
import pytest
from mcp.client.client import Client
from starlette.testclient import TestClient

from mcp_servers.servicenow_mcp.server import build_server
from pipeline.api.app import create_app
from pipeline.api.service import CopilotService, health_url, manual_issue_id
from pipeline.catalog import get_catalog
from pipeline.clients.argo import FakeArgoClient
from pipeline.clients.objectstore import LocalObjectStore
from pipeline.clients.servicenow import FakeServiceNowClient
from pipeline.knowledge.columns import AI_NOTE_MARKER
from pipeline.models import SNIncidentCreate
from pipeline.settings import load_settings
from pipeline.steps import step0_parse_inc
from pipeline.steps._io import read_model

TOKEN = "test-token"
NS, WF = "pl-urbancart-ns", "promo-uplift-q2w3e"
ISSUE = "6f0c6b9e-2d4b-4c47-9c1d-1b2a3c4d5e6f"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


def failed_workflow(phase: str = "Failed") -> dict[str, Any]:
    return {
        "metadata": {"name": WF, "namespace": NS},
        "status": {
            "phase": phase,
            "finishedAt": "2026-12-20T09:30:00Z",
            "message": "uplift-calc [uplift-calc] Failed: Error (exit code 1)",
        },
    }


@pytest.fixture
def api(tmp_path):
    argo = FakeArgoClient()
    argo.workflows[(NS, WF)] = failed_workflow()
    sn = FakeServiceNowClient()
    archive = LocalObjectStore(tmp_path / "archive", "investigations")
    checks = {"argo": lambda: "ok", "s3": lambda: "ok", "llm_key": lambda: "ok"}
    service = CopilotService(argo, archive, get_catalog(), sn, checks=checks)
    client = TestClient(create_app(service, token=TOKEN))
    return client, argo, sn, archive, service


def test_endpoints_need_the_token_except_health(api):
    client, *_ = api
    assert client.post("/triage", json={"namespace": NS, "workflow": WF}).status_code == 401
    bad = {"Authorization": "Bearer nope"}
    assert client.get("/runs/aiops-pipeline-x", headers=bad).status_code == 401
    assert client.get("/healthz").status_code == 200 and client.get("/livez").status_code == 200
    with pytest.raises(ValueError):
        create_app(api[4], token="")


def test_triage_reuses_the_incidents_issue_id_so_it_is_idempotent(api):
    client, argo, sn, *_ = api
    sn.ensure_incident(
        SNIncidentCreate(short_description=f"{WF} in {NS} failed", correlation_id=ISSUE)
    )
    r = client.post("/triage", json={"namespace": NS, "workflow": WF}, headers=AUTH)
    assert r.status_code == 202, r.text
    body = r.json()
    assert body["run_id"] == f"aiops-pipeline-{ISSUE}" and body["created"] is True
    assert body["inc_id"] == "INC0010001" and body["issue_id"] == ISSUE
    assert body["workflow_url"].endswith(f"/workflows/aiops/aiops-pipeline-{ISSUE}")
    wf = argo.workflows[("aiops", body["run_id"])]
    assert wf["metadata"]["labels"]["incident-copilot/trigger"] == "manual"
    payload = json.loads(wf["spec"]["arguments"]["parameters"][0]["value"])
    assert payload["title"] == f"{WF} in {NS} failed" and payload["incidentId"] == "INC0010001"
    assert payload["createdAt"] == int(
        datetime(2026, 12, 20, 9, 30, tzinfo=timezone.utc).timestamp() * 1000
    )
    again = client.post("/triage", json={"namespace": NS, "workflow": WF}, headers=AUTH)
    assert again.json()["created"] is False  # same failure, same run


def test_triage_without_an_incident_uses_a_manual_issue(api):
    client, argo, *_ = api
    body = client.post(
        "/triage", json={"namespace": NS, "workflow": WF, "team": "promo-analytics"}, headers=AUTH
    ).json()
    assert body["issue_id"] == f"manual-{WF}" and body["inc_id"] is None
    payload = json.loads(
        argo.workflows[("aiops", body["run_id"])]["spec"]["arguments"]["parameters"][0]["value"]
    )
    assert payload["title"].endswith("failed for team : promo-analytics")
    assert len(manual_issue_id("x" * 63)) <= 48


@pytest.mark.parametrize(
    ("body", "setup", "status", "detail"),
    [
        ({"namespace": NS, "workflow": "nightly-etl-ab12c"}, None, 422, "not a run of a known"),
        ({"namespace": NS, "workflow": "promo-uplift-zzzzz"}, None, 404, "give failed_at"),
        ({"namespace": NS, "workflow": WF}, "Succeeded", 409, "is Succeeded, not failed"),
        ({"namespace": "argo", "workflow": WF}, None, 422, None),
        ({"namespace": NS, "workflow": WF, "inc_id": "INC9999999"}, None, 404, "not found"),
    ],
)
def test_triage_refusals(api, body, setup, status, detail):
    client, argo, *_ = api
    if setup:
        argo.workflows[(NS, WF)] = failed_workflow(setup)
    r = client.post("/triage", json=body, headers=AUTH)
    assert r.status_code == status, r.text
    if detail:
        assert detail in r.json()["detail"]


def test_triage_of_an_expired_run_with_failed_at(api):
    client, _argo, *_ = api
    r = client.post(
        "/triage",
        json={
            "namespace": NS,
            "workflow": "promo-uplift-old11",
            "failed_at": "2026-12-01T08:00:00Z",
        },
        headers=AUTH,
    )
    assert r.status_code == 202 and r.json()["created"]


def test_runs_archived_running_and_unknown(api):
    from pipeline.publish.archive import pointer_key

    client, argo, _, archive, _ = api
    run = f"aiops-pipeline-{ISSUE}"
    assert client.get(f"/runs/{run}", headers=AUTH).status_code == 404
    argo.workflows[("aiops", run)] = {"status": {"phase": "Running"}}
    assert client.get(f"/runs/{run}", headers=AUTH).json()["status"] == "running"
    prefix = f"2026/12/20/INC0010001/{run}/"
    archive.put(
        pointer_key(run),
        json.dumps(
            {"run_id": run, "prefix": prefix, "inc_id": "INC0010001", "nr_issue_id": ISSUE}
        ).encode(),
    )
    archive.put(prefix + "actions.json", b'{"actions": {"pr_url": null}}')
    got = client.get(f"/runs/{run}", headers=AUTH).json()
    assert got["status"] == "archived" and got["actions"] == {"actions": {"pr_url": None}}
    assert got["evidence"] is None
    assert client.get("/runs/..%2Fsecrets", headers=AUTH).status_code in (404, 422)


def test_health_is_503_when_argo_or_s3_fails_and_names_the_check(api):
    client, *_, service = api

    def down() -> str:
        raise ConnectionError("refused")

    service.checks["mcp:servicenow"] = down  # not critical
    r = client.get("/healthz")
    assert r.status_code == 200 and r.json()["checks"]["mcp:servicenow"].startswith("error")
    service.checks["argo"] = down
    r = client.get("/healthz")
    assert r.status_code == 503 and r.json()["status"] == "degraded"
    assert "ConnectionError" in r.json()["checks"]["argo"]
    assert health_url("http://log-mcp:8002/mcp") == "http://log-mcp:8002/healthz"
    assert health_url("http://github-mcp:8082/") == "http://github-mcp:8082/"


def test_manual_issue_is_reported_as_a_manual_source(tmp_path):
    payload = {
        "issueId": f"manual-{WF}", "title": f"{WF} in {NS} failed", "state": "ACTIVATED",
        "createdAt": 1765400000000,
    }  # fmt: skip
    out = tmp_path / "i.json"
    args = [
        "--run-id",
        "r1",
        "--payload",
        json.dumps(payload),
        "--out",
        str(out),
        "--no-servicenow",
    ]
    assert step0_parse_inc.main(args) == 0
    from pipeline.models import ParseIncOutput

    assert read_model(out, ParseIncOutput).incident.source == "manual"


# --------------------------------------------------------------------------- servicenow MCP
def _sn() -> tuple[FakeServiceNowClient, str]:
    sn = FakeServiceNowClient()
    inc, _ = sn.ensure_incident(SNIncidentCreate(short_description="x", correlation_id=ISSUE))
    return sn, inc.number


def _call(server, tool: str, args: dict[str, Any] | None = None):
    async def go():
        async with Client(server) as c:
            return await c.call_tool(tool, args or {})

    return anyio.run(go)


def test_servicenow_mcp_tools_and_annotations():
    sn, _ = _sn()

    async def go():
        async with Client(build_server(sn)) as c:
            return (await c.list_tools()).tools

    tools = {t.name: t.annotations for t in anyio.run(go)}
    assert set(tools) == {"get_incident", "add_work_note", "set_suggested_rca"}
    assert tools["get_incident"].read_only_hint is True
    assert tools["add_work_note"].read_only_hint is False
    assert tools["add_work_note"].destructive_hint is False


def test_servicenow_mcp_notes_are_marked_and_never_touch_state():
    sn, number = _sn()
    server = build_server(sn)
    r = _call(server, "add_work_note", {"number": number, "text": "look at uplift_calc"})
    assert not r.is_error
    inc = sn.get_incident(number)
    assert inc.work_notes == f"{AI_NOTE_MARKER} look at uplift_calc" and inc.state == "1"
    r = _call(server, "set_suggested_rca", {"number": number, "text": "zero baseline"})
    assert r.structured_content == {"number": number, "field_set": True, "as_work_note": False}
    got = _call(server, "get_incident", {"number": number}).structured_content
    assert got["u_ai_suggested_rca"] == "zero baseline" and got["resolved"] is False


def test_servicenow_mcp_refuses_bad_input_and_resolved_incidents():
    sn, number = _sn()
    server = build_server(sn)
    assert (
        "not an incident number"
        in _call(server, "get_incident", {"number": "1 OR 1=1"}).content[0].text
    )
    assert _call(server, "add_work_note", {"number": number, "text": " "}).is_error
    assert _call(server, "add_work_note", {"number": number, "text": "x" * 4001}).is_error
    inc = sn.get_incident(number)
    sn.rows[inc.sys_id] = inc.model_copy(update={"state": "6"})
    r = _call(server, "set_suggested_rca", {"number": number, "text": "late"})
    assert r.is_error and "resolved" in r.content[0].text
    assert sn.get_incident(number).u_ai_suggested_rca is None


def test_without_custom_fields_the_suggestion_becomes_a_marked_note():
    sn = FakeServiceNowClient(custom_fields=False)
    inc, _ = sn.ensure_incident(SNIncidentCreate(short_description="x", correlation_id=ISSUE))
    r = _call(build_server(sn), "set_suggested_rca", {"number": inc.number, "text": "zero"})
    assert r.structured_content["as_work_note"] is True
    assert sn.get_incident(inc.number).work_notes.startswith("[u_ai_suggested_rca]")


def test_the_agents_never_get_the_writing_servers():
    s = load_settings(env={})
    assert "servicenow" not in s.mcp_servers
    assert s.mcp_servicenow_url not in s.mcp_servers.values()
    assert s.github_mcp_write_url != s.github_mcp_url
