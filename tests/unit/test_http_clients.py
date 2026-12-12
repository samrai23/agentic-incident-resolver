"""ServiceNow, NerdGraph and Argo clients against recorded responses (respx, no network)."""

from __future__ import annotations

import httpx
import pytest
import respx

from incident_copilot.clients._http import RetryPolicy, UpstreamError
from incident_copilot.clients.argo import HttpArgoClient
from incident_copilot.clients.newrelic import NerdGraphClient, build_issues_query
from incident_copilot.clients.servicenow import FakeServiceNowClient, HttpServiceNowClient
from incident_copilot.models import SNIncidentCreate

FAST = RetryPolicy(attempts=3, base_delay_s=0, max_delay_s=0)
SN = "https://dev000.service-now.example"


def _inc(**kw) -> dict:
    return {"sys_id": "a" * 32, "number": "INC0010001", "state": "1"} | kw


@respx.mock
def test_servicenow_retries_5xx_then_succeeds() -> None:
    route = respx.get(f"{SN}/api/now/table/incident").mock(
        side_effect=[httpx.Response(503), httpx.Response(200, json={"result": [_inc()]})]
    )
    client = HttpServiceNowClient(SN, "u", "p", policy=FAST)
    assert client.get_incident("INC0010001").number == "INC0010001"
    assert route.call_count == 2
    sent = route.calls.last.request
    assert sent.url.params["sysparm_query"] == "number=INC0010001"
    assert sent.headers["Authorization"].startswith("Basic ")


@respx.mock
def test_servicenow_does_not_retry_4xx() -> None:
    route = respx.get(f"{SN}/api/now/table/incident").mock(return_value=httpx.Response(401))
    client = HttpServiceNowClient(SN, "u", "bad", policy=FAST)
    with pytest.raises(UpstreamError) as err:
        client.query("active=true")
    assert err.value.status == 401 and route.call_count == 1


@respx.mock
def test_servicenow_gives_up_after_attempts() -> None:
    route = respx.get(f"{SN}/api/now/table/incident").mock(side_effect=httpx.ConnectError("x"))
    with pytest.raises(UpstreamError, match="unreachable after 3"):
        HttpServiceNowClient(SN, "u", "p", policy=FAST).query("active=true")
    assert route.call_count == 3


@respx.mock
def test_ensure_incident_is_idempotent_by_correlation_id() -> None:
    lookup = respx.get(f"{SN}/api/now/table/incident").mock(
        side_effect=[
            httpx.Response(200, json={"result": []}),
            httpx.Response(200, json={"result": [_inc(correlation_id="issue-1")]}),
        ]
    )
    create = respx.post(f"{SN}/api/now/table/incident").mock(
        return_value=httpx.Response(201, json={"result": _inc(correlation_id="issue-1")})
    )
    client = HttpServiceNowClient(SN, "u", "p", policy=FAST)
    req = SNIncidentCreate(short_description="x", correlation_id="issue-1")
    first, created1 = client.ensure_incident(req)
    second, created2 = client.ensure_incident(req)
    assert (created1, created2) == (True, False) and first.number == second.number
    assert create.call_count == 1 and lookup.call_count == 2
    assert "correlation_id=issue-1" in lookup.calls[0].request.url.params["sysparm_query"]


def test_query_values_cannot_change_the_query() -> None:
    client = HttpServiceNowClient(SN, "u", "p", policy=FAST)
    with pytest.raises(ValueError):
        client.find_by_correlation_id("x^ORactive=true")
    with pytest.raises(ValueError):
        client.get_incident("INC1^ORnumber=INC2")


@respx.mock
def test_custom_fields_fall_back_to_work_notes_on_a_pdi() -> None:
    respx.get(f"{SN}/api/now/table/incident").mock(
        return_value=httpx.Response(200, json={"result": [_inc()]})
    )
    patch = respx.patch(f"{SN}/api/now/table/incident/{'a' * 32}").mock(
        return_value=httpx.Response(200, json={"result": _inc()})  # u_* silently dropped
    )
    HttpServiceNowClient(SN, "u", "p", policy=FAST).set_custom_fields(
        "INC0010001", {"u_ai_suggested_rca": "missing guard in uplift_pct"}
    )
    assert patch.call_count == 2
    assert b"u_ai_suggested_rca" in patch.calls[0].request.content
    assert b"work_notes" in patch.calls[1].request.content


def test_fake_servicenow_mirrors_pdi_fallback() -> None:
    fake = FakeServiceNowClient(custom_fields=False)
    inc, _ = fake.ensure_incident(SNIncidentCreate(short_description="x", correlation_id="c"))
    out = fake.set_custom_fields(inc.number, {"u_ai_suggested_rca": "rca"})
    assert out.u_ai_suggested_rca is None and "[u_ai_suggested_rca]" in out.work_notes


# --------------------------------------------------------------------------- NerdGraph
def test_issue_query_validates_inputs() -> None:
    q = build_issues_query(7, ids=["abc-1"], states=["ACTIVATED"], cursor="50")
    assert "account(id: 7)" in q and 'ids: ["abc-1"]' in q
    assert "states: [ACTIVATED]" in q and 'cursor: "50"' in q
    with pytest.raises(ValueError):
        build_issues_query(7, ids=['x"] } evil'])
    with pytest.raises(ValueError):
        build_issues_query(7, states=["OPEN"])


@respx.mock
def test_nerdgraph_errors_raise() -> None:
    respx.post("https://api.newrelic.com/graphql").mock(
        return_value=httpx.Response(200, json={"errors": [{"message": "Unauthorized"}]})
    )
    client = NerdGraphClient("https://api.newrelic.com/graphql", "k", 1, policy=FAST)
    with pytest.raises(UpstreamError, match="Unauthorized"):
        client.list_activated()


# --------------------------------------------------------------------------- Argo
ARGO = "https://localhost:2746"
WF = {"metadata": {"name": "triage-abc"}, "spec": {}}


@respx.mock
def test_argo_create_is_idempotent_on_409() -> None:
    route = respx.post(f"{ARGO}/api/v1/workflows/aiops").mock(
        side_effect=[
            httpx.Response(200, json={"metadata": {"name": "triage-abc"}}),
            httpx.Response(409, json={"code": 6, "message": "already exists"}),
        ]
    )
    client = HttpArgoClient(ARGO, verify_tls=False, token="t0k", policy=FAST)
    assert client.create_workflow("aiops", WF).created is True
    assert client.create_workflow("aiops", WF).created is False
    assert route.calls[0].request.headers["Authorization"] == "Bearer t0k"


@respx.mock
def test_argo_get_404_is_none_and_5xx_raises() -> None:
    respx.get(f"{ARGO}/api/v1/workflows/aiops/gone").mock(return_value=httpx.Response(404))
    respx.get(f"{ARGO}/api/v1/workflows/aiops/bad").mock(return_value=httpx.Response(500))
    client = HttpArgoClient(ARGO, policy=FAST)
    assert client.get_workflow("aiops", "gone") is None
    with pytest.raises(UpstreamError):
        client.get_workflow("aiops", "bad")
