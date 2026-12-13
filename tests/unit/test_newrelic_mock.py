"""Mock observability service: event ingest → issue → ITSM incident → webhook.

The ITSM side is the real mock ITSM app, reached through the real
`HttpServiceNowClient` (TestClient transport), so this is the phase 2 integration chain
minus the cluster.
"""

from __future__ import annotations

import json

import httpx
import pytest
from fastapi.testclient import TestClient

from mocks.newrelic_mock.app import create_app as create_nr
from mocks.newrelic_mock.outbox import MAX_ATTEMPTS
from mocks.servicenow_mock.app import create_app as create_sn
from pipeline.clients._http import RetryPolicy
from pipeline.clients.newrelic import NerdGraphClient
from pipeline.clients.servicenow import HttpServiceNowClient
from pipeline.models import IssueWebhookPayload
from tests.asgi_bridge import bridge_transport

LICENSE = "lic-123"
USER_KEY = "user-456"
SECRET = "s3cret"
EVENT = {
    "eventType": "ArgoWorkflowFailure",
    "workflowName": "sales-forecast-x7k2p",
    "namespace": "pl-freshmart-ns",
    "team": "forecasting",
    "client": "freshmart",
    "pipeline": "sales-forecast",
    "finalMessage": "input-sanity [input-sanity] Failed: Error (exit code 1)",
}


class Hooks:
    """Records webhook deliveries; can be told to fail."""

    def __init__(self) -> None:
        self.received: list[httpx.Request] = []
        self.status = 200

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.received.append(request)
        return httpx.Response(self.status, json={"ok": self.status < 300})


@pytest.fixture
def env(monkeypatch, tmp_path):
    monkeypatch.setenv("NEW_RELIC_LICENSE_KEY", LICENSE)
    monkeypatch.setenv("NEW_RELIC_USER_KEY", USER_KEY)
    monkeypatch.setenv("NEW_RELIC_ACCOUNT_ID", "0")
    monkeypatch.setenv("WEBHOOK_SHARED_SECRET", SECRET)
    monkeypatch.setenv("WEBHOOK_URL", "http://eventsource.test/nr-alert")
    sn_client = TestClient(create_sn(str(tmp_path / "sn.db"), user="svc", password="pw"))
    hooks = Hooks()

    def itsm() -> HttpServiceNowClient:
        return HttpServiceNowClient(
            "http://testserver",
            "svc",
            "pw",
            policy=RetryPolicy(attempts=1),
            transport=bridge_transport(sn_client),
        )

    nr_app = create_nr(
        str(tmp_path / "nr.db"),
        servicenow_factory=itsm,
        webhook_transport=httpx.MockTransport(hooks.handler),
        run_worker=False,
    )
    return TestClient(nr_app), sn_client, hooks, nr_app


def post_events(nr: TestClient, events, key: str = LICENSE) -> httpx.Response:
    return nr.post("/v1/accounts/0/events", json=events, headers={"Api-Key": key})


def test_ingest_rejects_bad_key_and_bad_body(env) -> None:
    nr, *_ = env
    assert post_events(nr, [EVENT], key="nope").status_code == 403
    assert post_events(nr, [{"no": "type"}]).status_code == 400
    r = nr.post("/v1/accounts/0/events", content=b"{not json", headers={"Api-Key": LICENSE})
    assert r.status_code == 400
    big = [EVENT | {"finalMessage": "x" * 4000} for _ in range(300)]
    assert post_events(nr, big).status_code == 413


def test_failure_event_opens_issue_creates_inc_and_delivers_webhook(env) -> None:
    nr, sn, hooks, app = env
    r = post_events(nr, [EVENT])
    assert r.status_code == 200 and r.json()["success"] is True
    [issue] = app.state.store.issues()
    assert issue["state"] == "ACTIVATED"
    assert issue["title"] == "sales-forecast-x7k2p in pl-freshmart-ns failed for team : forecasting"
    assert issue["inc_status"] == "pending" and issue["webhook_status"] == "pending"

    app.state.worker.process_once()
    issue = app.state.store.issue(issue["issue_id"])
    assert issue["inc_status"] == "done" and issue["inc_number"] == "INC0010001"
    assert issue["webhook_status"] == "delivered"

    [hook] = hooks.received
    assert hook.headers["X-Webhook-Secret"] == SECRET
    body = json.loads(hook.content)
    assert set(body) == {
        "issueId",
        "title",
        "description",
        "state",
        "createdAt",
        "incidentId",
        "conditionName",
        "alertPolicyId",
        "entityNames",
    }
    payload = IssueWebhookPayload.model_validate(body)
    assert payload.state == "ACTIVATED" and payload.incident_id == "INC0010001"
    assert payload.entity_names == ["sales-forecast-x7k2p"]

    inc = sn.get(
        "/api/now/table/incident",
        params={"sysparm_query": f"correlation_id={issue['issue_id']}"},
        auth=("svc", "pw"),
    ).json()["result"][0]
    assert inc["short_description"] == issue["title"]
    assert "finalMessage: input-sanity" in inc["description"]


def test_same_facet_while_open_aggregates_into_one_issue(env) -> None:
    nr, _, _, app = env
    post_events(nr, [EVENT])
    post_events(nr, [EVENT])
    post_events(nr, [EVENT | {"workflowName": "sales-forecast-abcde"}])
    issues = app.state.store.issues()
    assert len(issues) == 2
    counts = sorted(i["event_count"] for i in issues)
    assert counts == [1, 2]


def test_itsm_outage_is_retried_and_webhook_waits_for_it(env) -> None:
    nr, sn, hooks, app = env
    sn.post("/admin/faults", json={"fail_next": 2}, auth=("svc", "pw"))
    post_events(nr, [EVENT])
    store, worker = app.state.store, app.state.worker
    worker.process_once()  # ensure_incident: lookup fails (503)
    issue = store.issues()[0]
    assert issue["inc_status"] == "pending" and issue["inc_attempts"] == 1
    assert hooks.received == []  # webhook waits for the INC step
    for _ in range(3):
        store.update_issue(issue["issue_id"], inc_next_at=0)  # skip the backoff wait
        worker.process_once()
    issue = store.issue(issue["issue_id"])
    assert issue["inc_status"] == "done" and issue["webhook_status"] == "delivered"
    # exactly one incident despite the retries (idempotent by correlation_id)
    rows = sn.get("/api/now/table/incident", auth=("svc", "pw")).json()["result"]
    assert len(rows) == 1


def test_webhook_failures_retry_then_give_up(env) -> None:
    nr, _, hooks, app = env
    hooks.status = 500
    post_events(nr, [EVENT])
    store, worker = app.state.store, app.state.worker
    issue_id = store.issues()[0]["issue_id"]
    for _ in range(MAX_ATTEMPTS):
        store.update_issue(issue_id, webhook_next_at=0)
        worker.process_once()
    issue = store.issue(issue_id)
    assert issue["webhook_status"] == "failed" and issue["webhook_attempts"] == MAX_ATTEMPTS
    assert len(hooks.received) == MAX_ATTEMPTS
    hooks.status = 200
    assert nr.post(f"/admin/issues/{issue_id}/redeliver").json() == {"queued": True}
    worker.process_once()
    assert store.issue(issue_id)["webhook_status"] == "delivered"


def test_disabled_webhook_leaves_issue_for_the_poller(env) -> None:
    nr, _, hooks, app = env
    assert nr.post("/admin/webhook", json={"enabled": False}).json() == {"enabled": False}
    post_events(nr, [EVENT])
    app.state.worker.process_once()
    issue = app.state.store.issues()[0]
    assert issue["inc_status"] == "done" and issue["webhook_status"] == "disabled"
    assert hooks.received == []


def test_nerdgraph_through_the_real_client(env) -> None:
    nr, _, _, app = env
    post_events(nr, [EVENT])
    post_events(nr, [EVENT | {"workflowName": "promo-uplift-q2w3e"}])
    closed_id = app.state.store.issues()[0]["issue_id"]
    nr.post(f"/admin/issues/{closed_id}/close")

    client = NerdGraphClient(
        "http://testserver/graphql", USER_KEY, 0, transport=bridge_transport(nr)
    )
    activated = client.list_activated()
    assert len(activated) == 1 and activated[0].state == "ACTIVATED"
    assert activated[0].title.endswith("failed for team : forecasting")  # list → text
    one = client.get_issue(closed_id)
    assert one is not None and one.state == "CLOSED"
    assert client.get_issue("00000000-0000-0000-0000-000000000000") is None

    bad = NerdGraphClient("http://testserver/graphql", "wrong", 0, transport=bridge_transport(nr))
    with pytest.raises(Exception, match="401"):
        bad.list_activated()


def test_nerdgraph_pages_with_next_cursor(env, monkeypatch) -> None:
    nr, *_ = env
    import mocks.newrelic_mock.app as nr_app_module

    monkeypatch.setattr(nr_app_module, "PAGE_SIZE", 2)
    for i in range(5):
        post_events(nr, [EVENT | {"workflowName": f"sales-forecast-a{i}b2c"}])
    client = NerdGraphClient(
        "http://testserver/graphql", USER_KEY, 0, transport=bridge_transport(nr)
    )
    assert len(client.list_activated()) == 5


def test_dashboard_and_metrics(env) -> None:
    nr, _, _, app = env
    post_events(nr, [EVENT | {"finalMessage": "<b>boom</b>"}])
    app.state.worker.process_once()
    html = nr.get("/").text
    assert "sales-forecast-x7k2p" in html and "<b>boom</b>" not in html
    assert "INC0010001" in html
    metrics = nr.get("/metrics").text
    assert 'nr_events_received_total{event_type="ArgoWorkflowFailure"} 1.0' in metrics
    assert 'nr_webhook_deliveries_total{result="delivered"} 1.0' in metrics
    assert nr.get("/healthz").json()["issues_total"] == 1
