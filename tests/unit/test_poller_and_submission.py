"""Poller fallback + the shared triage naming that makes both triggers exactly-once."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from pipeline.clients.argo import FakeArgoClient
from pipeline.clients.newrelic import FakeNewRelicClient
from pipeline.clients.servicenow import FakeServiceNowClient
from pipeline.models import IssueWebhookPayload, NewRelicIssue, SNIncidentCreate
from pipeline.monitoring.poller import Ledger, Poller
from pipeline.triage_submission import (
    ISSUE_ID_PATTERN,
    PAYLOAD_PARAM,
    SENSOR_NAME_TEMPLATE,
    build_triage_workflow,
    triage_workflow_name,
)

ROOT = Path(__file__).resolve().parents[2]
UUID = "6F0C6B9E-2D4B-4C47-9C1D-1B2A3C4D5E6F"


def issue(issue_id: str, state: str = "ACTIVATED", created: int = 1765400000000) -> NewRelicIssue:
    return NewRelicIssue.model_validate(
        {
            "issueId": issue_id,
            "title": ["sales-forecast-x7k2p in pl-freshmart-ns failed for team : forecasting"],
            "description": ["finalMessage: boom"],
            "state": state,
            "createdAt": created,
            "entityNames": ["sales-forecast-x7k2p"],
        }
    )


def test_workflow_name_is_deterministic_and_valid() -> None:
    assert triage_workflow_name(UUID) == "aiops-pipeline-" + UUID.lower()
    for bad in ("has space", "x" * 57, "UPPER_and_underscore", "-lead", "trail-", ""):
        with pytest.raises(ValueError):
            triage_workflow_name(bad)


def test_built_workflow_carries_the_payload() -> None:
    payload = issue(UUID).to_webhook("INC0010001")
    wf = build_triage_workflow(payload, "aiops", trigger="poller")
    assert wf["metadata"]["name"] == triage_workflow_name(UUID)
    assert wf["spec"]["workflowTemplateRef"] == {"name": "aiops-incident-pipeline"}
    [param] = wf["spec"]["arguments"]["parameters"]
    assert param["name"] == PAYLOAD_PARAM
    assert IssueWebhookPayload.parse_param(param["value"]) == payload


def test_sensor_names_workflows_exactly_like_the_poller() -> None:
    """Exactly-once across triggers depends on both producing the same name."""
    docs = list(yaml.safe_load_all((ROOT / "argo/sensor.yaml").read_text()))
    sensor = next(d for d in docs if d and d.get("kind") == "Sensor")
    [trigger] = sensor["spec"]["triggers"]
    k8s = trigger["template"]["k8s"]
    params = {p["dest"]: p["src"] for p in k8s["parameters"]}
    assert params["metadata.name"]["dataTemplate"] == SENSOR_NAME_TEMPLATE
    assert params["spec.arguments.parameters.0.value"]["dataKey"] == "body"
    filters = {f["path"]: f["value"] for f in sensor["spec"]["dependencies"][0]["filters"]["data"]}
    assert filters["body.issueId"] == [ISSUE_ID_PATTERN]
    assert filters["body.state"] == ["^ACTIVATED$"]  # anchored: Argo Events regex is unanchored
    assert (
        k8s["source"]["resource"]["spec"]["workflowTemplateRef"]["name"]
        == "aiops-incident-pipeline"
    )
    assert k8s["source"]["resource"]["spec"]["arguments"]["parameters"][0]["name"] == PAYLOAD_PARAM


def make_poller(tmp_path, issues, sn=None):
    nr = FakeNewRelicClient(issues)
    argo = FakeArgoClient()
    ledger = Ledger(tmp_path / "ledger.sqlite")
    return Poller(nr, argo, ledger, namespace="aiops", servicenow=sn), nr, argo, ledger


def test_poller_submits_each_activated_issue_once(tmp_path) -> None:
    sn = FakeServiceNowClient()
    sn.create_incident(SNIncidentCreate(short_description="x", correlation_id="issue-a"))
    poller, _, argo, ledger = make_poller(
        tmp_path, [issue("issue-a"), issue("issue-b"), issue("issue-c", state="CLOSED")], sn
    )
    first = poller.tick()
    assert first.activated == 2 and sorted(first.submitted) == [
        "aiops-pipeline-issue-a",
        "aiops-pipeline-issue-b",
    ]
    wf = argo.workflows[("aiops", "aiops-pipeline-issue-a")]
    payload = json.loads(wf["spec"]["arguments"]["parameters"][0]["value"])
    assert payload["incidentId"] == "INC0010001"  # found by correlation id
    assert wf["metadata"]["labels"]["incident-copilot/trigger"] == "poller"

    second = poller.tick()
    assert second.submitted == [] and second.skipped == 2
    assert ledger.count() == 2


def test_poller_defers_to_a_sensor_that_got_there_first(tmp_path) -> None:
    poller, _, argo, ledger = make_poller(tmp_path, [issue("issue-a")])
    argo.workflows[("aiops", "aiops-pipeline-issue-a")] = {"created_by": "sensor"}
    report = poller.tick()
    assert report.submitted == [] and report.already_running == ["aiops-pipeline-issue-a"]
    assert argo.workflows[("aiops", "aiops-pipeline-issue-a")] == {"created_by": "sensor"}
    assert ledger.seen("issue-a")


def test_failed_submit_is_retried_next_tick(tmp_path) -> None:
    poller, _, argo, ledger = make_poller(tmp_path, [issue("issue-a")])
    argo.fail_next = 1
    assert poller.tick().failed == ["issue-a"] and not ledger.seen("issue-a")
    assert poller.tick().submitted == ["aiops-pipeline-issue-a"]


def test_ledger_survives_restart(tmp_path) -> None:
    poller, *_ = make_poller(tmp_path, [issue("issue-a")])
    poller.tick()
    poller.ledger.close()
    again, _, argo, _ = make_poller(tmp_path, [issue("issue-a")])
    assert again.tick().skipped == 1 and argo.workflows == {}


def test_invalid_issue_id_is_recorded_not_retried_forever(tmp_path) -> None:
    poller, _, argo, ledger = make_poller(tmp_path, [issue("Not_Valid_Id")])
    poller.tick()
    assert argo.workflows == {} and ledger.seen("Not_Valid_Id")
