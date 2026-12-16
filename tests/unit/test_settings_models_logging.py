"""Settings validation, wire models and JSON logging."""

from __future__ import annotations

import json
import logging
from datetime import timezone

import pytest

from pipeline.logging_setup import JsonFormatter, bind_run_id, current_run_id
from pipeline.models import (
    ArgoWorkflowFailureEvent,
    IssueWebhookPayload,
    NewRelicIssue,
)
from pipeline.settings import MissingSettings, load_settings, parse_env_file


def test_require_names_every_missing_variable() -> None:
    s = load_settings(env={"SERVICENOW_MODE": "pdi", "WEBHOOK_SHARED_SECRET": "change-me"})
    with pytest.raises(MissingSettings) as err:
        s.require("seed_servicenow", "servicenow", "webhook")
    assert err.value.missing == [
        "SERVICENOW_INSTANCE_URL",
        "SERVICENOW_USER",
        "SERVICENOW_PASSWORD",
        "WEBHOOK_SHARED_SECRET",  # the placeholder counts as unset
    ]
    assert "SERVICENOW_INSTANCE_URL" in str(err.value)


def test_mode_dependent_urls() -> None:
    mock = load_settings(env={"NEW_RELIC_ACCOUNT_ID": "0"})
    assert mock.nerdgraph_url == "http://localhost:9000/graphql"
    assert mock.event_api_url == "http://localhost:9000/v1/accounts/0/events"
    assert mock.servicenow_url == "http://localhost:9100"
    # a real instance URL left in .env is ignored while the mode says mock
    pdi_url = "https://dev00000.service-now.com"
    stale = load_settings(env={"SERVICENOW_INSTANCE_URL": pdi_url})
    assert stale.servicenow_url == "http://localhost:9100"
    pdi = load_settings(env={"SERVICENOW_MODE": "pdi", "SERVICENOW_INSTANCE_URL": pdi_url + "/"})
    assert pdi.servicenow_url == pdi_url
    eu = load_settings(
        env={"NEW_RELIC_MODE": "real", "NEW_RELIC_REGION": "EU", "NEW_RELIC_ACCOUNT_ID": "42"}
    )
    assert eu.nerdgraph_url == "https://api.eu.newrelic.com/graphql"
    assert eu.event_api_url == "https://insights-collector.eu01.nr-data.net/v1/accounts/42/events"
    us = load_settings(env={"NEW_RELIC_MODE": "real", "NEW_RELIC_ACCOUNT_ID": "42"})
    assert us.event_api_url.startswith("https://insights-collector.newrelic.com/")


def test_env_overrides_dotenv_and_secrets_are_masked(tmp_path) -> None:
    dotenv = tmp_path / ".env"
    dotenv.write_text(
        "SERVICENOW_PASSWORD=from-file  # comment\nSERVICENOW_USER='quoted user'\n", "utf-8"
    )
    assert parse_env_file(dotenv)["SERVICENOW_USER"] == "quoted user"
    s = load_settings(env={"SERVICENOW_PASSWORD": "from-env"}, dotenv=dotenv)
    assert s.servicenow_password.get_secret_value() == "from-env"
    assert s.servicenow_user == "quoted user"
    assert "from-env" not in repr(s)


def test_failure_event_matches_the_spec_shape() -> None:
    ev = ArgoWorkflowFailureEvent(
        workflowName="sales-forecast-x7k2p",
        namespace="pl-freshmart-ns",
        team="forecasting",
        client="freshmart",
        pipeline="sales-forecast",
        finalMessage="boom",
    )
    wire = ev.model_dump(by_alias=True)
    assert wire["eventType"] == "ArgoWorkflowFailure"
    assert {"workflowName", "namespace", "team", "client", "pipeline", "finalMessage"} <= set(wire)


@pytest.mark.parametrize(
    "created", [1765400000000, 1765400000, "1765400000000", "2025-12-10T20:53:20Z"]
)
def test_webhook_payload_accepts_timestamp_forms(created) -> None:
    p = IssueWebhookPayload.model_validate(
        {"issueId": "abc", "title": "t", "state": "ACTIVATED", "createdAt": created}
    )
    assert p.created_at == 1765400000000
    assert p.created_dt.tzinfo == timezone.utc


def test_payload_param_survives_double_encoding() -> None:
    body = {
        "issueId": "a1",
        "title": ["x", "y"],
        "state": "ACTIVATED",
        "createdAt": 1,
        "incNumber": "",
    }
    once = json.dumps(body)
    for raw in (once, json.dumps(once)):
        p = IssueWebhookPayload.parse_param(raw)
        assert p.title == "x\ny" and p.incident_id is None


def test_nerdgraph_issue_normalises_lists() -> None:
    issue = NewRelicIssue.model_validate(
        {
            "issueId": "i1",
            "title": ["wf in ns failed for team : t"],
            "description": None,
            "state": "ACTIVATED",
            "createdAt": 1765400000000,
            "entityNames": None,
        }
    )
    hook = issue.to_webhook("INC0010001")
    assert hook.title == "wf in ns failed for team : t" and hook.entity_names == []
    assert hook.incident_id == "INC0010001"


def test_json_logs_carry_run_id_and_extras() -> None:
    fmt = JsonFormatter("test")
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "hello %s", ("w",), None)
    record.issue_id = "i1"
    with bind_run_id("aiops-pipeline-i1"):
        assert current_run_id() == "aiops-pipeline-i1"
        line = json.loads(fmt.format(record))
    assert current_run_id() is None
    assert line["run_id"] == "aiops-pipeline-i1" and line["msg"] == "hello w"
    assert line["issue_id"] == "i1" and line["service"] == "test"
