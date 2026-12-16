"""setup_newrelic.py is idempotent: a second run finds everything and mutates nothing."""

from __future__ import annotations

import json
import re

import httpx

import setup_newrelic
from pipeline.settings import load_settings


class FakeNerdGraph:
    """Stateful stand-in: remembers what was created, answers searches by name."""

    def __init__(self) -> None:
        self.objects: dict[str, list[dict]] = {
            k: [] for k in ("policy", "cond", "dest", "chan", "wf")
        }
        self.mutations: list[str] = []

    def _add(self, kind: str, name: str) -> str:
        oid = f"{kind}-{len(self.objects[kind]) + 1}"
        self.objects[kind].append({"id": oid, "name": name})
        return oid

    def handler(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        q, v = body["query"], body["variables"]
        if q.lstrip().startswith("mutation"):
            name = re.search(r"\b(\w+)\(accountId", q).group(1)
            self.mutations.append(name)
            if name == "alertsPolicyCreate":
                data = {name: {"id": self._add("policy", v["p"]["name"])}}
            elif name == "alertsNrqlConditionStaticCreate":
                self.condition = v["c"]
                data = {name: {"id": self._add("cond", v["c"]["name"])}}
            elif name == "aiNotificationsCreateDestination":
                data = {
                    name: {"destination": {"id": self._add("dest", v["d"]["name"])}, "error": None}
                }
                self.objects["dest"][-1]["properties"] = v["d"]["properties"]
            elif name == "aiNotificationsUpdateDestination":
                self.objects["dest"][0]["properties"] = v["d"]["properties"]
                data = {name: {"destination": {"id": v["i"]}, "error": None}}
            elif name == "aiNotificationsCreateChannel":
                assert v["c"]["destinationId"] == "dest-1"
                data = {name: {"channel": {"id": self._add("chan", v["c"]["name"])}, "error": None}}
            else:
                assert v["w"]["destinationConfigurations"][0]["notificationTriggers"] == [
                    "ACTIVATED"
                ]
                self._add("wf", v["w"]["name"])
                data = {name: {"workflow": {"id": "wf"}, "errors": []}}
            return httpx.Response(200, json={"data": data})
        account: dict = {}
        if "policiesSearch" in q:
            account = {"alerts": {"policiesSearch": {"policies": self.objects["policy"]}}}
        elif "nrqlConditionsSearch" in q:
            account = {"alerts": {"nrqlConditionsSearch": {"nrqlConditions": self.objects["cond"]}}}
        elif "destinations" in q:
            account = {"aiNotifications": {"destinations": {"entities": self.objects["dest"]}}}
        elif "channels" in q:
            account = {"aiNotifications": {"channels": {"entities": self.objects["chan"]}}}
        elif "aiWorkflows" in q:
            account = {"aiWorkflows": {"workflows": {"entities": self.objects["wf"]}}}
        return httpx.Response(200, json={"data": {"actor": {"account": account}}})


def settings():
    return load_settings(
        env={
            "NEW_RELIC_MODE": "real",
            "NEW_RELIC_ACCOUNT_ID": "123",
            "NEW_RELIC_USER_KEY": "NRAK-x",
            "WEBHOOK_SHARED_SECRET": "sek",
        }
    )


def test_first_run_creates_second_run_changes_nothing() -> None:
    fake = FakeNerdGraph()
    transport = httpx.MockTransport(fake.handler)
    setup_newrelic.run(settings(), "https://t.example/nr-alert", dry=False, transport=transport)
    assert fake.mutations == [
        "alertsPolicyCreate",
        "alertsNrqlConditionStaticCreate",
        "aiNotificationsCreateDestination",
        "aiNotificationsCreateChannel",
        "aiWorkflowsCreateWorkflow",
    ]
    fake.mutations.clear()
    plan = setup_newrelic.run(
        settings(), "https://t.example/nr-alert", dry=False, transport=transport
    )
    assert fake.mutations == []
    assert all("exists" in a for a in plan.actions)


def test_a_new_tunnel_url_updates_only_the_destination() -> None:
    fake = FakeNerdGraph()
    transport = httpx.MockTransport(fake.handler)
    setup_newrelic.run(settings(), "https://one.example/nr-alert", dry=False, transport=transport)
    fake.mutations.clear()
    setup_newrelic.run(settings(), "https://two.example/nr-alert", dry=False, transport=transport)
    assert fake.mutations == ["aiNotificationsUpdateDestination"]
    assert fake.objects["dest"][0]["properties"][0]["value"] == "https://two.example/nr-alert"


def test_a_single_failure_alerts_with_a_title_the_copilot_can_parse() -> None:
    from pipeline.catalog import get_catalog
    from pipeline.evidence.alert_parser import parse_alert

    fake = FakeNerdGraph()
    setup_newrelic.run(
        settings(), "https://t/nr-alert", dry=False, transport=httpx.MockTransport(fake.handler)
    )
    assert fake.condition["signal"]["aggregationMethod"] == "EVENT_TIMER"
    title = fake.condition["titleTemplate"]
    tags = {
        "workflowName": "sales-forecast-x7k2p",
        "namespace": "pl-freshmart-ns",
        "team": "forecasting",
    }
    for tag, value in tags.items():
        assert tag in fake.condition["nrql"]["query"].split("FACET")[1]
        title = title.replace("{{tags." + tag + "}}", value)
    got = parse_alert(title, "", get_catalog())
    assert (got.workflow_run, got.namespace, got.team) == tuple(tags.values())


def test_dry_run_mutates_nothing() -> None:
    fake = FakeNerdGraph()
    plan = setup_newrelic.run(settings(), "", dry=True, transport=httpx.MockTransport(fake.handler))
    assert fake.mutations == [] and len(plan.actions) == 5


def test_payload_template_matches_the_webhook_contract() -> None:
    for key in (
        "issueId",
        "title",
        "description",
        "state",
        "createdAt",
        "incidentId",
        "conditionName",
        "alertPolicyId",
        "entityNames",
    ):
        assert f'"{key}"' in setup_newrelic.PAYLOAD_TEMPLATE
